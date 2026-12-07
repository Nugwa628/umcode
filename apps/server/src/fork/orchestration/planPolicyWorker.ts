import * as NodeWorkerThreads from "node:worker_threads";

import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export const POLICY_PATTERN_MAX_LENGTH = 200;
const POLICY_MAX_QUANTIFIERS = 4;
export const POLICY_MAX_INPUT_BYTES = 4 * 1024 * 1024;
export const POLICY_MAX_METADATA_BYTES = 1024 * 1024;
export const POLICY_MAX_VIOLATIONS = 500;
const POLICY_MAX_OUTPUT_BYTES = 512 * 1024;
export const POLICY_VIOLATION_TEXT_MAX_CHARS = 200;
const POLICY_WORKER_TIMEOUT_MS = 2_000;

const POLICY_BUILTINS = ["no_multiline_comments"] as const;
export type PolicyBuiltin = (typeof POLICY_BUILTINS)[number];
export type PolicyScope = "added_lines" | "all_lines";
export type PolicyRuleFlags = "i";

const NO_MULTILINE_COMMENTS_EXTENSIONS: ReadonlySet<string> = new Set([
  ".ts",
  ".tsx",
  ".mts",
  ".cts",
  ".js",
  ".jsx",
  ".mjs",
  ".cjs",
  ".c",
  ".cc",
  ".cpp",
  ".cxx",
  ".h",
  ".hh",
  ".hpp",
  ".hxx",
  ".java",
  ".cs",
  ".go",
  ".rs",
  ".swift",
  ".kt",
  ".kts",
  ".scala",
  ".css",
  ".scss",
  ".less",
  ".php",
  ".dart",
  ".zig",
  ".m",
  ".mm",
  ".proto",
  ".sol",
  ".glsl",
  ".wgsl",
  ".jsonc",
]);

export const isBuiltinApplicablePath = (builtin: PolicyBuiltin, filePath: string): boolean => {
  if (builtin !== "no_multiline_comments") return false;
  const slash = filePath.lastIndexOf("/");
  const base = slash === -1 ? filePath : filePath.slice(slash + 1);
  const dot = base.lastIndexOf(".");
  if (dot <= 0) return false;
  return NO_MULTILINE_COMMENTS_EXTENSIONS.has(base.slice(dot).toLowerCase());
};

export type PolicyRegexErrorCode =
  | "empty_pattern"
  | "pattern_too_long"
  | "invalid_flags"
  | "invalid_syntax"
  | "backreference"
  | "lookaround"
  | "nested_quantifier"
  | "too_many_quantifiers";

export type ValidatePolicyRegexResult =
  | { readonly ok: true; readonly quantifierCount: number }
  | { readonly ok: false; readonly code: PolicyRegexErrorCode; readonly message: string };

interface GroupFrame {
  containsQuantifier: boolean;
}

type LastAtom =
  | { readonly kind: "none" }
  | { readonly kind: "atom" }
  | { readonly kind: "group"; readonly containsQuantifier: boolean };

const rejectRegex = (code: PolicyRegexErrorCode, message: string): ValidatePolicyRegexResult => ({
  ok: false,
  code,
  message,
});

const parseBraceQuantifier = (pattern: string, start: number): number => {
  let index = start + 1;
  const length = pattern.length;
  const digitsStart = index;
  while (index < length) {
    const code = pattern.charCodeAt(index);
    if (code >= 48 && code <= 57) index += 1;
    else break;
  }
  if (index === digitsStart || index >= length) return -1;
  if (pattern[index] === ",") {
    index += 1;
    while (index < length) {
      const code = pattern.charCodeAt(index);
      if (code >= 48 && code <= 57) index += 1;
      else break;
    }
  }
  if (index < length && pattern[index] === "}") return index + 1;
  return -1;
};

const skipCharClass = (pattern: string, start: number): number => {
  let index = start + 1;
  const length = pattern.length;
  if (index < length && pattern[index] === "^") index += 1;
  while (index < length) {
    const ch = pattern[index];
    if (ch === "\\") {
      if (index + 1 >= length) return -1;
      index += 2;
      continue;
    }
    if (ch === "]") return index + 1;
    index += 1;
  }
  return -1;
};

export const validatePolicyRegex = (pattern: string, flags?: string): ValidatePolicyRegexResult => {
  if (pattern.length === 0) {
    return rejectRegex("empty_pattern", "Policy regex pattern must not be empty.");
  }
  if (pattern.length > POLICY_PATTERN_MAX_LENGTH) {
    return rejectRegex(
      "pattern_too_long",
      `Policy regex pattern exceeds ${POLICY_PATTERN_MAX_LENGTH} characters.`,
    );
  }
  const normalizedFlags = flags ?? "";
  if (normalizedFlags !== "" && normalizedFlags !== "i") {
    return rejectRegex("invalid_flags", 'Policy regex flags may only be omitted or "i".');
  }

  const frames: Array<GroupFrame> = [{ containsQuantifier: false }];
  let lastAtom: LastAtom = { kind: "none" };
  let quantifierCount = 0;
  let index = 0;
  const length = pattern.length;

  const applyQuantifier = (nextIndex: number): ValidatePolicyRegexResult | undefined => {
    if (lastAtom.kind === "none") {
      return rejectRegex("invalid_syntax", "Regex quantifier has no preceding atom.");
    }
    if (lastAtom.kind === "group" && lastAtom.containsQuantifier) {
      return rejectRegex("nested_quantifier", "Nested quantifiers are not allowed.");
    }
    quantifierCount += 1;
    if (quantifierCount > POLICY_MAX_QUANTIFIERS) {
      return rejectRegex(
        "too_many_quantifiers",
        `Policy regex allows at most ${POLICY_MAX_QUANTIFIERS} quantifiers.`,
      );
    }
    frames[frames.length - 1]!.containsQuantifier = true;
    index = nextIndex;
    if (index < length && pattern[index] === "?") index += 1;
    lastAtom = { kind: "none" };
    return undefined;
  };

  while (index < length) {
    const ch = pattern[index]!;
    if (ch === "\\") {
      if (index + 1 >= length) {
        return rejectRegex("invalid_syntax", "Trailing backslash in regex pattern.");
      }
      const next = pattern[index + 1]!;
      if (next >= "1" && next <= "9") {
        return rejectRegex("backreference", "Regex backreferences are not allowed.");
      }
      if (next === "k" && pattern[index + 2] === "<") {
        return rejectRegex("backreference", "Named regex backreferences are not allowed.");
      }
      if (next === "b" || next === "B") {
        index += 2;
        lastAtom = { kind: "none" };
        continue;
      }
      if ((next === "p" || next === "P" || next === "u") && pattern[index + 2] === "{") {
        const closeBrace = pattern.indexOf("}", index + 3);
        if (closeBrace === -1) {
          return rejectRegex("invalid_syntax", "Unterminated braced escape in regex pattern.");
        }
        index = closeBrace + 1;
        lastAtom = { kind: "atom" };
        continue;
      }
      if (next === "u") {
        index += 6;
        lastAtom = { kind: "atom" };
        continue;
      }
      if (next === "x") {
        index += 4;
        lastAtom = { kind: "atom" };
        continue;
      }
      if (next === "c") {
        index += 3;
        lastAtom = { kind: "atom" };
        continue;
      }
      index += 2;
      lastAtom = { kind: "atom" };
      continue;
    }

    if (ch === "[") {
      const end = skipCharClass(pattern, index);
      if (end === -1) {
        return rejectRegex("invalid_syntax", "Unterminated character class in regex pattern.");
      }
      index = end;
      lastAtom = { kind: "atom" };
      continue;
    }

    if (ch === "(") {
      if (pattern[index + 1] === "?") {
        const afterQ = pattern[index + 2];
        if (afterQ === "=" || afterQ === "!") {
          return rejectRegex("lookaround", "Regex lookahead assertions are not allowed.");
        }
        if (afterQ === "<") {
          const afterLt = pattern[index + 3];
          if (afterLt === "=" || afterLt === "!") {
            return rejectRegex("lookaround", "Regex lookbehind assertions are not allowed.");
          }
          const closeAngle = pattern.indexOf(">", index + 3);
          if (closeAngle === -1 || closeAngle === index + 3) {
            return rejectRegex("invalid_syntax", "Invalid named capturing group in regex pattern.");
          }
          frames.push({ containsQuantifier: false });
          index = closeAngle + 1;
          lastAtom = { kind: "none" };
          continue;
        }
        if (afterQ === ":") {
          frames.push({ containsQuantifier: false });
          index += 3;
          lastAtom = { kind: "none" };
          continue;
        }
        return rejectRegex("invalid_syntax", "Unsupported group syntax in regex pattern.");
      }
      frames.push({ containsQuantifier: false });
      index += 1;
      lastAtom = { kind: "none" };
      continue;
    }

    if (ch === ")") {
      if (frames.length <= 1) {
        return rejectRegex("invalid_syntax", "Unmatched closing parenthesis in regex pattern.");
      }
      const popped = frames.pop()!;
      if (popped.containsQuantifier) {
        frames[frames.length - 1]!.containsQuantifier = true;
      }
      index += 1;
      lastAtom = { kind: "group", containsQuantifier: popped.containsQuantifier };
      continue;
    }

    if (ch === "|") {
      index += 1;
      lastAtom = { kind: "none" };
      continue;
    }

    if (ch === "^" || ch === "$") {
      index += 1;
      lastAtom = { kind: "none" };
      continue;
    }

    if (ch === "*" || ch === "+" || ch === "?") {
      const error = applyQuantifier(index + 1);
      if (error !== undefined) return error;
      continue;
    }

    if (ch === "{") {
      const end = parseBraceQuantifier(pattern, index);
      if (end !== -1) {
        const error = applyQuantifier(end);
        if (error !== undefined) return error;
        continue;
      }
      return rejectRegex("invalid_syntax", "Invalid brace quantifier in regex pattern.");
    }

    index += 1;
    lastAtom = { kind: "atom" };
  }

  if (frames.length !== 1) {
    return rejectRegex("invalid_syntax", "Unclosed group in regex pattern.");
  }

  try {
    void new RegExp(pattern, `u${normalizedFlags}`);
  } catch {
    return rejectRegex("invalid_syntax", "Regex failed to compile in Unicode mode.");
  }

  return { ok: true, quantifierCount };
};

export interface PolicyScanRule {
  readonly id: string;
  readonly description?: string | undefined;
  readonly pattern: string;
  readonly flags?: PolicyRuleFlags | undefined;
  readonly scope: PolicyScope;
}

export interface PolicyScanFile {
  readonly path: string;
  readonly lines: ReadonlyArray<string>;
  readonly addedLines: "all" | ReadonlyArray<number>;
  readonly ruleIds?: ReadonlyArray<string> | undefined;
  readonly builtins?: ReadonlyArray<PolicyBuiltin> | undefined;
}

export interface PolicyScanInput {
  readonly rules: ReadonlyArray<PolicyScanRule>;
  readonly builtins?: ReadonlyArray<PolicyBuiltin> | undefined;
  readonly files: ReadonlyArray<PolicyScanFile>;
}

export interface PolicyScanOptions {
  readonly timeoutMs?: number | undefined;
  readonly maxInputBytes?: number | undefined;
  readonly maxViolations?: number | undefined;
  readonly maxOutputBytes?: number | undefined;
  readonly onWorkerStart?: ((worker: { readonly threadId: number }) => void) | undefined;
  readonly onWorkerExit?: ((exitCode: number) => void) | undefined;
}

export interface PolicyViolation {
  readonly ruleId: string;
  readonly path: string;
  readonly line: number;
  readonly column: number;
  readonly text: string;
}

export interface PolicyScanResult {
  readonly violations: ReadonlyArray<PolicyViolation>;
  readonly truncated: boolean;
}

export const PolicyWorkerErrorCode = Schema.Literals([
  "invalid_rule",
  "input_too_large",
  "policy_timeout",
  "policy_crash",
]);
export type PolicyWorkerErrorCode = typeof PolicyWorkerErrorCode.Type;

export class PolicyWorkerError extends Schema.TaggedError<
  PolicyWorkerError,
  { readonly brand: unique symbol }
>()("PolicyWorkerError", {
  code: PolicyWorkerErrorCode,
  ruleId: Schema.optionalKey(Schema.String),
  bytes: Schema.optionalKey(Schema.Number),
  limitBytes: Schema.optionalKey(Schema.Number),
  timeoutMs: Schema.optionalKey(Schema.Number),
  cause: Schema.optionalKey(Schema.Defect()),
}) {
  override get message(): string {
    switch (this.code) {
      case "invalid_rule":
        return this.ruleId !== undefined
          ? `Invalid policy rule regex: ${this.ruleId}`
          : "Invalid policy rule regex";
      case "input_too_large":
        return `Policy scan input exceeds byte limit (${this.bytes ?? 0} > ${this.limitBytes ?? POLICY_MAX_INPUT_BYTES})`;
      case "policy_timeout":
        return `Policy worker timed out after ${this.timeoutMs ?? POLICY_WORKER_TIMEOUT_MS}ms`;
      case "policy_crash":
        return "Policy worker crashed or returned an invalid response";
    }
  }
}

const POLICY_WORKER_OPTIONS = {
  eval: true,
  env: {},
  argv: [],
  execArgv: [],
  stdout: true,
  stderr: true,
  workerData: null,
  resourceLimits: { maxOldGenerationSizeMb: 64, maxYoungGenerationSizeMb: 16, stackSizeMb: 4 },
} as const satisfies NodeWorkerThreads.WorkerOptions;

const POLICY_WORKER_SOURCE = String.raw`"use strict";
const { parentPort } = require("node:worker_threads");

const MAX_TEXT_CHARS = ${POLICY_VIOLATION_TEXT_MAX_CHARS};
const byteLen = (value) => Buffer.byteLength(value, "utf8");

const sliceSnippet = (line, matchIndex) => {
  if (line.length <= MAX_TEXT_CHARS) return line;
  const start = matchIndex >= 180 ? Math.max(0, matchIndex - 20) : 0;
  return line.slice(start, start + MAX_TEXT_CHARS);
};

const normalizeAddedLines = (addedLines, lineCount) => {
  if (addedLines === "all") return "all";
  const out = [];
  let sorted = true;
  let prev = 0;
  for (let i = 0; i < addedLines.length; i++) {
    const n = addedLines[i];
    if (typeof n !== "number" || !Number.isInteger(n) || n < 1 || n > lineCount) continue;
    if (n <= prev) sorted = false;
    prev = n;
    out.push(n);
  }
  if (sorted) return out;
  out.sort((a, b) => a - b);
  const deduped = [];
  for (let i = 0; i < out.length; i++) {
    if (i === 0 || out[i] !== out[i - 1]) deduped.push(out[i]);
  }
  return deduped;
};

const scanNoMultilineComments = (filePath, lines, addedLines, emit) => {
  const isAll = addedLines === "all";
  const count = isAll ? lines.length : addedLines.length;
  let prevLineNum = -1;
  let slashRun = 0;
  let slashReported = false;
  let inBlock = false;
  for (let idx = 0; idx < count; idx++) {
    const lineNum = isAll ? idx + 1 : addedLines[idx];
    const line = lines[lineNum - 1];
    if (lineNum !== prevLineNum + 1) {
      slashRun = 0;
      slashReported = false;
      inBlock = false;
    }
    prevLineNum = lineNum;

    if (!inBlock && /^\s*\/\//.test(line)) {
      slashRun += 1;
      if (slashRun === 2 && !slashReported) {
        slashReported = true;
        const col = line.indexOf("//") + 1;
        if (!emit("no_multiline_comments", filePath, lineNum, col, sliceSnippet(line, col - 1))) {
          return false;
        }
      }
      continue;
    }

    slashRun = 0;
    slashReported = false;

    let i = 0;
    const len = line.length;
    while (i < len) {
      if (inBlock) {
        const closeIdx = line.indexOf("*/", i);
        if (closeIdx === -1) break;
        inBlock = false;
        i = closeIdx + 2;
        continue;
      }
      const ch = line.charCodeAt(i);
      if (ch === 34 || ch === 39 || ch === 96) {
        i += 1;
        while (i < len) {
          const inner = line.charCodeAt(i);
          if (inner === 92) {
            i += 2;
            continue;
          }
          if (inner === ch) {
            i += 1;
            break;
          }
          i += 1;
        }
        continue;
      }
      if (ch === 47 && i + 1 < len && (i === 0 || line.charCodeAt(i - 1) !== 92)) {
        const next = line.charCodeAt(i + 1);
        if (next === 47) break;
        if (next === 42) {
          const closeIdx = line.indexOf("*/", i + 2);
          if (closeIdx !== -1) {
            i = closeIdx + 2;
            continue;
          }
          inBlock = true;
          if (!emit("no_multiline_comments", filePath, lineNum, i + 1, sliceSnippet(line, i))) {
            return false;
          }
          break;
        }
      }
      i += 1;
    }
  }
  return true;
};

parentPort.once("message", (payload) => {
  try {
    if (!payload || typeof payload !== "object") {
      parentPort.postMessage({ ok: false, error: "Invalid payload" });
      return;
    }
    const maxViolations =
      typeof payload.maxViolations === "number" && Number.isInteger(payload.maxViolations) && payload.maxViolations >= 1
        ? payload.maxViolations
        : ${POLICY_MAX_VIOLATIONS};
    const maxOutputBytes =
      typeof payload.maxOutputBytes === "number" && Number.isInteger(payload.maxOutputBytes) && payload.maxOutputBytes >= 128
        ? payload.maxOutputBytes
        : ${POLICY_MAX_OUTPUT_BYTES};

    const compiledRules = [];
    const ruleById = new Map();
    const rawRules = Array.isArray(payload.rules) ? payload.rules : [];
    for (let i = 0; i < rawRules.length; i++) {
      const r = rawRules[i];
      const compiled = {
        id: r.id,
        scope: r.scope,
        regex: new RegExp(r.pattern, r.flags === "i" ? "ui" : "u"),
      };
      compiledRules.push(compiled);
      ruleById.set(r.id, compiled);
    }

    const violations = [];
    let truncated = false;
    let outputBytes = 64;

    const emit = (ruleId, filePath, line, column, text) => {
      if (violations.length >= maxViolations) {
        truncated = true;
        return false;
      }
      const entry = { ruleId, path: filePath, line, column, text };
      const entryBytes = byteLen(JSON.stringify(entry)) + 2;
      if (outputBytes + entryBytes > maxOutputBytes) {
        truncated = true;
        return false;
      }
      outputBytes += entryBytes;
      violations.push(entry);
      return true;
    };

    const files = Array.isArray(payload.files) ? payload.files : [];
    let keepGoing = true;

    for (let f = 0; f < files.length && keepGoing; f++) {
      const file = files[f];
      const lines = file.lines;
      const addedLines = normalizeAddedLines(file.addedLines, lines.length);
      let activeRules;
      if (Array.isArray(file.ruleIds)) {
        activeRules = [];
        for (let r = 0; r < file.ruleIds.length; r++) {
          const found = ruleById.get(file.ruleIds[r]);
          if (found !== undefined) activeRules.push(found);
        }
      } else {
        activeRules = compiledRules;
      }

      for (let r = 0; r < activeRules.length && keepGoing; r++) {
        const rule = activeRules[r];
        if (rule.scope === "all_lines" || addedLines === "all") {
          for (let lineIdx = 0; lineIdx < lines.length && keepGoing; lineIdx++) {
            const line = lines[lineIdx];
            const match = rule.regex.exec(line);
            if (match !== null) {
              keepGoing = emit(
                rule.id,
                file.path,
                lineIdx + 1,
                match.index + 1,
                sliceSnippet(line, match.index),
              );
            }
          }
        } else {
          for (let a = 0; a < addedLines.length && keepGoing; a++) {
            const lineNum = addedLines[a];
            const line = lines[lineNum - 1];
            const match = rule.regex.exec(line);
            if (match !== null) {
              keepGoing = emit(
                rule.id,
                file.path,
                lineNum,
                match.index + 1,
                sliceSnippet(line, match.index),
              );
            }
          }
        }
      }

      if (keepGoing && Array.isArray(file.builtins) && file.builtins.includes("no_multiline_comments")) {
        keepGoing = scanNoMultilineComments(file.path, lines, addedLines, emit);
      }
    }

    parentPort.postMessage({ ok: true, violations, truncated });
  } catch (error) {
    parentPort.postMessage({
      ok: false,
      error: error instanceof Error ? error.message.slice(0, 200) : "Policy worker error",
    });
  }
});
`;

export type MeasurePolicyInputResult =
  | { readonly ok: true; readonly textBytes: number; readonly metadataBytes: number }
  | { readonly ok: false; readonly bytes: number; readonly limitBytes: number };

const measurePolicyRuleMetadataBytes = (rule: PolicyScanRule): number =>
  Buffer.byteLength(rule.id, "utf8") + Buffer.byteLength(rule.pattern, "utf8") + 32;

export const measurePolicyRulesMetadataBytes = (rules: ReadonlyArray<PolicyScanRule>): number => {
  let bytes = 0;
  for (const rule of rules) bytes += measurePolicyRuleMetadataBytes(rule);
  return bytes;
};

export const measurePolicyFileBytes = (
  file: PolicyScanFile,
): { readonly textBytes: number; readonly metadataBytes: number } => {
  let metadataBytes = Buffer.byteLength(file.path, "utf8") + 32;
  if (file.addedLines !== "all") {
    metadataBytes += file.addedLines.length * 8;
  }
  if (file.ruleIds !== undefined) {
    for (const id of file.ruleIds) metadataBytes += Buffer.byteLength(id, "utf8") + 4;
  }
  const lineCount = file.lines.length;
  let textBytes = lineCount > 1 ? lineCount - 1 : 0;
  for (let i = 0; i < lineCount; i++) {
    textBytes += Buffer.byteLength(file.lines[i]!, "utf8");
  }
  return { textBytes, metadataBytes };
};

const measurePolicyInputBytes = (
  input: PolicyScanInput,
  maxInputBytes: number = POLICY_MAX_INPUT_BYTES,
  maxMetadataBytes: number = POLICY_MAX_METADATA_BYTES,
): MeasurePolicyInputResult => {
  let textBytes = 0;
  let metadataBytes = 0;

  for (const rule of input.rules) {
    metadataBytes += measurePolicyRuleMetadataBytes(rule);
    if (metadataBytes > maxMetadataBytes) {
      return { ok: false, bytes: metadataBytes, limitBytes: maxMetadataBytes };
    }
  }

  for (const file of input.files) {
    const fileBytes = measurePolicyFileBytes(file);
    metadataBytes += fileBytes.metadataBytes;
    if (metadataBytes > maxMetadataBytes) {
      return { ok: false, bytes: metadataBytes, limitBytes: maxMetadataBytes };
    }

    textBytes += fileBytes.textBytes;
    if (textBytes > maxInputBytes) {
      return { ok: false, bytes: textBytes, limitBytes: maxInputBytes };
    }
  }

  return { ok: true, textBytes, metadataBytes };
};

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

export const validateWorkerResponse = (
  raw: unknown,
  maxViolations: number,
  maxOutputBytes: number,
): PolicyScanResult | undefined => {
  if (!isRecord(raw) || raw.ok !== true) return undefined;
  if (typeof raw.truncated !== "boolean" || !Array.isArray(raw.violations)) return undefined;
  if (raw.violations.length > maxViolations) return undefined;

  let outputBytes = 64;
  const violations: Array<PolicyViolation> = [];

  for (const item of raw.violations) {
    if (!isRecord(item)) return undefined;
    const { ruleId, path, line, column, text } = item;
    if (
      typeof ruleId !== "string" ||
      typeof path !== "string" ||
      typeof line !== "number" ||
      !Number.isSafeInteger(line) ||
      line < 1 ||
      typeof column !== "number" ||
      !Number.isSafeInteger(column) ||
      column < 1 ||
      typeof text !== "string" ||
      text.length > POLICY_VIOLATION_TEXT_MAX_CHARS
    ) {
      return undefined;
    }
    const violation: PolicyViolation = { ruleId, path, line, column, text };
    outputBytes += Buffer.byteLength(JSON.stringify(violation), "utf8") + 2;
    if (outputBytes > maxOutputBytes) return undefined;
    violations.push(violation);
  }

  return { violations, truncated: raw.truncated };
};

interface WorkerPayload {
  readonly rules: ReadonlyArray<{
    readonly id: string;
    readonly pattern: string;
    readonly flags?: PolicyRuleFlags | undefined;
    readonly scope: PolicyScope;
  }>;
  readonly files: ReadonlyArray<{
    readonly path: string;
    readonly lines: ReadonlyArray<string>;
    readonly addedLines: "all" | ReadonlyArray<number>;
    readonly ruleIds?: ReadonlyArray<string> | undefined;
    readonly builtins: ReadonlyArray<PolicyBuiltin>;
  }>;
  readonly maxViolations: number;
  readonly maxOutputBytes: number;
}

const buildWorkerPayload = (
  input: PolicyScanInput,
  maxViolations: number,
  maxOutputBytes: number,
): WorkerPayload => {
  const defaultBuiltins = input.builtins ?? [];
  return {
    rules: input.rules.map((rule) => ({
      id: rule.id,
      pattern: rule.pattern,
      ...(rule.flags === undefined ? {} : { flags: rule.flags }),
      scope: rule.scope,
    })),
    files: input.files.map((file) => ({
      path: file.path,
      lines: file.lines,
      addedLines: file.addedLines,
      ...(file.ruleIds === undefined ? {} : { ruleIds: file.ruleIds }),
      builtins:
        file.builtins ??
        defaultBuiltins.filter((builtin) => isBuiltinApplicablePath(builtin, file.path)),
    })),
    maxViolations,
    maxOutputBytes,
  };
};

const awaitWorkerScan = (
  worker: NodeWorkerThreads.Worker,
  payload: WorkerPayload,
  timeoutMs: number,
  maxViolations: number,
  maxOutputBytes: number,
  onWorkerStart?: ((worker: { readonly threadId: number }) => void) | undefined,
): Effect.Effect<PolicyScanResult, PolicyWorkerError> =>
  Effect.callback<PolicyScanResult, PolicyWorkerError>((resume) => {
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const cleanup = () => {
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      worker.off("message", onMessage);
      worker.off("error", onError);
      worker.off("exit", onExit);
    };

    const finish = (effect: Effect.Effect<PolicyScanResult, PolicyWorkerError>) => {
      if (settled) return;
      settled = true;
      cleanup();
      resume(effect);
    };

    const onMessage = (raw: unknown) => {
      const validated = validateWorkerResponse(raw, maxViolations, maxOutputBytes);
      if (validated === undefined) {
        finish(Effect.fail(new PolicyWorkerError({ code: "policy_crash" })));
        return;
      }
      finish(Effect.succeed(validated));
    };

    const onError = (error: Error) => {
      finish(Effect.fail(new PolicyWorkerError({ code: "policy_crash", cause: error })));
    };

    const onExit = (code: number) => {
      finish(
        Effect.fail(
          new PolicyWorkerError({
            code: "policy_crash",
            cause: new Error(`Policy worker exited with code ${code}`),
          }),
        ),
      );
    };

    worker.on("message", onMessage);
    worker.on("error", onError);
    worker.on("exit", onExit);

    // @effect-diagnostics-next-line globalTimersInEffect:off -- worker timeout counts real wall-clock time.
    timer = setTimeout(() => {
      finish(Effect.fail(new PolicyWorkerError({ code: "policy_timeout", timeoutMs })));
    }, timeoutMs);

    // oxlint-disable-next-line unicorn/require-post-message-target-origin -- worker_threads has no origin.
    worker.postMessage(payload);
    onWorkerStart?.({ threadId: worker.threadId });

    return Effect.sync(() => {
      settled = true;
      cleanup();
    });
  });

export const runPolicyScan = Effect.fn("PlanPolicyWorker.runPolicyScan")(function* (
  input: PolicyScanInput,
  options?: PolicyScanOptions,
) {
  const timeoutMs =
    options?.timeoutMs !== undefined && Number.isFinite(options.timeoutMs) && options.timeoutMs > 0
      ? Math.trunc(options.timeoutMs)
      : POLICY_WORKER_TIMEOUT_MS;
  const maxInputBytes =
    options?.maxInputBytes !== undefined &&
    Number.isFinite(options.maxInputBytes) &&
    options.maxInputBytes > 0
      ? Math.trunc(options.maxInputBytes)
      : POLICY_MAX_INPUT_BYTES;
  const maxViolations =
    options?.maxViolations !== undefined &&
    Number.isFinite(options.maxViolations) &&
    options.maxViolations >= 1
      ? Math.trunc(options.maxViolations)
      : POLICY_MAX_VIOLATIONS;
  const maxOutputBytes =
    options?.maxOutputBytes !== undefined &&
    Number.isFinite(options.maxOutputBytes) &&
    options.maxOutputBytes >= 128
      ? Math.trunc(options.maxOutputBytes)
      : POLICY_MAX_OUTPUT_BYTES;

  for (const rule of input.rules) {
    const checked = validatePolicyRegex(rule.pattern, rule.flags);
    if (!checked.ok) {
      return yield* new PolicyWorkerError({ code: "invalid_rule", ruleId: rule.id });
    }
  }

  const measured = measurePolicyInputBytes(input, maxInputBytes);
  if (!measured.ok) {
    return yield* new PolicyWorkerError({
      code: "input_too_large",
      bytes: measured.bytes,
      limitBytes: measured.limitBytes,
    });
  }

  const hasAnyRuleOrBuiltin =
    input.rules.length > 0 ||
    (input.builtins !== undefined && input.builtins.length > 0) ||
    input.files.some((file) => file.builtins !== undefined && file.builtins.length > 0);
  if (input.files.length === 0 || !hasAnyRuleOrBuiltin) {
    return { violations: [], truncated: false } satisfies PolicyScanResult;
  }

  const payload = buildWorkerPayload(input, maxViolations, maxOutputBytes);

  return yield* Effect.scoped(
    Effect.gen(function* () {
      const worker = yield* Effect.acquireRelease(
        Effect.sync(() => {
          const created = new NodeWorkerThreads.Worker(POLICY_WORKER_SOURCE, POLICY_WORKER_OPTIONS);
          created.stdout.on("data", () => undefined);
          created.stderr.on("data", () => undefined);
          if (options?.onWorkerExit !== undefined) {
            created.once("exit", options.onWorkerExit);
          }
          return created;
        }),
        (created) =>
          Effect.promise(() =>
            created.terminate().then(
              () => undefined,
              () => undefined,
            ),
          ),
      );
      return yield* awaitWorkerScan(
        worker,
        payload,
        timeoutMs,
        maxViolations,
        maxOutputBytes,
        options?.onWorkerStart,
      );
    }),
  );
});
