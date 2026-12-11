import { findExclusiveHolder } from "./planWire.ts";

export const GATE_DP_BUDGET = 8_000_000;
export const GATE_ERROR_LIMIT = 40;
export const GATE_WARNING_LIMIT = 20;
const GATE_NODE_IDS_LIMIT = 8;
const GATE_COLLISION_PATTERNS_LIMIT = 3;
const GATE_DELTA_NEW_KEYS_LIMIT = 20;
const PATTERN_MAX_LENGTH = 120;
const PATTERN_MAX_SEGMENTS = 16;
const PATTERN_MAX_WILDCARDS = 6;
const PATH_MAX_LENGTH = 256;
const SEGMENT_MAX_LENGTH = 120;
const MAX_LAUNCH_COUNT = 20;

export type PlanNodeKind =
  | "seam"
  | "lane"
  | "build"
  | "review"
  | "decision"
  | "hotfix"
  | "milestone";
export type PlanNodeStatus = "pending" | "running" | "done" | "failed" | "blocked";

export type GateErrorCode =
  | "missing_dependency"
  | "cycle"
  | "unreachable"
  | "file_collision"
  | "interface_no_producer"
  | "interface_multiple_producers"
  | "interface_consumer_not_downstream"
  | "kind_owns_files"
  | "gate_budget_exceeded";

export type GateWarningCode =
  | "review_without_target"
  | "decision_gates_nothing"
  | "isolated"
  | "interface_unused";

export type GateIssueCode = GateErrorCode | GateWarningCode;

export interface ValidationIssue {
  readonly code: GateIssueCode;
  readonly key: string;
  readonly nodeIds: readonly string[];
  readonly patterns?: readonly (readonly [number, number])[];
  readonly interface?: string;
  readonly detail: string;
}

export interface GateView {
  readonly valid: boolean;
  readonly totalErrors: number;
  readonly totalWarnings: number;
  readonly errors: readonly ValidationIssue[];
  readonly warnings: readonly ValidationIssue[];
  readonly truncated: boolean;
}

export interface GateBudget {
  readonly limit: number;
  used: number;
  exceeded: boolean;
}

export interface ParsedOwnedPattern {
  readonly canonical: string;
  readonly segments: readonly string[];
  readonly kind: "file" | "directory" | "glob";
  readonly wildcardCount: number;
  readonly hasLeadingWildcard: boolean;
  readonly literalPrefix: readonly string[];
}

export type ParsePatternResult =
  | { readonly ok: true; readonly pattern: ParsedOwnedPattern }
  | { readonly ok: false; readonly reason: string };

export type ParseRepoPathResult =
  | { readonly ok: true; readonly path: string; readonly segments: readonly string[] }
  | { readonly ok: false; readonly reason: string };

export interface GateNodeInput {
  readonly nodeId: string;
  readonly kind: PlanNodeKind;
  readonly status?: PlanNodeStatus;
  readonly ownedFiles: readonly string[];
  readonly interfacesProduced: readonly string[];
  readonly interfacesConsumed: readonly string[];
  readonly dependsOn?: readonly string[];
  readonly launchCount?: number;
  readonly sortKey?: number;
  readonly reviewSlot?: string | null | undefined;
  readonly exclusiveResource?: string | null | undefined;
}

export interface GateEdgeInput {
  readonly nodeId: string;
  readonly dependsOn: string;
}

export interface GateFindingInput {
  readonly findingId: string;
  readonly nodeId: string | null;
  readonly status: "open" | "assigned" | "verified_closed" | "owner_deferred";
}

export interface GateValidateOptions {
  readonly ambientFiles?: ReadonlyArray<string>;
  readonly landedInterfaces?: ReadonlySet<string> | ReadonlyArray<string>;
  readonly landedProducers?: ReadonlyMap<string, ReadonlyArray<string>> | undefined;
  readonly budget?: number;
  readonly maxErrors?: number;
  readonly maxWarnings?: number;
}

export interface GateValidationResult extends GateView {
  readonly budgetExceeded: boolean;
  readonly errorKeys: ReadonlySet<string>;
  readonly warningKeys: ReadonlySet<string>;
  readonly cellsUsed: number;
  readonly pairOverlaps: ReadonlyMap<string, boolean>;
}

export interface GateDelta {
  readonly allowed: boolean;
  readonly budgetExceeded: boolean;
  readonly addedKeys: readonly string[];
  readonly totalAdded: number;
  readonly removedKeys: readonly string[];
  readonly totalRemoved: number;
}

export interface WithheldNode {
  readonly nodeId: string;
  readonly runningNodeId: string;
  readonly reason: "files" | "slot" | "resource";
  readonly key?: string | undefined;
}

export interface ReadySetResult {
  readonly ready: readonly string[];
  readonly withheld: readonly WithheldNode[];
  readonly dpCellsUsed: number;
}

const WS_RE = /\s/u;
const WILDCARD_ONLY_SEGMENT_RE = /^\*+$/;
const SEG_INF = SEGMENT_MAX_LENGTH + 1;
const PATH_INF = PATH_MAX_LENGTH + 1;

const CHAR_DOT = 0;
const CHAR_PLAIN = 1;
const CHAR_SPACE = 2;

export const compareUtf8 = (a: string, b: string): number => {
  let i = 0;
  const len = Math.min(a.length, b.length);
  while (i < len) {
    const pa = a.codePointAt(i)!;
    const pb = b.codePointAt(i)!;
    if (pa !== pb) return pa < pb ? -1 : 1;
    i += pa > 0xffff ? 2 : 1;
  }
  return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
};

export const createGateBudget = (limit: number = GATE_DP_BUDGET): GateBudget => ({
  limit,
  used: 0,
  exceeded: false,
});

const chargeBudget = (budget: GateBudget, cells: number): boolean => {
  if (budget.exceeded) return false;
  budget.used += cells;
  if (budget.used > budget.limit) {
    budget.exceeded = true;
    return false;
  }
  return true;
};

const isWellFormedUnicode = (value: string): boolean => {
  for (let i = 0; i < value.length; i++) {
    const code = value.charCodeAt(i);
    if (code >= 0xd800 && code <= 0xdbff) {
      if (i + 1 >= value.length) return false;
      const next = value.charCodeAt(i + 1);
      if (next < 0xdc00 || next > 0xdfff) return false;
      i++;
    } else if (code >= 0xdc00 && code <= 0xdfff) {
      return false;
    }
  }
  return true;
};

const isForbiddenSegmentCodePoint = (cp: number): boolean =>
  cp <= 0x1f || cp === 0x7f || cp === 0x2f || cp === 0x5c;

const toScalars = (segment: string): string[] => {
  const scalars: string[] = [];
  for (let i = 0; i < segment.length;) {
    const cp = segment.codePointAt(i)!;
    const width = cp > 0xffff ? 2 : 1;
    scalars.push(segment.slice(i, i + width));
    i += width;
  }
  return scalars;
};

const validateSegmentCommon = (segment: string): string | null => {
  if (segment.length === 0) return "empty path segment";
  if (segment.length > SEGMENT_MAX_LENGTH) {
    return `segment exceeds ${SEGMENT_MAX_LENGTH} code units`;
  }
  if (segment === "." || segment === "..") return `forbidden segment "${segment}"`;
  let lastScalar = "";
  for (let i = 0; i < segment.length;) {
    const cp = segment.codePointAt(i)!;
    if (isForbiddenSegmentCodePoint(cp)) return "forbidden character in segment";
    const width = cp > 0xffff ? 2 : 1;
    lastScalar = segment.slice(i, i + width);
    i += width;
  }
  if (WS_RE.test(lastScalar)) return "segment must not end in whitespace";
  return null;
};

const isValidLiteralSegment = (segment: string): boolean =>
  isWellFormedUnicode(segment) && validateSegmentCommon(segment) === null;

const hasWildcardChars = (segment: string): boolean =>
  segment.includes("*") || segment.includes("?");

export const parseOwnedPattern = (raw: string): ParsePatternResult => {
  if (raw.length === 0) return { ok: false, reason: "empty pattern" };
  if (raw.length > PATTERN_MAX_LENGTH) {
    return { ok: false, reason: `pattern exceeds ${PATTERN_MAX_LENGTH} code units` };
  }
  if (!isWellFormedUnicode(raw)) return { ok: false, reason: "invalid Unicode (lone surrogate)" };
  if (raw.startsWith("/")) return { ok: false, reason: "leading slash is not allowed" };

  const isDirShorthand = raw.endsWith("/");
  const body = isDirShorthand ? raw.slice(0, -1) : raw;
  if (body.length === 0 || body.endsWith("/")) {
    return { ok: false, reason: "empty path segment" };
  }

  const canonical = isDirShorthand ? `${body}/**` : raw;
  if (canonical.length > PATTERN_MAX_LENGTH) {
    return { ok: false, reason: `canonical pattern exceeds ${PATTERN_MAX_LENGTH} code units` };
  }

  const segments = canonical.split("/");
  if (segments.length > PATTERN_MAX_SEGMENTS) {
    return { ok: false, reason: `pattern exceeds ${PATTERN_MAX_SEGMENTS} segments` };
  }

  let wildcardCount = 0;
  for (const segment of segments) {
    const segErr = validateSegmentCommon(segment);
    if (segErr !== null) return { ok: false, reason: segErr };
    if (segment === "**") {
      wildcardCount++;
      continue;
    }
    if (segment.includes("**")) {
      return { ok: false, reason: '"**" must be a whole segment' };
    }
    for (let i = 0; i < segment.length; i++) {
      const ch = segment.charCodeAt(i);
      if (ch === 0x2a || ch === 0x3f) wildcardCount++;
    }
  }

  if (wildcardCount > PATTERN_MAX_WILDCARDS) {
    return { ok: false, reason: `pattern exceeds ${PATTERN_MAX_WILDCARDS} wildcards` };
  }

  const firstWildcard = segments.findIndex(hasWildcardChars);
  const hasLeadingWildcard = firstWildcard === 0;
  const kind: ParsedOwnedPattern["kind"] =
    wildcardCount === 0 ? "file" : isDirShorthand ? "directory" : "glob";

  return {
    ok: true,
    pattern: {
      canonical,
      segments,
      kind,
      wildcardCount,
      hasLeadingWildcard,
      literalPrefix: firstWildcard === -1 ? segments : segments.slice(0, firstWildcard),
    },
  };
};

export const isWholeRepoPattern = (pattern: ParsedOwnedPattern): boolean =>
  pattern.segments.every((segment) => WILDCARD_ONLY_SEGMENT_RE.test(segment));

export const canonicalizeNewOwnedPatterns = (
  patterns: readonly string[],
):
  | { readonly ok: true; readonly patterns: readonly string[] }
  | { readonly ok: false; readonly index: number; readonly reason: string } => {
  for (let i = 0; i < patterns.length; i++) {
    const parsed = parseOwnedPattern(patterns[i]!);
    if (parsed.ok && isWholeRepoPattern(parsed.pattern)) {
      return { ok: false, index: i, reason: "pattern matches the whole repository" };
    }
  }
  return canonicalizeOwnedPatterns(patterns);
};

const literalPrefixesCompatible = (a: ParsedOwnedPattern, b: ParsedOwnedPattern): boolean => {
  const shared = Math.min(a.literalPrefix.length, b.literalPrefix.length);
  for (let i = 0; i < shared; i++) {
    if (a.literalPrefix[i] !== b.literalPrefix[i]) return false;
  }
  return true;
};

export const canonicalizeOwnedPatterns = (
  patterns: readonly string[],
):
  | { readonly ok: true; readonly patterns: readonly string[] }
  | { readonly ok: false; readonly index: number; readonly reason: string } => {
  const unique = new Set<string>();
  for (let i = 0; i < patterns.length; i++) {
    const parsed = parseOwnedPattern(patterns[i]!);
    if (!parsed.ok) return { ok: false, index: i, reason: parsed.reason };
    unique.add(parsed.pattern.canonical);
  }
  return { ok: true, patterns: [...unique].toSorted(compareUtf8) };
};

export const parseRepoPath = (raw: string): ParseRepoPathResult => {
  if (raw.length === 0) return { ok: false, reason: "empty path" };
  if (raw.length > PATH_MAX_LENGTH) {
    return { ok: false, reason: `path exceeds ${PATH_MAX_LENGTH} code units` };
  }
  if (!isWellFormedUnicode(raw)) return { ok: false, reason: "invalid Unicode (lone surrogate)" };
  if (raw.startsWith("/") || raw.endsWith("/")) {
    return { ok: false, reason: "leading or trailing slash is not allowed" };
  }
  const segments = raw.split("/");
  for (const segment of segments) {
    const segErr = validateSegmentCommon(segment);
    if (segErr !== null) return { ok: false, reason: segErr };
  }
  return { ok: true, path: raw, segments };
};

export const normalizeRepoPath = (raw: string): string | null => {
  const parsed = parseRepoPath(raw);
  return parsed.ok ? parsed.path : null;
};

const matchSegmentExact = (patternSeg: string, pathSeg: string): boolean => {
  if (!hasWildcardChars(patternSeg)) return patternSeg === pathSeg;
  const p = toScalars(patternSeg);
  const s = toScalars(pathSeg);
  let pi = 0;
  let si = 0;
  let starPi = -1;
  let starSi = -1;
  while (si < s.length) {
    if (pi < p.length && (p[pi] === "?" || p[pi] === s[si])) {
      pi++;
      si++;
    } else if (pi < p.length && p[pi] === "*") {
      starPi = pi;
      starSi = si;
      pi++;
    } else if (starPi !== -1) {
      pi = starPi + 1;
      starSi++;
      si = starSi;
    } else {
      return false;
    }
  }
  while (pi < p.length && p[pi] === "*") pi++;
  return pi === p.length;
};

const resolvePattern = (input: ParsedOwnedPattern | string): ParsedOwnedPattern | null => {
  if (typeof input !== "string") return input;
  const parsed = parseOwnedPattern(input);
  return parsed.ok ? parsed.pattern : null;
};

export const matchesOwnedPattern = (
  pattern: ParsedOwnedPattern | string,
  repoPath: string,
): boolean => {
  const p = resolvePattern(pattern);
  if (p === null) return false;
  const parsedPath = parseRepoPath(repoPath);
  if (!parsedPath.ok) return false;

  const pSegs = p.segments;
  const sSegs = parsedPath.segments;
  let pi = 0;
  let si = 0;
  let globstarPi = -1;
  let globstarSi = -1;

  while (si < sSegs.length) {
    if (pi < pSegs.length && pSegs[pi] === "**") {
      globstarPi = pi;
      globstarSi = si;
      pi++;
    } else if (pi < pSegs.length && matchSegmentExact(pSegs[pi]!, sSegs[si]!)) {
      pi++;
      si++;
    } else if (globstarPi !== -1) {
      pi = globstarPi + 1;
      globstarSi++;
      si = globstarSi;
    } else {
      return false;
    }
  }
  while (pi < pSegs.length && pSegs[pi] === "**") pi++;
  return pi === pSegs.length;
};

const scalarClass = (scalar: string): number =>
  scalar === "." ? CHAR_DOT : WS_RE.test(scalar) ? CHAR_SPACE : CHAR_PLAIN;

const transitionState = (state: number, charClass: number): number => {
  if (charClass === CHAR_SPACE) return 7;
  if (charClass === CHAR_PLAIN) return 6;
  const k = state >> 1;
  if (k === 0) return 2;
  if (k === 1) return 4;
  return 6;
};

const emitChar = (
  src: Uint8Array,
  srcOffset: number,
  dst: Uint8Array,
  dstOffset: number,
  charClass: number,
  cost: number,
): void => {
  for (let s = 0; s < 8; s++) {
    const v = src[srcOffset + s]!;
    if (v >= SEG_INF) continue;
    const next = v + cost;
    if (next >= SEG_INF) continue;
    const ns = transitionState(s, charClass);
    if (next < dst[dstOffset + ns]!) dst[dstOffset + ns] = next;
  }
};

const emitAnyChar = (
  src: Uint8Array,
  srcOffset: number,
  dst: Uint8Array,
  dstOffset: number,
): void => {
  for (let s = 0; s < 8; s++) {
    const v = src[srcOffset + s]!;
    if (v >= SEG_INF) continue;
    const next = v + 1;
    if (next >= SEG_INF) continue;
    const dotState = transitionState(s, CHAR_DOT);
    if (next < dst[dstOffset + dotState]!) dst[dstOffset + dotState] = next;
    if (next < dst[dstOffset + 6]!) dst[dstOffset + 6] = next;
    if (next < dst[dstOffset + 7]!) dst[dstOffset + 7] = next;
  }
};

// Topological pass over k (0 -> 1 -> 2 -> 3) plus trailingWs flip on other; positive +1 cost avoids cycles.
const relaxStarStar = (row: Uint8Array, offset: number): void => {
  const v0 = row[offset]!;
  if (v0 + 1 < SEG_INF) {
    const next = v0 + 1;
    if (next < row[offset + 2]!) row[offset + 2] = next;
    if (next < row[offset + 6]!) row[offset + 6] = next;
    if (next < row[offset + 7]!) row[offset + 7] = next;
  }
  const v2 = row[offset + 2]!;
  if (v2 + 1 < SEG_INF) {
    const next = v2 + 1;
    if (next < row[offset + 4]!) row[offset + 4] = next;
    if (next < row[offset + 6]!) row[offset + 6] = next;
    if (next < row[offset + 7]!) row[offset + 7] = next;
  }
  const v4 = row[offset + 4]!;
  if (v4 + 1 < SEG_INF) {
    const next = v4 + 1;
    if (next < row[offset + 6]!) row[offset + 6] = next;
    if (next < row[offset + 7]!) row[offset + 7] = next;
  }
  const v7 = row[offset + 7]!;
  if (v7 + 1 < row[offset + 6]!) row[offset + 6] = v7 + 1;
  const v6 = row[offset + 6]!;
  if (v6 + 1 < row[offset + 7]!) row[offset + 7] = v6 + 1;
};

const copyCellMin = (
  src: Uint8Array,
  srcOffset: number,
  dst: Uint8Array,
  dstOffset: number,
): void => {
  for (let s = 0; s < 8; s++) {
    const v = src[srcOffset + s]!;
    if (v < dst[dstOffset + s]!) dst[dstOffset + s] = v;
  }
};

const segMinLenInternal = (
  a: string,
  b: string,
  budget: GateBudget,
  memo: Map<string, number> | undefined,
  callerChargedCell: boolean,
): number => {
  if (budget.exceeded) return Infinity;
  const aHasWild = hasWildcardChars(a);
  const bHasWild = hasWildcardChars(b);

  if (!aHasWild && !bHasWild) {
    if (!callerChargedCell && !chargeBudget(budget, 1)) return Infinity;
    return a === b && isValidLiteralSegment(a) ? a.length : Infinity;
  }
  if (a === "*" && !bHasWild) {
    if (!callerChargedCell && !chargeBudget(budget, 1)) return Infinity;
    return isValidLiteralSegment(b) ? b.length : Infinity;
  }
  if (b === "*" && !aHasWild) {
    if (!callerChargedCell && !chargeBudget(budget, 1)) return Infinity;
    return isValidLiteralSegment(a) ? a.length : Infinity;
  }

  const key = compareUtf8(a, b) <= 0 ? `${a}\0${b}` : `${b}\0${a}`;
  const cached = memo?.get(key);
  if (cached !== undefined) return cached;

  if (!isWellFormedUnicode(a) || !isWellFormedUnicode(b)) {
    memo?.set(key, Infinity);
    return Infinity;
  }

  const atomsA = toScalars(a);
  const atomsB = toScalars(b);
  const m = atomsA.length;
  const n = atomsB.length;
  const cells = (m + 1) * (n + 1) * 8;
  if (!chargeBudget(budget, cells)) return Infinity;

  const classA = new Int8Array(m);
  const lenA = new Uint8Array(m);
  for (let i = 0; i < m; i++) {
    const atom = atomsA[i]!;
    if (atom === "*") {
      classA[i] = -1;
    } else if (atom === "?") {
      classA[i] = -2;
    } else if (isForbiddenSegmentCodePoint(atom.codePointAt(0)!)) {
      classA[i] = -3;
    } else {
      classA[i] = scalarClass(atom);
      lenA[i] = atom.length;
    }
  }

  const classB = new Int8Array(n);
  const lenB = new Uint8Array(n);
  for (let j = 0; j < n; j++) {
    const atom = atomsB[j]!;
    if (atom === "*") {
      classB[j] = -1;
    } else if (atom === "?") {
      classB[j] = -2;
    } else if (isForbiddenSegmentCodePoint(atom.codePointAt(0)!)) {
      classB[j] = -3;
    } else {
      classB[j] = scalarClass(atom);
      lenB[j] = atom.length;
    }
  }

  const stride = (n + 1) * 8;
  let curr = new Uint8Array(stride);
  let next = new Uint8Array(stride);
  curr.fill(SEG_INF);
  next.fill(SEG_INF);
  curr[0] = 0;

  for (let i = 0; i <= m; i++) {
    const aKind = i < m ? classA[i]! : -4;
    for (let j = 0; j <= n; j++) {
      const off = j * 8;
      let anyReachable = false;
      for (let s = 0; s < 8; s++) {
        if (curr[off + s]! < SEG_INF) {
          anyReachable = true;
          break;
        }
      }
      if (!anyReachable) continue;

      const bKind = j < n ? classB[j]! : -4;

      if (aKind === -1 && bKind === -1) {
        relaxStarStar(curr, off);
      }

      if (aKind === -1) {
        copyCellMin(curr, off, next, off);
      }
      if (bKind === -1) {
        copyCellMin(curr, off, curr, off + 8);
      }

      if (aKind === -1 && j < n && bKind !== -1) {
        if (bKind === -2) {
          emitAnyChar(curr, off, curr, off + 8);
        } else if (bKind >= 0) {
          emitChar(curr, off, curr, off + 8, bKind, lenB[j]!);
        }
      } else if (bKind === -1 && i < m && aKind !== -1) {
        if (aKind === -2) {
          emitAnyChar(curr, off, next, off);
        } else if (aKind >= 0) {
          emitChar(curr, off, next, off, aKind, lenA[i]!);
        }
      } else if (i < m && j < n && aKind !== -1 && bKind !== -1) {
        const diagOff = off + 8;
        if (aKind === -2 && bKind === -2) {
          emitAnyChar(curr, off, next, diagOff);
        } else if (aKind === -2 && bKind >= 0) {
          emitChar(curr, off, next, diagOff, bKind, lenB[j]!);
        } else if (bKind === -2 && aKind >= 0) {
          emitChar(curr, off, next, diagOff, aKind, lenA[i]!);
        } else if (aKind >= 0 && bKind >= 0 && atomsA[i] === atomsB[j]) {
          emitChar(curr, off, next, diagOff, aKind, lenA[i]!);
        }
      }
    }

    if (i < m) {
      const tmp = curr;
      curr = next;
      next = tmp;
      next.fill(SEG_INF);
    }
  }

  const best = curr[n * 8 + 6]!;
  const result = best <= SEGMENT_MAX_LENGTH ? best : Infinity;
  memo?.set(key, result);
  return result;
};

export const segMinLen = (
  a: string,
  b: string,
  budget: GateBudget = createGateBudget(),
  memo?: Map<string, number>,
): number => segMinLenInternal(a, b, budget, memo, false);

export const pathMinLen = (
  p: readonly string[],
  q: readonly string[],
  budget: GateBudget = createGateBudget(),
  memo?: Map<string, number>,
): number => {
  if (budget.exceeded) return Infinity;
  const m = p.length;
  const n = q.length;
  const cols = n + 1;
  const empty = new Uint8Array((m + 1) * cols);
  const minLen = new Uint16Array((m + 1) * cols);
  minLen.fill(PATH_INF);
  empty[0] = 1;

  const pushSeg = (fromEmpty: boolean, fromLen: number, segLen: number, ti: number, tj: number) => {
    if (segLen > SEGMENT_MAX_LENGTH) return;
    const idx = ti * cols + tj;
    if (fromEmpty && segLen <= PATH_MAX_LENGTH && segLen < minLen[idx]!) {
      minLen[idx] = segLen;
    }
    if (fromLen < PATH_INF) {
      const nextLen = fromLen + 1 + segLen;
      if (nextLen <= PATH_MAX_LENGTH && nextLen < minLen[idx]!) {
        minLen[idx] = nextLen;
      }
    }
  };

  for (let i = 0; i <= m; i++) {
    const pSeg = i < m ? p[i]! : null;
    for (let j = 0; j <= n; j++) {
      const idx = i * cols + j;
      const isEmpty = empty[idx] === 1;
      let curLen = minLen[idx]!;
      if (!isEmpty && curLen >= PATH_INF) continue;

      if (!chargeBudget(budget, 1)) return Infinity;

      const qSeg = j < n ? q[j]! : null;

      if (pSeg === "**" && qSeg === "**") {
        if (isEmpty && curLen > 1) {
          curLen = 1;
          minLen[idx] = 1;
        }
      }

      if (pSeg === "**") {
        const down = (i + 1) * cols + j;
        if (isEmpty) empty[down] = 1;
        if (curLen < minLen[down]!) minLen[down] = curLen;
      }
      if (qSeg === "**") {
        const right = i * cols + (j + 1);
        if (isEmpty) empty[right] = 1;
        if (curLen < minLen[right]!) minLen[right] = curLen;
      }

      if (pSeg === "**" && qSeg !== null && qSeg !== "**") {
        const s = segMinLenInternal("*", qSeg, budget, memo, true);
        if (budget.exceeded) return Infinity;
        pushSeg(isEmpty, curLen, s, i, j + 1);
      } else if (qSeg === "**" && pSeg !== null && pSeg !== "**") {
        const s = segMinLenInternal(pSeg, "*", budget, memo, true);
        if (budget.exceeded) return Infinity;
        pushSeg(isEmpty, curLen, s, i + 1, j);
      } else if (pSeg !== null && qSeg !== null && pSeg !== "**" && qSeg !== "**") {
        const s = segMinLenInternal(pSeg, qSeg, budget, memo, true);
        if (budget.exceeded) return Infinity;
        pushSeg(isEmpty, curLen, s, i + 1, j + 1);
      }
    }
  }

  const best = minLen[m * cols + n]!;
  return best <= PATH_MAX_LENGTH ? best : Infinity;
};

export const patternsOverlap = (
  a: ParsedOwnedPattern | string,
  b: ParsedOwnedPattern | string,
  budget: GateBudget = createGateBudget(),
  memo?: Map<string, number>,
): boolean => {
  const patA = resolvePattern(a);
  const patB = resolvePattern(b);
  if (patA === null || patB === null) return false;
  if (!literalPrefixesCompatible(patA, patB)) return false;
  return pathMinLen(patA.segments, patB.segments, budget, memo) <= PATH_MAX_LENGTH;
};

export const orderedPairKey = (a: string, b: string): string =>
  compareUtf8(a, b) <= 0 ? `${a}\0${b}` : `${b}\0${a}`;

export const toGateView = (result: GateValidationResult): GateView => ({
  valid: result.valid,
  totalErrors: result.totalErrors,
  totalWarnings: result.totalWarnings,
  errors: result.errors,
  warnings: result.warnings,
  truncated: result.truncated,
});

/** Conservative: true only when every path the pattern can match is inside an ambient pattern. */
const coveredByAmbient = (
  pattern: ParsedOwnedPattern,
  ambient: ReadonlyArray<ParsedOwnedPattern>,
): boolean =>
  ambient.some((amb) => {
    const a = amb.segments;
    const p = pattern.segments;
    for (let i = 0; i < a.length; i++) {
      if (a[i] === "**") return i === a.length - 1 && i <= p.length;
      const seg = p[i];
      if (seg === undefined || seg === "**") return false;
      if (a[i] !== "*" && a[i] !== seg) return false;
    }
    return a.length === p.length;
  });

export const validatePlanGate1 = (
  nodes: readonly GateNodeInput[],
  edges: readonly GateEdgeInput[] = [],
  _findings: readonly GateFindingInput[] = [],
  options: GateValidateOptions = {},
): GateValidationResult => {
  const budget = createGateBudget(options.budget ?? GATE_DP_BUDGET);
  const maxErrors = options.maxErrors ?? GATE_ERROR_LIMIT;
  const maxWarnings = options.maxWarnings ?? GATE_WARNING_LIMIT;

  const sortedNodes = [...nodes].toSorted((a, b) => compareUtf8(a.nodeId, b.nodeId));
  const n = sortedNodes.length;
  const indexById = new Map<string, number>();
  for (let i = 0; i < n; i++) {
    indexById.set(sortedNodes[i]!.nodeId, i);
  }

  const allErrors: ValidationIssue[] = [];
  const allWarnings: ValidationIssue[] = [];

  const adj: number[][] = Array.from({ length: n }, () => []);
  const revAdj: number[][] = Array.from({ length: n }, () => []);
  const hasSelfLoop = new Uint8Array(n);
  const seenEdges = new Set<string>();
  const seenMissing = new Set<string>();

  const recordEdge = (fromId: string, toId: string): void => {
    const fromIdx = indexById.get(fromId);
    if (fromIdx === undefined) return;
    const edgeKey = `${fromId}\0${toId}`;
    if (seenEdges.has(edgeKey)) return;
    seenEdges.add(edgeKey);

    const toIdx = indexById.get(toId);
    if (toIdx === undefined) {
      if (!seenMissing.has(edgeKey)) {
        seenMissing.add(edgeKey);
        allErrors.push({
          code: "missing_dependency",
          key: `missing_dependency|${fromId}|${toId}`,
          nodeIds: [fromId],
          detail: `Node ${fromId} depends on missing node ${toId}.`,
        });
      }
      return;
    }

    adj[fromIdx]!.push(toIdx);
    revAdj[toIdx]!.push(fromIdx);
    if (fromIdx === toIdx) hasSelfLoop[fromIdx] = 1;
  };

  for (const node of sortedNodes) {
    if (node.dependsOn) {
      for (const dep of node.dependsOn) recordEdge(node.nodeId, dep);
    }
  }
  for (const edge of edges) {
    recordEdge(edge.nodeId, edge.dependsOn);
  }

  for (let i = 0; i < n; i++) {
    adj[i]!.sort((a, b) => a - b);
    revAdj[i]!.sort((a, b) => a - b);
  }

  let tarjanIndex = 0;
  const indices = new Int32Array(n).fill(-1);
  const lowlink = new Int32Array(n);
  const onStack = new Uint8Array(n);
  const stack: number[] = [];
  const sccs: number[][] = [];
  const sccOf = new Int32Array(n).fill(-1);

  const strongConnect = (v: number): void => {
    indices[v] = tarjanIndex;
    lowlink[v] = tarjanIndex;
    tarjanIndex++;
    stack.push(v);
    onStack[v] = 1;
    for (const w of adj[v]!) {
      if (indices[w] === -1) {
        strongConnect(w);
        if (lowlink[w]! < lowlink[v]!) lowlink[v] = lowlink[w]!;
      } else if (onStack[w]) {
        if (indices[w]! < lowlink[v]!) lowlink[v] = indices[w]!;
      }
    }
    if (lowlink[v] === indices[v]) {
      const scc: number[] = [];
      const sccId = sccs.length;
      while (true) {
        const w = stack.pop()!;
        onStack[w] = 0;
        sccOf[w] = sccId;
        scc.push(w);
        if (w === v) break;
      }
      scc.sort((a, b) => a - b);
      sccs.push(scc);
    }
  };

  for (let i = 0; i < n; i++) {
    if (indices[i] === -1) strongConnect(i);
  }

  const numSccs = sccs.length;
  const isCyclicScc = new Uint8Array(numSccs);
  const sccDownstreamOfCycle = new Uint8Array(numSccs);
  const sccNodesMask: bigint[] = new Array(numSccs).fill(0n);
  const sccAncestors: bigint[] = new Array(numSccs).fill(0n);

  for (let s = 0; s < numSccs; s++) {
    const scc = sccs[s]!;
    isCyclicScc[s] = scc.length > 1 || (scc.length === 1 && hasSelfLoop[scc[0]!] === 1) ? 1 : 0;
    let mask = 0n;
    for (const u of scc) mask |= 1n << BigInt(u);
    sccNodesMask[s] = mask;
  }

  // Tarjan pops prerequisite SCCs before dependents, so 0..numSccs-1 is topological order.
  for (let s = 0; s < numSccs; s++) {
    const scc = sccs[s]!;
    let ancMask = 0n;
    let hitsCycle = false;

    for (const u of scc) {
      for (const v of adj[u]!) {
        const depScc = sccOf[v]!;
        if (depScc !== s) {
          ancMask |= sccAncestors[depScc]! | sccNodesMask[depScc]!;
          if (isCyclicScc[depScc] || sccDownstreamOfCycle[depScc]) hitsCycle = true;
        }
      }
    }

    if (isCyclicScc[s]) {
      sccAncestors[s] = ancMask | sccNodesMask[s]!;
      const sccNodeIds = scc.map((u) => sortedNodes[u]!.nodeId).slice(0, GATE_NODE_IDS_LIMIT);
      for (const u of scc) {
        const uId = sortedNodes[u]!.nodeId;
        for (const v of adj[u]!) {
          if (sccOf[v] === s) {
            const vId = sortedNodes[v]!.nodeId;
            allErrors.push({
              code: "cycle",
              key: `cycle|${uId}|${vId}`,
              nodeIds: sccNodeIds,
              detail: `Dependency edge ${uId} -> ${vId} is part of a cycle.`,
            });
          }
        }
      }
    } else {
      sccAncestors[s] = ancMask;
      if (hitsCycle) {
        sccDownstreamOfCycle[s] = 1;
        for (const u of scc) {
          const uId = sortedNodes[u]!.nodeId;
          allErrors.push({
            code: "unreachable",
            key: `unreachable|${uId}`,
            nodeIds: [uId],
            detail: `Node ${uId} is blocked downstream of a dependency cycle.`,
          });
        }
      }
    }
  }

  const nodeAncestors: bigint[] = new Array(n);
  for (let i = 0; i < n; i++) {
    nodeAncestors[i] = sccAncestors[sccOf[i]!]!;
  }

  const isAncestor = (ancIdx: number, descIdx: number): boolean =>
    ((nodeAncestors[descIdx]! >> BigInt(ancIdx)) & 1n) !== 0n;

  const parsedPatternsByNode: (readonly (ParsedOwnedPattern | null)[])[] = sortedNodes.map((node) =>
    node.ownedFiles.map((raw) => {
      const parsed = parseOwnedPattern(raw);
      return parsed.ok ? parsed.pattern : null;
    }),
  );

  const ambientPatterns = (options.ambientFiles ?? []).flatMap((raw) => {
    const parsed = parseOwnedPattern(raw);
    return parsed.ok ? [parsed.pattern] : [];
  });
  const pairOverlaps = new Map<string, boolean>();
  const segMemo = new Map<string, number>();

  for (let a = 0; a < n && !budget.exceeded; a++) {
    const patsA = parsedPatternsByNode[a]!;
    if (patsA.length === 0) continue;
    if (sortedNodes[a]!.status === "done") continue;
    for (let b = a + 1; b < n && !budget.exceeded; b++) {
      const patsB = parsedPatternsByNode[b]!;
      if (patsB.length === 0) continue;
      if (sortedNodes[b]!.status === "done") continue;
      if (isAncestor(a, b) || isAncestor(b, a)) continue;

      const collisions: [number, number][] = [];
      for (let pi = 0; pi < patsA.length && !budget.exceeded; pi++) {
        const patA = patsA[pi];
        if (!patA) continue;
        for (let pj = 0; pj < patsB.length && !budget.exceeded; pj++) {
          const patB = patsB[pj];
          if (!patB) continue;
          if (!literalPrefixesCompatible(patA, patB)) continue;
          if (coveredByAmbient(patA, ambientPatterns) || coveredByAmbient(patB, ambientPatterns)) {
            continue;
          }
          if (pathMinLen(patA.segments, patB.segments, budget, segMemo) <= PATH_MAX_LENGTH) {
            collisions.push([pi, pj]);
            if (collisions.length >= GATE_COLLISION_PATTERNS_LIMIT) break;
          }
        }
        if (collisions.length >= GATE_COLLISION_PATTERNS_LIMIT) break;
      }

      if (budget.exceeded) break;
      const aId = sortedNodes[a]!.nodeId;
      const bId = sortedNodes[b]!.nodeId;
      pairOverlaps.set(`${aId}\0${bId}`, collisions.length > 0);
      if (collisions.length > 0) {
        allErrors.push({
          code: "file_collision",
          key: `file_collision|${aId}|${bId}`,
          nodeIds: [aId, bId],
          patterns: collisions,
          detail: `Concurrent nodes ${aId} and ${bId} have overlapping ownedFiles.`,
        });
      }
    }
  }

  if (budget.exceeded) {
    allErrors.push({
      code: "gate_budget_exceeded",
      key: "gate_budget_exceeded",
      nodeIds: [],
      detail: `Gate-1 overlap check exceeded the ${budget.limit}-cell work budget.`,
    });
  }

  const producersByIface = new Map<string, number[]>();
  const consumersByIface = new Map<string, number[]>();
  for (let i = 0; i < n; i++) {
    const node = sortedNodes[i]!;
    const seenProd = new Set<string>();
    for (const iface of node.interfacesProduced) {
      if (seenProd.has(iface)) continue;
      seenProd.add(iface);
      const list = producersByIface.get(iface) ?? [];
      list.push(i);
      producersByIface.set(iface, list);
    }
    const seenCons = new Set<string>();
    for (const iface of node.interfacesConsumed) {
      if (seenCons.has(iface)) continue;
      seenCons.add(iface);
      const list = consumersByIface.get(iface) ?? [];
      list.push(i);
      consumersByIface.set(iface, list);
    }
  }

  const pushMultipleProducers = (iface: string, a: string, b: string): void => {
    const [pId, qId] = compareUtf8(a, b) <= 0 ? [a, b] : [b, a];
    allErrors.push({
      code: "interface_multiple_producers",
      key: `interface_multiple_producers|${iface}|${pId}|${qId}`,
      nodeIds: [pId, qId],
      interface: iface,
      detail: `Interface ${iface} has multiple producers: ${pId} and ${qId}.`,
    });
  };

  for (const [iface, producers] of producersByIface) {
    const liveIds = producers.map((idx) => sortedNodes[idx]!.nodeId);
    for (let i = 0; i < liveIds.length; i++) {
      for (let j = i + 1; j < liveIds.length; j++) {
        pushMultipleProducers(iface, liveIds[i]!, liveIds[j]!);
      }
    }
    const landedIds = [...new Set(options.landedProducers?.get(iface) ?? [])]
      .filter((id) => !indexById.has(id))
      .toSorted(compareUtf8);
    for (const landedId of landedIds) {
      for (const liveId of liveIds) pushMultipleProducers(iface, landedId, liveId);
    }
    if (!consumersByIface.has(iface)) {
      allWarnings.push({
        code: "interface_unused",
        key: `interface_unused|${iface}`,
        nodeIds: producers.map((idx) => sortedNodes[idx]!.nodeId).slice(0, GATE_NODE_IDS_LIMIT),
        interface: iface,
        detail: `Interface ${iface} is produced but never consumed.`,
      });
    }
  }

  const landedInterfaces = new Set([
    ...(options.landedInterfaces ?? []),
    ...(options.landedProducers?.keys() ?? []),
  ]);
  for (const [iface, consumers] of consumersByIface) {
    const producers = producersByIface.get(iface);
    if (!producers || producers.length === 0) {
      if (landedInterfaces.has(iface)) continue;
      for (const cIdx of consumers) {
        const cId = sortedNodes[cIdx]!.nodeId;
        allErrors.push({
          code: "interface_no_producer",
          key: `interface_no_producer|${iface}|${cId}`,
          nodeIds: [cId],
          interface: iface,
          detail: `Node ${cId} consumes interface ${iface} which has no producer.`,
        });
      }
      continue;
    }
    for (const cIdx of consumers) {
      const cId = sortedNodes[cIdx]!.nodeId;
      for (const pIdx of producers) {
        if (!isAncestor(pIdx, cIdx)) {
          const pId = sortedNodes[pIdx]!.nodeId;
          allErrors.push({
            code: "interface_consumer_not_downstream",
            key: `interface_consumer_not_downstream|${iface}|${cId}|${pId}`,
            nodeIds: [cId, pId],
            interface: iface,
            detail: `Consumer ${cId} of interface ${iface} does not depend on producer ${pId}.`,
          });
        }
      }
    }
  }

  for (let i = 0; i < n; i++) {
    const node = sortedNodes[i]!;
    if (
      (node.kind === "review" || node.kind === "decision" || node.kind === "milestone") &&
      node.ownedFiles.length > 0
    ) {
      allErrors.push({
        code: "kind_owns_files",
        key: `kind_owns_files|${node.nodeId}`,
        nodeIds: [node.nodeId],
        detail: `Node ${node.nodeId} of kind ${node.kind} cannot own files.`,
      });
    }
    if (node.kind === "review" && adj[i]!.length === 0) {
      allWarnings.push({
        code: "review_without_target",
        key: `review_without_target|${node.nodeId}`,
        nodeIds: [node.nodeId],
        detail: `Review node ${node.nodeId} has no prerequisite target.`,
      });
    }
    if (node.kind === "decision" && revAdj[i]!.length === 0) {
      allWarnings.push({
        code: "decision_gates_nothing",
        key: `decision_gates_nothing|${node.nodeId}`,
        nodeIds: [node.nodeId],
        detail: `Decision node ${node.nodeId} does not gate any node.`,
      });
    }
    if (
      n > 1 &&
      node.kind !== "hotfix" &&
      node.kind !== "milestone" &&
      adj[i]!.length === 0 &&
      revAdj[i]!.length === 0
    ) {
      allWarnings.push({
        code: "isolated",
        key: `isolated|${node.nodeId}`,
        nodeIds: [node.nodeId],
        detail: `Node ${node.nodeId} has no dependencies or dependents.`,
      });
    }
  }

  allErrors.sort((a, b) => compareUtf8(a.key, b.key));
  allWarnings.sort((a, b) => compareUtf8(a.key, b.key));

  const errorKeys = new Set<string>();
  for (const err of allErrors) errorKeys.add(err.key);
  const warningKeys = new Set<string>();
  for (const warn of allWarnings) warningKeys.add(warn.key);

  const errors = allErrors.slice(0, maxErrors);
  const warnings = allWarnings.slice(0, maxWarnings);
  const truncated = allErrors.length > maxErrors || allWarnings.length > maxWarnings;

  return {
    valid: allErrors.length === 0,
    totalErrors: allErrors.length,
    totalWarnings: allWarnings.length,
    errors,
    warnings,
    truncated,
    budgetExceeded: budget.exceeded,
    errorKeys,
    warningKeys,
    cellsUsed: budget.used,
    pairOverlaps,
  };
};

export const computeGateDelta = (
  before: GateValidationResult,
  after: GateValidationResult,
): GateDelta => {
  const addedAll: string[] = [];
  for (const key of after.errorKeys) {
    if (!before.errorKeys.has(key)) addedAll.push(key);
  }
  const removedAll: string[] = [];
  for (const key of before.errorKeys) {
    if (!after.errorKeys.has(key)) removedAll.push(key);
  }
  addedAll.sort(compareUtf8);
  removedAll.sort(compareUtf8);

  const allowed = !after.budgetExceeded && addedAll.length === 0;
  return {
    allowed,
    budgetExceeded: after.budgetExceeded,
    addedKeys: addedAll.slice(0, GATE_DELTA_NEW_KEYS_LIMIT),
    totalAdded: addedAll.length,
    removedKeys: removedAll.slice(0, GATE_DELTA_NEW_KEYS_LIMIT),
    totalRemoved: removedAll.length,
  };
};

export const gateDeltaAllowsWrite = (
  before: GateValidationResult,
  after: GateValidationResult,
): boolean => computeGateDelta(before, after).allowed;

export interface PrereqNodeInput {
  readonly nodeId: string;
  readonly kind: PlanNodeKind;
  readonly status?: PlanNodeStatus;
  readonly dependsOn?: readonly string[];
}

const collectIncompletePrerequisites = (
  nodeId: string,
  nodeById: ReadonlyMap<string, { readonly kind: PlanNodeKind; readonly status: PlanNodeStatus }>,
  depsById: ReadonlyMap<string, ReadonlySet<string>>,
): string[] => {
  const incomplete = new Set<string>();
  const visited = new Set<string>([nodeId]);
  const stack: string[] = [...(depsById.get(nodeId) ?? [])];
  while (stack.length > 0) {
    const depId = stack.pop()!;
    if (visited.has(depId)) continue;
    visited.add(depId);
    const dep = nodeById.get(depId);
    if (dep === undefined || dep.status !== "done") {
      incomplete.add(depId);
      continue;
    }
    if (dep.kind === "decision") {
      for (const transitiveDepId of depsById.get(depId) ?? []) {
        if (!visited.has(transitiveDepId)) stack.push(transitiveDepId);
      }
    }
  }
  return [...incomplete].toSorted(compareUtf8);
};

export const incompletePrerequisitesForNode = (
  nodes: readonly PrereqNodeInput[],
  edges: readonly GateEdgeInput[],
  nodeId: string,
): readonly string[] => {
  const nodeById = new Map<
    string,
    { readonly kind: PlanNodeKind; readonly status: PlanNodeStatus }
  >();
  const depsById = new Map<string, Set<string>>();
  for (const node of nodes) {
    nodeById.set(node.nodeId, { kind: node.kind, status: node.status ?? "pending" });
    depsById.set(node.nodeId, new Set<string>(node.dependsOn ?? []));
  }
  for (const edge of edges) {
    const deps = depsById.get(edge.nodeId);
    if (deps) deps.add(edge.dependsOn);
  }
  return collectIncompletePrerequisites(nodeId, nodeById, depsById);
};

export const readySet = (
  nodes: readonly GateNodeInput[],
  edges: readonly GateEdgeInput[],
  gate: GateValidationResult,
): ReadySetResult => {
  if (!gate.valid) return { ready: [], withheld: [], dpCellsUsed: 0 };

  const nodeById = new Map<
    string,
    { readonly kind: PlanNodeKind; readonly status: PlanNodeStatus }
  >();
  const depsById = new Map<string, Set<string>>();
  for (const node of nodes) {
    nodeById.set(node.nodeId, { kind: node.kind, status: node.status ?? "pending" });
    const deps = new Set<string>(node.dependsOn ?? []);
    depsById.set(node.nodeId, deps);
  }
  for (const edge of edges) {
    const deps = depsById.get(edge.nodeId);
    if (deps) deps.add(edge.dependsOn);
  }

  const runningWithFiles = nodes.filter(
    (node) => (node.status ?? "pending") === "running" && node.ownedFiles.length > 0,
  );

  const readyNodes: GateNodeInput[] = [];
  const withheld: WithheldNode[] = [];

  for (const node of nodes) {
    if ((node.status ?? "pending") !== "pending") continue;
    if (node.kind === "decision") continue;
    if ((node.launchCount ?? 0) >= MAX_LAUNCH_COUNT) continue;
    if (collectIncompletePrerequisites(node.nodeId, nodeById, depsById).length > 0) continue;

    const held = findExclusiveHolder(nodes, node);
    if (held !== null) {
      withheld.push({
        nodeId: node.nodeId,
        runningNodeId: held.holder.nodeId,
        reason: held.hold.kind,
        key: held.hold.key,
      });
      continue;
    }

    if (node.ownedFiles.length > 0 && runningWithFiles.length > 0) {
      let conflictWith: string | null = null;
      for (const running of runningWithFiles) {
        const overlap = gate.pairOverlaps.get(orderedPairKey(node.nodeId, running.nodeId));
        if (overlap !== false) {
          conflictWith = running.nodeId;
          break;
        }
      }
      if (conflictWith !== null) {
        withheld.push({ nodeId: node.nodeId, runningNodeId: conflictWith, reason: "files" });
        continue;
      }
    }

    readyNodes.push(node);
  }

  readyNodes.sort((a, b) => {
    const sa = a.sortKey ?? 0;
    const sb = b.sortKey ?? 0;
    if (sa !== sb) return sa - sb;
    return compareUtf8(a.nodeId, b.nodeId);
  });

  return {
    ready: readyNodes.map((node) => node.nodeId),
    withheld,
    dpCellsUsed: 0,
  };
};
