import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as VcsProcess from "../../vcs/VcsProcess.ts";
import {
  isBinaryBuffer,
  parseCatFileBatch,
  parseDiffTreeRawZ,
  parseUnifiedBlobDiffAddedLines,
  resolveExplicitBaseRef,
  snapshotTree,
  splitTextLines,
  validateSymlinkTarget,
  verifyCheckoutDiff,
  verifySharedFreshness,
  verifySharedWorkspace,
  type VerifyCheckoutDiffInput,
  type VerifySharedWorkspaceInput,
} from "./planVerify.ts";
import { PLAN_LIMITS, PlanVerifyResult, type Policy } from "./planWire.ts";

const decodeVerifyResult = Schema.decodeUnknownSync(PlanVerifyResult);

const testLayer = Layer.merge(
  NodeServices.layer,
  VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
);

const gitEnv: NodeJS.ProcessEnv = {
  GIT_AUTHOR_NAME: "Test",
  GIT_AUTHOR_EMAIL: "test@example.com",
  GIT_COMMITTER_NAME: "Test",
  GIT_COMMITTER_EMAIL: "test@example.com",
  GIT_CONFIG_GLOBAL: "/dev/null",
  GIT_CONFIG_SYSTEM: "/dev/null",
};

const gitExec = (cwd: string, args: ReadonlyArray<string>) =>
  Effect.gen(function* () {
    const vcs = yield* VcsProcess.VcsProcess;
    const result = yield* vcs.run({
      operation: "test.planVerify.git",
      command: "git",
      cwd,
      args,
      env: gitEnv,
    });
    return result.stdout.trim();
  });

const makeTempRepo = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const rawDir = yield* fs.makeTempDirectoryScoped({ prefix: "plan-verify-test-" });
  const dir = yield* fs.realPath(rawDir);
  yield* gitExec(dir, ["init", "-b", "main"]);
  yield* fs.writeFileString(path.join(dir, "README.md"), "# Seed\n");
  yield* gitExec(dir, ["add", "README.md"]);
  yield* gitExec(dir, ["commit", "-m", "seed"]);
  const baseSha = yield* gitExec(dir, ["rev-parse", "HEAD"]);
  return { dir, baseSha };
});

const emptyPolicy: Policy = { rules: [], builtins: [] };

const makeVerifyInput = (
  dir: string,
  baseSha: string,
  overrides: Partial<VerifyCheckoutDiffInput> = {},
): VerifyCheckoutDiffInput => ({
  nodeId: "lane-1",
  launchAttemptId: "la_attempt1",
  worktreePath: dir,
  baseCommitSha: baseSha,
  baseSource: "manual",
  ownedFiles: ["src/**"],
  allowEmpty: false,
  policy: emptyPolicy,
  ...overrides,
});

describe("planVerify pure parsers", () => {
  it("parses single-line -U0 hunk headers with omitted counts and rejects mismatched counts", () => {
    const diff = Buffer.from(
      `${[
        "diff --git a/aaa b/bbb",
        "index aaa..bbb 100644",
        "--- a/aaa",
        "+++ b/bbb",
        "@@ -296 +296 @@",
        "-old296",
        "+new296",
        "@@ -296,0 +297 @@",
        "+inserted297",
        "@@ -300 +300,2 @@",
        "-old300",
        "+new300a",
        "+new300b",
        "@@ -310,2 +310,0 @@",
        "-del1",
        "-del2",
      ].join("\n")}\n`,
    );
    const parsed = parseUnifiedBlobDiffAddedLines(diff, 400);
    expect(parsed).toEqual({ ok: true, addedLines: [296, 297, 300, 301] });

    const mismatch = Buffer.from("@@ -1 +1,2 @@\n+only-one\n");
    expect(parseUnifiedBlobDiffAddedLines(mismatch, 10).ok).toBe(false);

    const contextLine = Buffer.from("@@ -1 +1 @@\n unexpected-context\n+added\n");
    expect(parseUnifiedBlobDiffAddedLines(contextLine, 10).ok).toBe(false);
  });

  it("splits text lines consistently with git line numbering", () => {
    expect(splitTextLines("")).toEqual([]);
    expect(splitTextLines("\n")).toEqual([""]);
    expect(splitTextLines("a\nb\n")).toEqual(["a", "b"]);
    expect(splitTextLines("a\r\nb\r\n")).toEqual(["a", "b"]);
    expect(splitTextLines("a\n\n")).toEqual(["a", ""]);
  });

  it("detects binary NUL bytes in first 8000 bytes and validates symlink targets", () => {
    const withEarlyNul = Buffer.alloc(9000, 0x61);
    withEarlyNul[7999] = 0;
    expect(isBinaryBuffer(withEarlyNul)).toBe(true);

    const withLateNul = Buffer.alloc(9000, 0x61);
    withLateNul[8000] = 0;
    expect(isBinaryBuffer(withLateNul)).toBe(false);

    expect(validateSymlinkTarget("CLAUDE.md", Buffer.from("AGENTS.md")).ok).toBe(true);
    expect(validateSymlinkTarget("a/b/link", Buffer.from("../c/file")).ok).toBe(true);
    expect(validateSymlinkTarget("a/link", Buffer.from("/etc/passwd")).ok).toBe(false);
    expect(validateSymlinkTarget("a/link", Buffer.from("../../outside")).ok).toBe(false);
    expect(validateSymlinkTarget("a/link", Buffer.alloc(4097, 0x61)).ok).toBe(false);
  });

  it("parses raw cat-file --batch framing safely even with binary/fake headers inside content", () => {
    const oid = "a".repeat(40);
    const body = Buffer.from(`${oid} blob 999\n\x00\xff\xfe\n`);
    const frame = Buffer.concat([
      Buffer.from(`${oid} blob ${body.length}\n`),
      body,
      Buffer.from("\n"),
    ]);
    const parsed = parseCatFileBatch(frame, [oid]);
    expect(parsed.ok).toBe(true);
    if (parsed.ok) {
      expect(parsed.blobs.get(oid)?.equals(body)).toBe(true);
    }
  });

  it("parses raw diff-tree records including paths with quotes, tabs, and newlines", () => {
    const sha1 = "1".repeat(40);
    const sha2 = "2".repeat(40);
    const raw = Buffer.concat([
      Buffer.from(`:000000 100644 ${sha1} ${sha2} A\0`),
      Buffer.from('src/a\t"b"\nc.ts'),
      Buffer.from([0]),
    ]);
    const parsed = parseDiffTreeRawZ(raw);
    expect(parsed.ok).toBe(true);
    if (parsed.ok) {
      expect(parsed.records.length).toBe(1);
      expect(parsed.records[0]!.pathBytes.toString("utf8")).toBe('src/a\t"b"\nc.ts');
    }
  });
});

describe("planVerify git integration", () => {
  it.live("passes on clean diff inside ownedFiles and decodes against PlanVerifyResult", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { dir, baseSha } = yield* makeTempRepo;
        yield* fs.makeDirectory(path.join(dir, "src"), { recursive: true });
        yield* fs.writeFileString(path.join(dir, "src/app.ts"), "export const x = 1;\n");
        yield* gitExec(dir, ["add", "src/app.ts"]);
        yield* gitExec(dir, ["commit", "-m", "add app"]);
        const headSha = yield* gitExec(dir, ["rev-parse", "HEAD"]);

        const result = yield* verifyCheckoutDiff(makeVerifyInput(dir, baseSha));
        const decoded = decodeVerifyResult(result);
        expect(decoded.ok).toBe(true);
        expect(decoded.head).toBe(headSha);
        expect(decoded.diffHash).toMatch(/^[0-9a-f]{64}$/);
        expect(decoded.changed).toEqual(["src/app.ts"]);
        expect(decoded.strays).toEqual([]);
        expect(decoded.dirty).toEqual([]);
        expect(decoded.policyErrors).toEqual([]);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("fails on stray files including case-variant paths", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { dir, baseSha } = yield* makeTempRepo;
        yield* fs.makeDirectory(path.join(dir, "src"), { recursive: true });
        yield* fs.writeFileString(path.join(dir, "src/ok.ts"), "export const a = 1;\n");
        yield* fs.writeFileString(path.join(dir, "README.md"), "# Changed\n");
        yield* gitExec(dir, ["add", "."]);
        yield* gitExec(dir, ["commit", "-m", "touch readme"]);

        const result = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, baseSha, { ownedFiles: ["src/**", "readme.md"] }),
        );
        expect(result.ok).toBe(false);
        expect(result.strays).toEqual(["README.md"]);
        expect(result.straysCount).toBe(1);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("fails on dirty tracked file and on untracked file", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { dir, baseSha } = yield* makeTempRepo;
        yield* fs.makeDirectory(path.join(dir, "src"), { recursive: true });
        yield* fs.writeFileString(path.join(dir, "src/a.ts"), "export const a = 1;\n");
        yield* gitExec(dir, ["add", "src/a.ts"]);
        yield* gitExec(dir, ["commit", "-m", "add a"]);
        yield* fs.writeFileString(path.join(dir, "src/a.ts"), "export const a = 2;\n");

        const dirtyTracked = yield* verifyCheckoutDiff(makeVerifyInput(dir, baseSha));
        expect(dirtyTracked.ok).toBe(false);
        expect(dirtyTracked.dirty).toContain("src/a.ts");
        expect(dirtyTracked.policyErrors.some((e) => e.code === "dirty")).toBe(true);

        yield* gitExec(dir, ["checkout", "--", "src/a.ts"]);
        yield* fs.writeFileString(path.join(dir, "untracked.tmp"), "temp\n");
        const dirtyUntracked = yield* verifyCheckoutDiff(makeVerifyInput(dir, baseSha));
        expect(dirtyUntracked.ok).toBe(false);
        expect(dirtyUntracked.dirty).toContain("untracked.tmp");
        expect(dirtyUntracked.policyErrors.some((e) => e.code === "dirty")).toBe(true);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("fails on empty diff unless allowEmpty is true", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { dir, baseSha } = yield* makeTempRepo;
        const denied = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, baseSha, { allowEmpty: false }),
        );
        expect(denied.ok).toBe(false);
        expect(denied.policyErrors.some((e) => e.code === "empty_diff")).toBe(true);

        const allowed = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, baseSha, { allowEmpty: true }),
        );
        expect(allowed.ok).toBe(true);
        expect(allowed.changedCount).toBe(0);
        expect(allowed.diffHash).toMatch(/^[0-9a-f]{64}$/);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live(
    "produces identical diffHash and added_lines violations under hostile git config and .gitattributes",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const { dir } = yield* makeTempRepo;
          yield* fs.makeDirectory(path.join(dir, "src"), { recursive: true });
          const seedLines = Array.from({ length: 300 }, (_, i) => `const line${i + 1} = ${i + 1};`);
          seedLines[9] = "const oldForbidden = FORBIDDEN_TOKEN;";
          yield* fs.writeFileString(path.join(dir, "src/big.ts"), `${seedLines.join("\n")}\n`);
          yield* fs.writeFileString(path.join(dir, "src/b.ts"), "export const b = 1;\n");
          yield* gitExec(dir, ["add", "."]);
          yield* gitExec(dir, ["commit", "-m", "seed files"]);
          const cleanBase = yield* gitExec(dir, ["rev-parse", "HEAD"]);

          seedLines[295] = "const newForbidden = FORBIDDEN_TOKEN;";
          yield* fs.writeFileString(path.join(dir, "src/big.ts"), `${seedLines.join("\n")}\n`);
          yield* fs.writeFileString(path.join(dir, "src/b.ts"), "export const b = 2;\n");
          yield* fs.writeFileString(
            path.join(dir, ".gitattributes"),
            "*.ts diff=custom -diff binary\n",
          );
          yield* gitExec(dir, ["add", "."]);
          yield* gitExec(dir, ["commit", "-m", "modify line 296 and add attributes"]);

          const policy: Policy = {
            rules: [
              {
                id: "no-forbidden",
                description: "Disallow FORBIDDEN_TOKEN on added lines",
                pattern: "FORBIDDEN_TOKEN",
                scope: "added_lines",
              },
            ],
            builtins: [],
          };

          const cleanResult = yield* verifyCheckoutDiff(
            makeVerifyInput(dir, cleanBase, {
              ownedFiles: ["src/**", ".gitattributes"],
              policy,
            }),
          );
          expect(cleanResult.ok).toBe(false);
          expect(cleanResult.violations).toHaveLength(1);
          expect(cleanResult.violations[0]).toMatchObject({
            ruleId: "no-forbidden",
            path: "src/big.ts",
            line: 296,
          });

          const orderFilePath = path.join(dir, ".git", "reverse-order");
          yield* fs.writeFileString(orderFilePath, "src/b.ts\nsrc/big.ts\n.gitattributes\n");
          yield* gitExec(dir, ["config", "diff.noprefix", "true"]);
          yield* gitExec(dir, ["config", "diff.mnemonicPrefix", "true"]);
          yield* gitExec(dir, ["config", "diff.orderFile", orderFilePath]);
          yield* gitExec(dir, ["config", "diff.interHunkContext", "5"]);
          yield* gitExec(dir, ["config", "core.quotepath", "true"]);
          yield* gitExec(dir, ["config", "diff.algorithm", "histogram"]);

          const hostileResult = yield* verifyCheckoutDiff(
            makeVerifyInput(dir, cleanBase, {
              ownedFiles: ["src/**", ".gitattributes"],
              policy,
            }),
          );
          expect(hostileResult.policyErrors).toEqual([]);
          expect(hostileResult.diffHash).toBe(cleanResult.diffHash);
          expect(hostileResult.violations).toEqual(cleanResult.violations);
        }),
      ).pipe(Effect.provide(testLayer)),
  );

  it.live("handles commit 4cb676cc16 symlink-to-file (120000 -> 100644, T record) regression", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { dir } = yield* makeTempRepo;
        yield* fs.writeFileString(path.join(dir, "AGENTS.md"), "# Agents\n");
        yield* fs.symlink("AGENTS.md", path.join(dir, "CLAUDE.md"));
        yield* fs.symlink("/etc/passwd", path.join(dir, "ESCAPE.md"));
        yield* gitExec(dir, ["add", "AGENTS.md", "CLAUDE.md", "ESCAPE.md"]);
        yield* gitExec(dir, ["commit", "-m", "pre-4cb676cc16 symlinks"]);
        const preSha = yield* gitExec(dir, ["rev-parse", "HEAD"]);

        yield* fs.remove(path.join(dir, "CLAUDE.md"));
        yield* fs.writeFileString(path.join(dir, "CLAUDE.md"), "@AGENTS.md\n");
        yield* fs.remove(path.join(dir, "ESCAPE.md"));
        yield* fs.writeFileString(path.join(dir, "ESCAPE.md"), "SAFE_CONTENT\nBAD_IMPORT\n");
        yield* gitExec(dir, ["add", "CLAUDE.md", "ESCAPE.md"]);
        yield* gitExec(dir, ["commit", "-m", "4cb676cc16 symlink to regular file typechange"]);

        const result = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, preSha, {
            ownedFiles: ["CLAUDE.md", "ESCAPE.md"],
            policy: {
              rules: [
                {
                  id: "no-bad-import",
                  description: "Catch added lines in typechanged file",
                  pattern: "BAD_IMPORT",
                  scope: "added_lines",
                },
              ],
              builtins: [],
            },
          }),
        );
        expect(result.policyErrors).toEqual([]);
        expect(result.strays).toEqual([]);
        expect(result.violations).toHaveLength(1);
        expect(result.violations[0]).toMatchObject({
          ruleId: "no-bad-import",
          path: "ESCAPE.md",
          line: 2,
        });

        const cleanTypechange = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, preSha, {
            ownedFiles: ["CLAUDE.md", "ESCAPE.md"],
            policy: {
              rules: [
                {
                  id: "check-claude",
                  description: "Verify CLAUDE.md scanned without error",
                  pattern: "NEVER_MATCHES",
                  scope: "added_lines",
                },
              ],
              builtins: [],
            },
          }),
        );
        expect(cleanTypechange.ok).toBe(true);
        expect(cleanTypechange.stats.scannedFiles).toBe(2);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("handles symlinks, symlink escapes, gitlinks, mode-only changes, and renames", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { dir, baseSha } = yield* makeTempRepo;
        yield* fs.makeDirectory(path.join(dir, "src"), { recursive: true });
        yield* fs.writeFileString(path.join(dir, "src/target.ts"), "export const t = 1;\n");
        yield* fs.symlink("target.ts", path.join(dir, "src/good-link"));
        yield* gitExec(dir, ["add", "src/target.ts", "src/good-link"]);
        yield* gitExec(dir, ["commit", "-m", "add valid symlink"]);

        const goodLinkRes = yield* verifyCheckoutDiff(makeVerifyInput(dir, baseSha));
        expect(goodLinkRes.ok).toBe(true);

        const shaAfterGood = yield* gitExec(dir, ["rev-parse", "HEAD"]);
        yield* fs.symlink("../../etc/passwd", path.join(dir, "src/bad-link"));
        yield* gitExec(dir, ["add", "src/bad-link"]);
        yield* gitExec(dir, ["commit", "-m", "add escaping symlink"]);

        const escapeRes = yield* verifyCheckoutDiff(makeVerifyInput(dir, shaAfterGood));
        expect(escapeRes.ok).toBe(false);
        expect(escapeRes.policyErrors.some((e) => e.code === "symlink_escape")).toBe(true);

        yield* gitExec(dir, ["reset", "--hard", shaAfterGood]);
        yield* gitExec(dir, ["update-index", "--chmod=+x", "src/target.ts"]);
        yield* gitExec(dir, ["commit", "-m", "chmod only"]);
        yield* gitExec(dir, ["reset", "--hard", "HEAD"]);

        const modeOnlyRes = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, shaAfterGood, {
            policy: {
              rules: [
                {
                  id: "added-export",
                  description: "No added export",
                  pattern: "export",
                  scope: "added_lines",
                },
              ],
              builtins: [],
            },
          }),
        );
        expect(modeOnlyRes.ok).toBe(true);
        expect(modeOnlyRes.violations).toEqual([]);

        const shaBeforeRename = yield* gitExec(dir, ["rev-parse", "HEAD"]);
        yield* gitExec(dir, ["mv", "src/target.ts", "src/renamed.ts"]);
        yield* gitExec(dir, ["commit", "-m", "rename file"]);

        const renameStray = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, shaBeforeRename, { ownedFiles: ["src/renamed.ts"] }),
        );
        expect(renameStray.ok).toBe(false);
        expect(renameStray.strays).toEqual(["src/target.ts"]);

        const shaBeforeGitlink = yield* gitExec(dir, ["rev-parse", "HEAD"]);
        const fakeCommit = "c".repeat(40);
        yield* gitExec(dir, [
          "update-index",
          "--add",
          "--cacheinfo",
          `160000,${fakeCommit},src/submod`,
        ]);
        yield* gitExec(dir, ["commit", "-m", "add gitlink"]);
        yield* gitExec(dir, ["reset", "--hard", "HEAD"]);

        const gitlinkOk = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, shaBeforeGitlink, {
            ownedFiles: ["src/**"],
            policy: {
              rules: [{ id: "any", description: "Match", pattern: "x", scope: "all_lines" }],
              builtins: [],
            },
          }),
        );
        expect(gitlinkOk.ok).toBe(true);
        expect(gitlinkOk.changed).toEqual(["src/submod"]);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("handles quotes in paths cleanly and rejects tab/newline paths as unsafe_path", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { dir, baseSha } = yield* makeTempRepo;
        yield* fs.makeDirectory(path.join(dir, "src"), { recursive: true });
        yield* fs.writeFileString(path.join(dir, 'src/has"quote.ts'), "export const q = 1;\n");
        yield* gitExec(dir, ["add", "."]);
        yield* gitExec(dir, ["commit", "-m", "quote path"]);

        const quoteRes = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, baseSha, {
            policy: {
              rules: [{ id: "q", description: "Check", pattern: "NEVER", scope: "added_lines" }],
              builtins: [],
            },
          }),
        );
        expect(quoteRes.ok).toBe(true);
        expect(quoteRes.changed).toEqual(['src/has"quote.ts']);

        const afterQuote = yield* gitExec(dir, ["rev-parse", "HEAD"]);
        yield* fs.writeFileString(
          path.join(dir, "src/bad\tname\nfile.ts"),
          "export const z = 1;\n",
        );
        yield* gitExec(dir, ["add", "."]);
        yield* gitExec(dir, ["commit", "-m", "tab newline path"]);

        const unsafeRes = yield* verifyCheckoutDiff(makeVerifyInput(dir, afterQuote));
        expect(unsafeRes.ok).toBe(false);
        expect(unsafeRes.policyErrors.some((e) => e.code === "unsafe_path")).toBe(true);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live(
    "preserves leading U+FEFF in Git path decoding for ownership, policy globs, and status",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const { dir, baseSha } = yield* makeTempRepo;
          const bomName = "\uFEFFfoo.txt";
          const plainName = "foo.txt";

          yield* fs.writeFileString(path.join(dir, bomName), "FORBIDDEN_TOKEN\n");
          yield* gitExec(dir, ["add", "--", bomName]);
          yield* gitExec(dir, ["commit", "-m", "add leading U+FEFF file"]);

          const ownedPlain = yield* verifyCheckoutDiff(
            makeVerifyInput(dir, baseSha, {
              ownedFiles: [plainName],
              policy: {
                rules: [
                  {
                    id: "plain-only",
                    description: "Only match plain foo.txt",
                    pattern: "FORBIDDEN_TOKEN",
                    pathGlob: plainName,
                    scope: "added_lines",
                  },
                ],
                builtins: [],
              },
            }),
          );
          expect(ownedPlain.ok).toBe(false);
          expect(ownedPlain.policyErrors).toEqual([]);
          expect(ownedPlain.changed).toEqual([bomName]);
          expect(ownedPlain.strays).toEqual([bomName]);
          expect(ownedPlain.straysCount).toBe(1);
          expect(ownedPlain.violations).toEqual([]);
          expect(ownedPlain.stats.unscanned).toEqual([bomName]);

          const ownedBomClean = yield* verifyCheckoutDiff(
            makeVerifyInput(dir, baseSha, {
              ownedFiles: [bomName],
            }),
          );
          expect(ownedBomClean.ok).toBe(true);
          expect(ownedBomClean.changed).toEqual([bomName]);
          expect(ownedBomClean.strays).toEqual([]);

          const ownedBomWithGlob = yield* verifyCheckoutDiff(
            makeVerifyInput(dir, baseSha, {
              ownedFiles: [bomName],
              policy: {
                rules: [
                  {
                    id: "bom-only",
                    description: "Only match leading U+FEFF path",
                    pattern: "FORBIDDEN_TOKEN",
                    pathGlob: bomName,
                    scope: "added_lines",
                  },
                ],
                builtins: [],
              },
            }),
          );
          expect(ownedBomWithGlob.ok).toBe(false);
          expect(ownedBomWithGlob.strays).toEqual([]);
          expect(ownedBomWithGlob.violations).toHaveLength(1);
          expect(ownedBomWithGlob.violations[0]).toMatchObject({
            ruleId: "bom-only",
            path: bomName,
            line: 1,
          });

          const afterBom = yield* gitExec(dir, ["rev-parse", "HEAD"]);
          yield* fs.writeFileString(path.join(dir, plainName), "FORBIDDEN_TOKEN\n");
          yield* gitExec(dir, ["add", "--", plainName]);
          yield* gitExec(dir, ["commit", "-m", "add plain foo.txt"]);

          const plainAgainstBomOwner = yield* verifyCheckoutDiff(
            makeVerifyInput(dir, afterBom, {
              ownedFiles: [bomName],
              policy: {
                rules: [
                  {
                    id: "bom-only",
                    description: "Only match leading U+FEFF path",
                    pattern: "FORBIDDEN_TOKEN",
                    pathGlob: bomName,
                    scope: "added_lines",
                  },
                ],
                builtins: [],
              },
            }),
          );
          expect(plainAgainstBomOwner.ok).toBe(false);
          expect(plainAgainstBomOwner.changed).toEqual([plainName]);
          expect(plainAgainstBomOwner.strays).toEqual([plainName]);
          expect(plainAgainstBomOwner.straysCount).toBe(1);
          expect(plainAgainstBomOwner.violations).toEqual([]);
          expect(plainAgainstBomOwner.stats.unscanned).toEqual([plainName]);

          const bomDirty = "\uFEFFuntracked.txt";
          yield* fs.writeFileString(path.join(dir, bomDirty), "temp\n");
          const dirtyRes = yield* verifyCheckoutDiff(
            makeVerifyInput(dir, afterBom, { ownedFiles: [plainName] }),
          );
          expect(dirtyRes.ok).toBe(false);
          expect(dirtyRes.dirty).toContain(bomDirty);
          expect(dirtyRes.dirty).not.toContain("untracked.txt");
        }),
      ).pipe(Effect.provide(testLayer)),
  );

  it.live(
    "excludes binary blobs and out-of-scope large files, and scans full lines beyond column 2000",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const { dir, baseSha } = yield* makeTempRepo;
          yield* fs.makeDirectory(path.join(dir, "src"), { recursive: true });
          yield* fs.makeDirectory(path.join(dir, "assets"), { recursive: true });
          const binaryBuf = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x00, 0x01, 0x02, 0x03]);
          yield* fs.writeFile(path.join(dir, "src/icon.bin"), binaryBuf);
          yield* fs.writeFile(
            path.join(dir, "assets/large.dat"),
            new Uint8Array(2 * 1024 * 1024).fill(0x41),
          );
          const longLine = `${"a".repeat(3000)}SECRET_TOKEN${"b".repeat(1988)}\n`;
          yield* fs.writeFileString(path.join(dir, "src/long.ts"), longLine);
          yield* gitExec(dir, ["add", "."]);
          yield* gitExec(dir, ["commit", "-m", "add binary, large unscanned, and long line"]);

          const result = yield* verifyCheckoutDiff(
            makeVerifyInput(dir, baseSha, {
              ownedFiles: ["src/**", "assets/**"],
              policy: {
                rules: [
                  {
                    id: "no-secret",
                    description: "Disallow SECRET_TOKEN",
                    pattern: "SECRET_TOKEN",
                    pathGlob: "src/**",
                    scope: "added_lines",
                  },
                ],
                builtins: [],
              },
            }),
          );
          expect(result.ok).toBe(false);
          expect(result.policyErrors).toEqual([]);
          expect(result.stats.binary).toEqual(["src/icon.bin"]);
          expect(result.stats.binaryCount).toBe(1);
          expect(result.stats.unscanned).toEqual(["assets/large.dat"]);
          expect(result.stats.unscannedCount).toBe(1);
          expect(result.violations).toHaveLength(1);
          expect(result.violations[0]).toMatchObject({
            ruleId: "no-secret",
            path: "src/long.ts",
            line: 1,
          });
          expect(result.violations[0]!.text).toContain("SECRET_TOKEN");
        }),
      ).pipe(Effect.provide(testLayer)),
  );

  it.live(
    "enforces 512 KiB per-file refactor ratchet while allowing >4 MiB lanes via chunked scanning",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const policy: Policy = {
            rules: [{ id: "check", description: "Check", pattern: "NOPE", scope: "added_lines" }],
            builtins: ["no_multiline_comments"],
          };

          const repo1 = yield* makeTempRepo;
          yield* fs.makeDirectory(path.join(repo1.dir, "src"), { recursive: true });
          yield* fs.writeFile(
            path.join(repo1.dir, "src/huge.ts"),
            new Uint8Array(513 * 1024).fill(0x61),
          );
          yield* gitExec(repo1.dir, ["add", "."]);
          yield* gitExec(repo1.dir, ["commit", "-m", "add 513 KiB file"]);

          const hugeNew = yield* verifyCheckoutDiff(
            makeVerifyInput(repo1.dir, repo1.baseSha, { policy }),
          );
          expect(hugeNew.ok).toBe(false);
          expect(hugeNew.policyErrors).toEqual([
            expect.objectContaining({
              code: "scan_incomplete",
              path: "src/huge.ts",
              size: 513 * 1024,
              detail: expect.stringContaining(
                "Split/refactor this oversized file into smaller modules",
              ),
            }),
          ]);

          const shaWithHuge = yield* gitExec(repo1.dir, ["rev-parse", "HEAD"]);
          yield* fs.writeFile(
            path.join(repo1.dir, "src/huge.ts"),
            new Uint8Array(513 * 1024).fill(0x62),
          );
          yield* gitExec(repo1.dir, ["add", "."]);
          yield* gitExec(repo1.dir, ["commit", "-m", "modify 513 KiB file while staying >512 KiB"]);

          const hugeModified = yield* verifyCheckoutDiff(
            makeVerifyInput(repo1.dir, shaWithHuge, { policy }),
          );
          expect(hugeModified.ok).toBe(false);
          expect(hugeModified.policyErrors).toEqual([
            expect.objectContaining({
              code: "scan_incomplete",
              path: "src/huge.ts",
              size: 513 * 1024,
              detail: expect.stringContaining(
                "Split/refactor this oversized file into smaller modules",
              ),
            }),
          ]);

          yield* fs.writeFileString(path.join(repo1.dir, "src/huge.ts"), "small = 1\n");
          yield* gitExec(repo1.dir, ["add", "."]);
          yield* gitExec(repo1.dir, ["commit", "-m", "shrink 513 KiB old blob to 10 B"]);

          const hugeOldClean = yield* verifyCheckoutDiff(
            makeVerifyInput(repo1.dir, shaWithHuge, { policy }),
          );
          expect(hugeOldClean.ok).toBe(true);
          expect(hugeOldClean.policyErrors).toEqual([]);
          expect(hugeOldClean.violations).toEqual([]);

          yield* fs.writeFileString(
            path.join(repo1.dir, "src/huge.ts"),
            "/* multi\nline */\nconst x = 'NOPE'\n",
          );
          yield* gitExec(repo1.dir, ["add", "."]);
          yield* gitExec(repo1.dir, ["commit", "-m", "shrink 513 KiB old blob with violations"]);

          const hugeOldViolating = yield* verifyCheckoutDiff(
            makeVerifyInput(repo1.dir, shaWithHuge, { policy }),
          );
          expect(hugeOldViolating.ok).toBe(false);
          expect(hugeOldViolating.policyErrors).toEqual([]);
          expect(hugeOldViolating.violations).toEqual(
            expect.arrayContaining([
              expect.objectContaining({ ruleId: "check", path: "src/huge.ts", line: 3 }),
              expect.objectContaining({
                ruleId: "no_multiline_comments",
                path: "src/huge.ts",
                line: 1,
              }),
            ]),
          );

          const repo2 = yield* makeTempRepo;
          yield* fs.makeDirectory(path.join(repo2.dir, "src"), { recursive: true });
          const cleanBody = `${"a".repeat(450 * 1024 - 1)}\n`;
          for (let i = 0; i < 10; i++) {
            const label = String(i).padStart(2, "0");
            yield* fs.writeFileString(path.join(repo2.dir, `src/f${label}.ts`), cleanBody);
          }
          yield* gitExec(repo2.dir, ["add", "."]);
          yield* gitExec(repo2.dir, ["commit", "-m", "add 10 x 450 KiB clean files"]);

          let cleanWorkers = 0;
          let duringHookCalls = 0;
          const cleanOverTotal = yield* verifyCheckoutDiff(
            makeVerifyInput(repo2.dir, repo2.baseSha, {
              policy,
              hooks: {
                duringPolicyScan: () =>
                  Effect.sync(() => {
                    duringHookCalls += 1;
                  }),
              },
              policyWorkerOptions: {
                onWorkerStart: () => {
                  cleanWorkers += 1;
                },
              },
            }),
          );
          expect(cleanOverTotal.ok).toBe(true);
          expect(cleanOverTotal.policyErrors).toEqual([]);
          expect(cleanOverTotal.violations).toEqual([]);
          expect(cleanOverTotal.stats.scannedFiles).toBe(10);
          expect(cleanOverTotal.stats.totalBytes).toBeGreaterThan(4_194_304);
          expect(cleanWorkers).toBeGreaterThanOrEqual(2);
          expect(duringHookCalls).toBe(1);

          const padding = `${"b".repeat(450 * 1024 - 64)}\n`;
          yield* fs.writeFileString(
            path.join(repo2.dir, "src/f00.ts"),
            `const early1 = "NOPE";\nconst early2 = "NOPE";\n${padding}`,
          );
          yield* fs.writeFileString(
            path.join(repo2.dir, "src/f09.ts"),
            `const late1 = "NOPE";\nconst late2 = "NOPE";\n${padding}`,
          );
          yield* gitExec(repo2.dir, ["add", "."]);
          yield* gitExec(repo2.dir, ["commit", "-m", "add violations in first and last chunks"]);

          const multiChunkViolations = yield* verifyCheckoutDiff(
            makeVerifyInput(repo2.dir, repo2.baseSha, { policy }),
          );
          expect(multiChunkViolations.ok).toBe(false);
          expect(multiChunkViolations.policyErrors).toEqual([]);
          expect(multiChunkViolations.stats.scannedFiles).toBe(10);
          expect(multiChunkViolations.stats.totalBytes).toBeGreaterThan(4_194_304);
          expect(multiChunkViolations.violationsCount).toBe(4);
          expect(multiChunkViolations.stats.violationsTruncated).toBeUndefined();
          expect(multiChunkViolations.violations.map((v) => `${v.path}:${v.line}`)).toEqual([
            "src/f00.ts:1",
            "src/f00.ts:2",
            "src/f09.ts:1",
            "src/f09.ts:2",
          ]);

          const truncAt2 = yield* verifyCheckoutDiff(
            makeVerifyInput(repo2.dir, repo2.baseSha, {
              policy,
              policyWorkerOptions: { maxViolations: 2 },
            }),
          );
          expect(truncAt2.ok).toBe(false);
          expect(truncAt2.policyErrors).toEqual([]);
          expect(truncAt2.violationsCount).toBe(2);
          expect(truncAt2.stats.violationsTruncated).toBe(true);
          expect(truncAt2.violations.map((v) => `${v.path}:${v.line}`)).toEqual([
            "src/f00.ts:1",
            "src/f00.ts:2",
          ]);

          const truncAt3 = yield* verifyCheckoutDiff(
            makeVerifyInput(repo2.dir, repo2.baseSha, {
              policy,
              policyWorkerOptions: { maxViolations: 3 },
            }),
          );
          expect(truncAt3.ok).toBe(false);
          expect(truncAt3.policyErrors).toEqual([]);
          expect(truncAt3.violationsCount).toBe(3);
          expect(truncAt3.stats.violationsTruncated).toBe(true);
          expect(truncAt3.violations.map((v) => `${v.path}:${v.line}`)).toEqual([
            "src/f00.ts:1",
            "src/f00.ts:2",
            "src/f09.ts:1",
          ]);

          const exactAt4 = yield* verifyCheckoutDiff(
            makeVerifyInput(repo2.dir, repo2.baseSha, {
              policy,
              policyWorkerOptions: { maxViolations: 4 },
            }),
          );
          expect(exactAt4.ok).toBe(false);
          expect(exactAt4.policyErrors).toEqual([]);
          expect(exactAt4.violationsCount).toBe(4);
          expect(exactAt4.stats.violationsTruncated).toBeUndefined();

          const inputTooLarge = yield* verifyCheckoutDiff(
            makeVerifyInput(repo2.dir, repo2.baseSha, {
              policy,
              policyWorkerOptions: { maxInputBytes: 1024 },
            }),
          );
          expect(inputTooLarge.ok).toBe(false);
          expect(inputTooLarge.policyErrors).toEqual([
            expect.objectContaining({
              code: "scan_incomplete",
              detail: expect.stringContaining("exceeds byte limit"),
            }),
          ]);
        }),
      ).pipe(Effect.provide(testLayer)),
  );

  it.live("verifies a 750-file clean sweep", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { dir, baseSha } = yield* makeTempRepo;
        yield* fs.makeDirectory(path.join(dir, "src"), { recursive: true });
        for (let i = 0; i < 450; i++) {
          yield* fs.writeFileString(
            path.join(dir, `src/f-${i}.ts`),
            `export const f${i} = ${i};\n`,
          );
        }
        for (let i = 0; i < 300; i++) {
          yield* fs.symlink(`target-${i}.txt`, path.join(dir, `src/link-${i}`));
        }
        yield* gitExec(dir, ["add", "."]);
        yield* gitExec(dir, ["commit", "-m", "add 750 files"]);

        const symlinkReads: Array<string> = [];
        const realVcs = yield* VcsProcess.VcsProcess;
        const spyVcs = VcsProcess.VcsProcess.of({
          run: (input) => {
            if (input.operation === "PlanVerify.symlinkBatchRead")
              symlinkReads.push(input.operation);
            return realVcs.run(input);
          },
        });

        const result = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, baseSha, {
            policy: { rules: [], builtins: ["no_multiline_comments"] },
          }),
        ).pipe(Effect.provideService(VcsProcess.VcsProcess, spyVcs));
        expect(result.policyErrors).toEqual([]);
        expect(result.ok).toBe(true);
        expect(result.changedCount).toBe(750);
        expect(symlinkReads).toHaveLength(2);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("verifies 8000 clean 524-byte files without exceeding batch output limits", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { dir, baseSha } = yield* makeTempRepo;
        const fileCount = 8_000;
        const chunks: Array<string> = [];
        const message = "add 8000 files";
        chunks.push(
          `commit refs/heads/main\ncommitter Test <test@example.com> 1700000000 +0000\ndata ${message.length}\n${message}\nfrom ${baseSha}\n`,
        );
        for (let i = 0; i < fileCount; i++) {
          const head = `export const f${i} = ${i};\n`;
          const body = `${head}// ${"x".repeat(524 - head.length - 4)}\n`;
          chunks.push(`M 100644 inline src/f-${i}.ts\ndata 524\n${body}\n`);
        }
        const setupVcs = yield* VcsProcess.VcsProcess;
        yield* setupVcs.run({
          operation: "test.planVerify.fastImport",
          command: "git",
          cwd: dir,
          args: ["fast-import", "--quiet"],
          env: gitEnv,
          stdin: chunks.join(""),
        });
        yield* gitExec(dir, ["reset", "--hard", "main"]);

        const operations: Array<string> = [];
        const realVcs = yield* VcsProcess.VcsProcess;
        const spyVcs = VcsProcess.VcsProcess.of({
          run: (input) => {
            operations.push(input.operation);
            return realVcs.run(input);
          },
        });

        const result = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, baseSha, {
            policy: { rules: [], builtins: ["no_multiline_comments"] },
          }),
        ).pipe(Effect.provideService(VcsProcess.VcsProcess, spyVcs));

        expect(result.policyErrors).toEqual([]);
        expect(result.policyErrorsCount).toBe(0);
        expect(result.ok).toBe(true);
        expect(result.changedCount).toBe(fileCount);
        expect(result.stats.scannedFiles).toBe(fileCount);
        expect(operations.filter((op) => op === "PlanVerify.blobBatchCheck")).toHaveLength(2);
        expect(
          operations.filter((op) => op === "PlanVerify.blobBatchRead").length,
        ).toBeGreaterThanOrEqual(2);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("bounds policyErrors while counting every error", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { dir, baseSha } = yield* makeTempRepo;
        yield* fs.makeDirectory(path.join(dir, "src"), { recursive: true });
        const linkCount = PLAN_LIMITS.maxVerifyListItems + 50;
        for (let i = 0; i < linkCount; i++) {
          yield* fs.symlink(`../../etc/escape-${i}`, path.join(dir, `src/bad-link-${i}`));
        }
        yield* gitExec(dir, ["add", "."]);
        yield* gitExec(dir, ["commit", "-m", "add escaping symlinks"]);

        const result = yield* verifyCheckoutDiff(makeVerifyInput(dir, baseSha));
        expect(result.ok).toBe(false);
        expect(result.policyErrors).toHaveLength(PLAN_LIMITS.maxVerifyListItems);
        expect(result.policyErrors.every((e) => e.code === "symlink_escape")).toBe(true);
        expect(result.policyErrorsCount).toBe(linkCount);
        decodeVerifyResult(result);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("catches quiescence, shared checkout, and final re-check races", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { dir, baseSha } = yield* makeTempRepo;
        yield* fs.makeDirectory(path.join(dir, "src"), { recursive: true });
        yield* fs.writeFileString(path.join(dir, "src/ok.ts"), "export const x = 1;\n");
        yield* gitExec(dir, ["add", "."]);
        yield* gitExec(dir, ["commit", "-m", "ok"]);

        const activeRes = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, baseSha, {
            checkChildState: () =>
              Effect.succeed({
                quiescent: false,
                worktreePath: dir,
                threadLink: "[t](thread://1)",
              }),
          }),
        );
        expect(activeRes.ok).toBe(false);
        expect(activeRes.policyErrors.some((e) => e.code === "lane_active")).toBe(true);

        const sharedRes = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, baseSha, { excludedCheckouts: [dir] }),
        );
        expect(sharedRes.ok).toBe(false);
        expect(sharedRes.policyErrors.some((e) => e.code === "shared_checkout")).toBe(true);

        const untrackedRace = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, baseSha, {
            hooks: {
              duringPolicyScan: () =>
                fs.writeFileString(path.join(dir, "race.tmp"), "dirty").pipe(Effect.ignore),
            },
          }),
        );
        expect(untrackedRace.ok).toBe(false);
        expect(untrackedRace.policyErrors.some((e) => e.code === "checkout_changed")).toBe(true);
        yield* fs.remove(path.join(dir, "race.tmp"));

        const vcs = yield* VcsProcess.VcsProcess;
        const commitRace = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, baseSha, {
            hooks: {
              duringPolicyScan: () =>
                gitExec(dir, ["commit", "--allow-empty", "-m", "race commit"]).pipe(
                  Effect.provideService(VcsProcess.VcsProcess, vcs),
                  Effect.ignore,
                ),
            },
          }),
        );
        expect(commitRace.ok).toBe(false);
        expect(commitRace.policyErrors.some((e) => e.code === "checkout_changed")).toBe(true);

        let projectedWorktree: string | null = dir;
        const projectionRace = yield* verifyCheckoutDiff(
          makeVerifyInput(dir, baseSha, {
            checkChildState: () =>
              Effect.succeed({ quiescent: true, worktreePath: projectedWorktree }),
            hooks: {
              afterFinalGitCheck: () =>
                Effect.sync(() => {
                  projectedWorktree = "/nonexistent/moved-worktree";
                }),
            },
          }),
        );
        expect(projectionRace.ok).toBe(false);
        expect(projectionRace.policyErrors.some((e) => e.code === "checkout_changed")).toBe(true);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live(
    "resolveExplicitBaseRef validates refs, checks ancestry, and rejects option injection",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const { dir, baseSha } = yield* makeTempRepo;
          yield* fs.writeFileString(path.join(dir, "a.txt"), "one\n");
          yield* gitExec(dir, ["add", "a.txt"]);
          yield* gitExec(dir, ["commit", "-m", "second"]);
          const headSha = yield* gitExec(dir, ["rev-parse", "HEAD"]);

          const okRes = yield* resolveExplicitBaseRef(dir, "HEAD~1");
          expect(okRes).toEqual({ ok: true, baseCommitSha: baseSha, headCommitSha: headSha });

          yield* gitExec(dir, ["checkout", "-b", "side", baseSha]);
          yield* fs.writeFileString(path.join(dir, "side.txt"), "side\n");
          yield* gitExec(dir, ["add", "side.txt"]);
          yield* gitExec(dir, ["commit", "-m", "side commit"]);
          const sideSha = yield* gitExec(dir, ["rev-parse", "HEAD"]);
          yield* gitExec(dir, ["checkout", "main"]);

          const notAnc = yield* resolveExplicitBaseRef(dir, sideSha);
          expect(notAnc).toMatchObject({ ok: false, code: "base_not_ancestor" });

          for (const badRef of ["--help", "-x", "-", "--all", "main --flag", ""]) {
            const injected = yield* resolveExplicitBaseRef(dir, badRef);
            expect(injected).toMatchObject({ ok: false, code: "invalid_base_ref" });
          }
        }),
      ).pipe(Effect.provide(testLayer)),
  );
});

const writeAt = (dir: string, relative: string, content: string) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const target = path.join(dir, relative);
    yield* fs.makeDirectory(path.dirname(target), { recursive: true });
    yield* fs.writeFileString(target, content);
  });

const takeBase = (dir: string) =>
  Effect.gen(function* () {
    const snap = yield* snapshotTree(dir);
    if (!snap.ok) return yield* Effect.die(`snapshot failed: ${snap.detail}`);
    return snap.tree;
  });

const makeSharedInput = (
  dir: string,
  baseTree: string,
  overrides: Partial<VerifySharedWorkspaceInput> = {},
): VerifySharedWorkspaceInput => ({
  nodeId: "lane-1",
  launchAttemptId: "la_attempt1",
  workspacePath: dir,
  baseTree,
  baseCommitSha: null,
  baseSource: "prepared",
  ownedFiles: ["src/a/**"],
  ambientFiles: [],
  foreignOwned: [],
  idleOwned: [],
  allowEmpty: false,
  policy: emptyPolicy,
  ...overrides,
});

const codes = (errors: ReadonlyArray<{ readonly code: string }>) => errors.map((e) => e.code);

describe("planVerify shared workspace", () => {
  it.live("classifies concurrent disjoint lanes and shows foreign work to both", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { dir } = yield* makeTempRepo;
        const base = yield* takeBase(dir);
        yield* writeAt(dir, "src/a/one.ts", "export const one = 1;\n");
        yield* writeAt(dir, "src/b/two.ts", "export const two = 2;\n");

        const laneA = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, { foreignOwned: [["src/b/**"]] }),
        );
        expect(laneA.result.ok).toBe(true);
        expect(laneA.result.mode).toBe("shared");
        expect(laneA.result.changed).toEqual(["src/a/one.ts"]);
        expect(laneA.result.foreign).toEqual(["src/b/two.ts"]);
        expect(laneA.result.foreignCount).toBe(1);
        expect(laneA.result.strays).toEqual([]);
        expect(laneA.result.head).toBe(laneA.tree);
        expect(laneA.commit).toMatch(/^[0-9a-f]{40}$/);
        decodeVerifyResult(laneA.result);

        const laneB = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, {
            ownedFiles: ["src/b/**"],
            foreignOwned: [["src/a/**"]],
          }),
        );
        expect(laneB.result.ok).toBe(true);
        expect(laneB.result.changed).toEqual(["src/b/two.ts"]);
        expect(laneB.result.foreign).toEqual(["src/a/one.ts"]);
        expect(laneB.result.diffHash).not.toBe(laneA.result.diffHash);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("keeps the own diff hash stable when a sibling edits or deletes its own files", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { dir } = yield* makeTempRepo;
        yield* writeAt(dir, "src/b/two.ts", "export const two = 2;\n");
        yield* gitExec(dir, ["add", "-A"]);
        yield* gitExec(dir, ["commit", "-m", "sibling file"]);
        const base = yield* takeBase(dir);
        yield* writeAt(dir, "src/a/one.ts", "export const one = 1;\n");
        const input = makeSharedInput(dir, base, { foreignOwned: [["src/b/**"]] });
        const first = yield* verifySharedWorkspace(input);

        yield* writeAt(dir, "src/b/two.ts", "export const two = 22;\n");
        const edited = yield* verifySharedWorkspace(input);
        expect(edited.result.diffHash).toBe(first.result.diffHash);
        expect(edited.result.foreign).toEqual(["src/b/two.ts"]);

        const fs = yield* FileSystem.FileSystem;
        yield* fs.remove(`${dir}/src/b/two.ts`);
        const removed = yield* verifySharedWorkspace(input);
        expect(removed.result.diffHash).toBe(first.result.diffHash);
        expect(removed.result.foreign).toEqual(["src/b/two.ts"]);
        expect(removed.result.strays).toEqual([]);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("verifies more than 400 owned changed files", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { dir } = yield* makeTempRepo;
        const base = yield* takeBase(dir);
        for (let i = 0; i < 450; i++) {
          yield* writeAt(dir, `src/a/f-${i}.ts`, `export const f${i} = ${i};\n`);
        }
        const out = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, {
            policy: { rules: [], builtins: ["no_multiline_comments"] },
          }),
        );
        expect(out.result.policyErrors).toEqual([]);
        expect(out.result.ok).toBe(true);
        expect(out.result.changedCount).toBe(450);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("ignores pre-existing dirt and survives a barrier commit mid-lane", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { dir } = yield* makeTempRepo;
        yield* writeAt(dir, "notes/dirty.md", "already dirty\n");
        const base = yield* takeBase(dir);
        yield* writeAt(dir, "src/a/one.ts", "export const one = 1;\n");
        const before = yield* verifySharedWorkspace(makeSharedInput(dir, base));
        expect(before.result.ok).toBe(true);
        expect(before.result.changed).toEqual(["src/a/one.ts"]);
        expect(before.result.strays).toEqual([]);

        yield* gitExec(dir, ["add", "-A"]);
        yield* gitExec(dir, ["commit", "-m", "barrier"]);
        const after = yield* verifySharedWorkspace(makeSharedInput(dir, base));
        expect(after.result.ok).toBe(true);
        expect(after.result.diffHash).toBe(before.result.diffHash);
        expect(after.tree).toBe(before.tree);
        expect(after.commit).not.toBe(before.commit);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("reports strays, foreign_idle paths and counts ambient files", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { dir } = yield* makeTempRepo;
        const base = yield* takeBase(dir);
        yield* writeAt(dir, "src/a/one.ts", "export const one = 1;\n");
        yield* writeAt(dir, "docs/note.md", "ambient\n");
        yield* writeAt(dir, "other/stray.ts", "stray\n");
        yield* writeAt(dir, "src/c/idle.ts", "idle\n");

        const out = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, { ambientFiles: ["docs/**"], idleOwned: [["src/c/**"]] }),
        );
        expect(out.result.ok).toBe(false);
        expect(out.result.ambientCount).toBe(1);
        expect(out.result.strays).toEqual(["other/stray.ts", "src/c/idle.ts"]);
        expect(codes(out.result.policyErrors)).toEqual(["foreign_idle"]);
        expect(out.result.policyErrors[0]).toMatchObject({ path: "src/c/idle.ts", files: 1 });

        const clean = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, { ambientFiles: ["docs/**", "other/**", "src/c/**"] }),
        );
        expect(clean.result.ok).toBe(true);
        expect(clean.result.ambientCount).toBe(3);
        expect(clean.result.changed).toEqual(["src/a/one.ts"]);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("rejects an escaping symlink even when it is an ambient file", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const { dir } = yield* makeTempRepo;
        const base = yield* takeBase(dir);
        yield* writeAt(dir, "src/a/one.ts", "export const one = 1;\n");
        yield* fs.symlink("../../etc/passwd", `${dir}/ambient-link`);

        const out = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, { ambientFiles: ["ambient-link"] }),
        );
        expect(out.result.ok).toBe(false);
        expect(codes(out.result.policyErrors)).toContain("symlink_escape");
        expect(out.result.ambientCount).toBe(1);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("scans policy rules against uncommitted snapshot content", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { dir } = yield* makeTempRepo;
        const base = yield* takeBase(dir);
        yield* writeAt(dir, "src/a/one.ts", "const ok = 1;\nconst bad = FORBIDDEN_TOKEN;\n");
        const policy: Policy = {
          rules: [
            {
              id: "no-forbidden",
              description: "Disallow FORBIDDEN_TOKEN on added lines",
              pattern: "FORBIDDEN_TOKEN",
              scope: "added_lines",
            },
          ],
          builtins: [],
        };
        const out = yield* verifySharedWorkspace(makeSharedInput(dir, base, { policy }));
        expect(out.result.ok).toBe(false);
        expect(out.result.violations[0]).toMatchObject({
          ruleId: "no-forbidden",
          path: "src/a/one.ts",
          line: 2,
        });
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("handles empty diffs, allowEmpty, ignored files and a pruned base tree", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { dir } = yield* makeTempRepo;
        yield* writeAt(dir, ".gitignore", "*.log\n");
        yield* gitExec(dir, ["add", ".gitignore"]);
        yield* gitExec(dir, ["commit", "-m", "ignore logs"]);
        const base = yield* takeBase(dir);
        yield* writeAt(dir, "src/a/build.log", "ignored\n");

        const empty = yield* verifySharedWorkspace(makeSharedInput(dir, base));
        expect(codes(empty.result.policyErrors)).toEqual(["empty_diff"]);
        expect(empty.result.strays).toEqual([]);
        expect(empty.result.changed).toEqual([]);

        const allowed = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, { allowEmpty: true }),
        );
        expect(allowed.result.ok).toBe(true);

        const lost = yield* verifySharedWorkspace(makeSharedInput(dir, "f".repeat(40)));
        expect(codes(lost.result.policyErrors)).toEqual(["baseline_lost"]);
        expect(lost.tree).toBeNull();
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("snapshots without touching the real index and refuses oversized untracked files", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const { dir } = yield* makeTempRepo;
        yield* writeAt(dir, "src/a/new.ts", "new\n");
        const indexBefore = yield* gitExec(dir, ["ls-files", "--stage"]);
        const snap = yield* snapshotTree(dir);
        expect(snap.ok).toBe(true);
        expect(yield* gitExec(dir, ["ls-files", "--stage"])).toBe(indexBefore);
        expect(yield* gitExec(dir, ["status", "--porcelain"])).toContain("?? src/");
        if (snap.ok) {
          expect(yield* gitExec(dir, ["cat-file", "-t", snap.tree])).toBe("tree");
        }

        yield* fs.writeFile(`${dir}/big.bin`, new Uint8Array(10 * 1024 * 1024 + 1));
        const big = yield* snapshotTree(dir);
        expect(big).toMatchObject({ ok: false, code: "scan_incomplete", path: "big.bin" });
        const verified = yield* verifySharedWorkspace(
          makeSharedInput(dir, yield* gitExec(dir, ["rev-parse", "HEAD^{tree}"])),
        );
        expect(codes(verified.result.policyErrors)).toEqual(["scan_incomplete"]);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("detects own edits between the verified snapshot and the freshness re-snapshot", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { dir } = yield* makeTempRepo;
        const base = yield* takeBase(dir);
        yield* writeAt(dir, "src/a/one.ts", "export const one = 1;\n");
        const verified = yield* verifySharedWorkspace(makeSharedInput(dir, base));
        const tree = verified.tree!;

        expect(yield* verifySharedFreshness(dir, tree, ["src/a/**"])).toEqual({ ok: true });

        yield* writeAt(dir, "src/b/sibling.ts", "sibling\n");
        expect(yield* verifySharedFreshness(dir, tree, ["src/a/**"])).toEqual({ ok: true });

        yield* writeAt(dir, "src/a/one.ts", "export const one = 2;\n");
        const stale = yield* verifySharedFreshness(dir, tree, ["src/a/**"]);
        expect(stale).toMatchObject({ ok: false, dirty: ["src/a/one.ts"] });
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("honors the child state before and after the scan", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { dir } = yield* makeTempRepo;
        const base = yield* takeBase(dir);
        yield* writeAt(dir, "src/a/one.ts", "export const one = 1;\n");

        const active = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, {
            checkChildState: () => Effect.succeed({ quiescent: false, worktreePath: dir }),
          }),
        );
        expect(codes(active.result.policyErrors)).toEqual(["lane_active"]);
        expect(active.tree).toBeNull();

        const moved = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, {
            checkChildState: () => Effect.succeed({ quiescent: true, worktreePath: "/elsewhere" }),
          }),
        );
        expect(codes(moved.result.policyErrors)).toEqual(["checkout_changed"]);

        const ok = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, {
            checkChildState: () => Effect.succeed({ quiescent: true, worktreePath: dir }),
          }),
        );
        expect(ok.result.ok).toBe(true);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("flags own dirty submodules and treats a moved gitlink as an own record", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const sub = (yield* makeTempRepo).dir;
        const { dir } = yield* makeTempRepo;
        yield* gitExec(dir, [
          "-c",
          "protocol.file.allow=always",
          "submodule",
          "add",
          sub,
          "mods/sub",
        ]);
        yield* gitExec(dir, ["commit", "-m", "add submodule"]);
        const base = yield* takeBase(dir);

        yield* fs.writeFileString(`${dir}/mods/sub/README.md`, "# dirty\n");
        const dirty = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, { ownedFiles: ["mods/**"] }),
        );
        expect(codes(dirty.result.policyErrors)).toContain("submodule_dirty");

        yield* gitExec(`${dir}/mods/sub`, ["commit", "-am", "advance"]);
        const moved = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, { ownedFiles: ["mods/**"] }),
        );
        expect(moved.result.ok).toBe(true);
        expect(moved.result.changed).toEqual(["mods/sub"]);

        const foreign = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, { foreignOwned: [["mods/**"]], allowEmpty: true }),
        );
        expect(codes(foreign.result.policyErrors)).not.toContain("submodule_dirty");
        expect(foreign.result.foreign).toEqual(["mods/sub"]);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("ignores a sibling's dirty submodule whose gitlink did not move", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const sub = (yield* makeTempRepo).dir;
        const { dir } = yield* makeTempRepo;
        yield* gitExec(dir, [
          "-c",
          "protocol.file.allow=always",
          "submodule",
          "add",
          sub,
          "mods/sub",
        ]);
        yield* gitExec(dir, ["commit", "-m", "add submodule"]);
        const base = yield* takeBase(dir);

        yield* fs.writeFileString(`${dir}/mods/sub/README.md`, "# sibling dirt\n");
        yield* writeAt(dir, "src/a/one.ts", "export const one = 1;\n");

        const sibling = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, { foreignOwned: [["mods/**"]] }),
        );
        expect(sibling.result.ok).toBe(true);
        expect(codes(sibling.result.policyErrors)).not.toContain("submodule_dirty");
        expect(sibling.result.foreign).toEqual(["mods/sub"]);

        const ambient = yield* verifySharedWorkspace(
          makeSharedInput(dir, base, { ambientFiles: ["mods/**"] }),
        );
        expect(ambient.result.ok).toBe(false);
        expect(codes(ambient.result.policyErrors)).toContain("submodule_dirty");

        const stray = yield* verifySharedWorkspace(makeSharedInput(dir, base));
        expect(codes(stray.result.policyErrors)).toContain("submodule_dirty");
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.live("rejects own submodule dirt that appears between the snapshot and freshness", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const sub = (yield* makeTempRepo).dir;
        const { dir } = yield* makeTempRepo;
        yield* gitExec(dir, [
          "-c",
          "protocol.file.allow=always",
          "submodule",
          "add",
          sub,
          "mods/sub",
        ]);
        yield* gitExec(dir, ["commit", "-m", "add submodule"]);
        const base = yield* takeBase(dir);
        yield* writeAt(dir, "src/a/one.ts", "export const one = 1;\n");
        const verified = yield* verifySharedWorkspace(makeSharedInput(dir, base));
        const tree = verified.tree!;
        const owned = ["src/a/**", "mods/**"];

        expect(yield* verifySharedFreshness(dir, tree, owned)).toEqual({ ok: true });

        yield* fs.writeFileString(`${dir}/mods/sub/README.md`, "# late dirt\n");
        expect(yield* verifySharedFreshness(dir, tree, owned)).toMatchObject({
          ok: false,
          dirty: ["mods/sub"],
        });
        expect(yield* verifySharedFreshness(dir, tree, ["src/a/**"])).toEqual({ ok: true });
      }),
    ).pipe(Effect.provide(testLayer)),
  );
});
