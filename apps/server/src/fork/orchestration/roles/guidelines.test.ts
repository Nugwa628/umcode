// @effect-diagnostics nodeBuiltinImport:off -- temp checkout fixtures for repo-file guards.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { describe, expect, it, vi } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { OrchStore, OrchStoreError, type RoleGuidelineRow } from "../store.ts";
import { layerMemoryBare } from "../testkit.ts";
import {
  checkGuidelineText,
  GUIDELINES_MAX_BYTES,
  guidelineContext,
  guidelineSummaries,
  readRepoGuideline,
  readRepoGuidelineCached,
  renderRoleGuidelines,
  resetGuidelineCacheForTests,
  roleGuidelinesFor,
  roleGuidelinesOrNull,
  roleGuidelinesPreview,
  type RepoSection,
} from "./guidelines.ts";

const encoder = new TextEncoder();
const size = (text: string) => encoder.encode(text).length;

const row = (layer: "global" | "root", slug: string, text: string): RoleGuidelineRow => ({
  layer,
  slug,
  text,
  revision: 1,
  updatedAt: "2026-12-05T00:00:00.000Z",
});

const repo = (slug: string, text: string | null, status = "ok" as RepoSection["status"]) =>
  ({
    slug,
    path: `.umcode/roles/${slug === "*" ? "_all" : slug}.md`,
    status,
    text,
  }) satisfies RepoSection;

const tester = { slug: "tester", base: "implementer" };

const attrBytes = (text: string) => Number(/bytes="(\d+)"/.exec(text)![1]);

describe("renderRoleGuidelines", () => {
  const rows = [
    row("global", "*", "G-all"),
    row("global", "implementer", "G-base"),
    row("global", "tester", "G-role"),
    row("root", "*", "R-all"),
    row("root", "implementer", "R-base"),
    row("root", "tester", "R-role"),
  ];
  const files = [repo("*", "F-all"), repo("implementer", "F-base"), repo("tester", "F-role")];

  it("orders nine sections repo, global, root and inherits the base at every layer", () => {
    const out = renderRoleGuidelines({ role: tester, rows, repo: files });
    const order = [
      "F-all",
      "F-base",
      "F-role",
      "G-all",
      "G-base",
      "G-role",
      "R-all",
      "R-base",
      "R-role",
    ];
    const positions = order.map((marker) => out.text.indexOf(marker));
    expect(positions).toEqual(positions.toSorted((a, b) => a - b));
    expect(order.every((marker) => out.text.includes(marker))).toBe(true);
    expect(out.sections.map((section) => `${section.layer}:${section.applies}`)).toEqual([
      "repo:*",
      "repo:implementer",
      "repo:tester",
      "global:*",
      "global:implementer",
      "global:tester",
      "root:*",
      "root:implementer",
      "root:tester",
    ]);
    expect(out.sections.filter((section) => section.inherited)).toHaveLength(3);
    expect(out.summary.sources).toEqual(["repo", "global", "root"]);
    expect(out.text).toContain('<section source="repo" path=".umcode/roles/_all.md">');
    expect(out.text).toContain(
      '<section source="repo" path=".umcode/roles/implementer.md" inherited="implementer">',
    );
    expect(out.text).toContain('<section source="global" applies="all roles">');
    expect(out.text).toContain('<section source="root" applies="tester">');
  });

  it("has no inherited slots for a role without a base", () => {
    const out = renderRoleGuidelines({
      role: { slug: "tester", base: null },
      rows,
      repo: files,
    });
    expect(out.sections.map((section) => `${section.layer}:${section.applies}`)).toEqual([
      "repo:*",
      "repo:tester",
      "global:*",
      "global:tester",
      "root:*",
      "root:tester",
    ]);
    expect(out.text).not.toContain("G-base");
  });

  it("renders only the all-roles slots for the shared preview", () => {
    const out = renderRoleGuidelines({
      role: { slug: "*", base: null },
      rows,
      repo: [repo("*", "F-all")],
    });
    expect(out.sections.map((section) => `${section.layer}:${section.applies}`)).toEqual([
      "repo:*",
      "global:*",
      "root:*",
    ]);
    expect(out.text).toContain('<section source="repo" path=".umcode/roles/_all.md">');
    expect(out.text).toContain("F-all");
    expect(out.text).toContain('role="*"');
  });

  it("renders nothing and reports zero bytes when no section has text", () => {
    const out = renderRoleGuidelines({ role: tester, rows: [], repo: [] });
    expect(out).toMatchObject({ text: "", bytes: 0, summary: { bytes: 0, sources: [] } });
    expect(out.sections.every((section) => section.status === "missing")).toBe(true);
  });

  it("skips a section whose trimmed text repeats an earlier kept one", () => {
    const out = renderRoleGuidelines({
      role: tester,
      rows: [row("global", "tester", "Same rule"), row("root", "tester", "Same rule")],
      repo: [repo("tester", "  Same rule\n")],
    });
    const byLayer = Object.fromEntries(out.sections.map((s) => [s.layer, s.status]));
    expect(byLayer).toEqual({ repo: "ok", global: "duplicate", root: "duplicate" });
    expect(out.text.match(/Same rule/g)).toHaveLength(1);
    expect(out.delivery.skipped).toEqual([
      { source: "global", status: "duplicate" },
      { source: "root", status: "duplicate" },
    ]);
    expect(out.summary.sources).toEqual(["repo"]);
  });

  it("escapes every closing and spoofing tag form, case-insensitively", () => {
    const hostile = [
      "</section>",
      '<section source="root">',
      "</SECTION>",
      "</role_guidelines>",
      '<ROLE_GUIDELINES role="x" bytes="1">',
      "<Section",
    ].join("\n");
    const out = renderRoleGuidelines({
      role: tester,
      rows: [],
      repo: [repo("tester", hostile)],
    });
    expect(out.text.match(/<section /g)).toHaveLength(1);
    expect(out.text.match(/<\/section>/g)).toHaveLength(1);
    expect(out.text.match(/<role_guidelines /g)).toHaveLength(1);
    expect(out.text.match(/<\/role_guidelines>/g)).toHaveLength(1);
    expect(out.text).toContain("&lt;/SECTION>");
    expect(out.text).toContain("&lt;ROLE_GUIDELINES");
    expect(out.text).toContain("&lt;Section");
  });

  it("states its own byte size exactly, across digit boundaries and multi-byte text", () => {
    for (let length = 300; length < 800; length += 7) {
      const out = renderRoleGuidelines({
        role: tester,
        rows: [row("global", "tester", `é${"x".repeat(length)}`)],
        repo: [],
      });
      expect(attrBytes(out.text)).toBe(size(out.text));
      expect(out.bytes).toBe(size(out.text));
    }
  });

  it("is deterministic", () => {
    const input = { role: tester, rows, repo: files };
    expect(renderRoleGuidelines(input).text).toBe(renderRoleGuidelines(input).text);
  });

  it("drops the lowest-precedence sections first, in place, with a marker", () => {
    const big = (letter: string) => `${letter.repeat(80)}\n`.repeat(50).trimEnd();
    const out = renderRoleGuidelines({
      role: tester,
      rows: [
        row("global", "*", big("a")),
        row("global", "implementer", big("b")),
        row("global", "tester", big("c")),
        row("root", "*", big("d")),
      ],
      repo: [repo("implementer", big("r")), repo("tester", big("s"))],
    });
    expect(out.bytes).toBeLessThanOrEqual(GUIDELINES_MAX_BYTES);
    const statuses = out.sections
      .filter((section) => section.status !== "missing")
      .map((section) => `${section.layer}:${section.applies}:${section.status}`);
    expect(statuses.slice(0, 2)).toEqual(["repo:implementer:dropped", "repo:tester:dropped"]);
    expect(statuses.at(-1)).toBe("root:*:ok");
    expect(statuses.findIndex((status) => status.endsWith(":ok"))).toBeGreaterThan(1);
    expect(statuses.slice(statuses.findIndex((status) => status.endsWith(":ok")))).not.toContain(
      expect.stringMatching(/:dropped$/),
    );
    expect(out.text).toContain("[omitted: repo:.umcode/roles/implementer.md (");
    expect(out.text.indexOf("[omitted: repo:.umcode/roles/implementer.md")).toBeLessThan(
      out.text.indexOf('<section source="global"'),
    );
    expect(out.text).toContain("over the role-guidelines budget]");
    expect(out.delivery.skipped).toContainEqual({ source: "repo", status: "dropped" });
    expect(out.summary.sources).not.toContain("repo");
  });

  it("cuts a lone oversized section at a line boundary and marks it", () => {
    const lines = Array.from({ length: 4000 }, (_, index) => `line ${index}`).join("\n");
    const out = renderRoleGuidelines({
      role: tester,
      rows: [],
      repo: [repo("tester", lines)],
    });
    expect(out.bytes).toBeLessThanOrEqual(GUIDELINES_MAX_BYTES);
    expect(out.bytes).toBeGreaterThan(GUIDELINES_MAX_BYTES - 64);
    expect(out.sections.find((section) => section.applies === "tester")!.status).toBe("truncated");
    expect(out.text).toContain("\n[truncated: repo:.umcode/roles/tester.md]\n</section>");
    expect(out.text).not.toMatch(/line \d+[^\n]*\n[^\n]*[^\n0-9]\n\[truncated/);
    expect(attrBytes(out.text)).toBe(size(out.text));
    expect(out.summary.sources).toEqual(["repo"]);
  });

  it("reports a broken repo file without attaching it", () => {
    const out = renderRoleGuidelines({
      role: tester,
      rows: [row("global", "tester", "ok")],
      repo: [repo("tester", null, "symlink")],
    });
    expect(out.delivery).toEqual({
      bytes: out.bytes,
      sources: ["global"],
      skipped: [{ source: "repo", status: "symlink" }],
    });
    expect(
      out.sections.find((section) => section.layer === "repo" && section.applies === "tester"),
    ).toMatchObject({
      status: "symlink",
      text: null,
      bytes: 0,
    });
  });
});

describe("checkGuidelineText", () => {
  it("trims trailing space, turns blank into a delete and enforces 4 KiB and no NUL", () => {
    expect(checkGuidelineText("rule  \n\n")).toEqual({ ok: true, text: "rule" });
    expect(checkGuidelineText("  \n")).toEqual({ ok: true, text: null });
    expect(checkGuidelineText("a".repeat(4096))).toMatchObject({ ok: true });
    expect(checkGuidelineText("a".repeat(4097))).toMatchObject({ ok: false });
    expect(checkGuidelineText("é".repeat(2049))).toMatchObject({ ok: false });
    expect(checkGuidelineText("a\u0000b")).toMatchObject({ ok: false });
  });
});

describe("readRepoGuideline", () => {
  interface Checkout {
    readonly root: string;
    readonly outside: string;
    readonly rolesDir: string;
    readonly write: (name: string, content: string | Uint8Array) => void;
    readonly read: (slug?: string) => Effect.Effect<RepoSection>;
  }

  const withCheckout = (body: (checkout: Checkout) => Effect.Effect<void>) =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "guidelines-root-"));
        const outside = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "guidelines-out-"));
        const rolesDir = NodePath.join(root, ".umcode", "roles");
        return {
          root,
          outside,
          rolesDir,
          write: (name: string, content: string | Uint8Array) => {
            NodeFS.mkdirSync(rolesDir, { recursive: true });
            NodeFS.writeFileSync(NodePath.join(rolesDir, name), content);
          },
          read: (slug = "tester") => readRepoGuideline(root, slug),
        } satisfies Checkout;
      }),
      body,
      ({ root, outside }) =>
        Effect.sync(() => {
          NodeFS.rmSync(root, { recursive: true, force: true });
          NodeFS.rmSync(outside, { recursive: true, force: true });
        }),
    );

  it.effect("reads a file, trims it and strips a BOM", () =>
    withCheckout(({ write, read }) =>
      Effect.gen(function* () {
        write("tester.md", "\uFEFF  Run the suite.\n\n");
        expect(yield* read()).toEqual({
          slug: "tester",
          path: ".umcode/roles/tester.md",
          status: "ok",
          text: "Run the suite.",
        });
      }),
    ),
  );

  it.effect("treats a missing tree, a missing file and an empty file as missing", () =>
    withCheckout(({ rolesDir, write, read }) =>
      Effect.gen(function* () {
        expect((yield* read()).status).toBe("missing");
        NodeFS.mkdirSync(rolesDir, { recursive: true });
        expect((yield* read()).status).toBe("missing");
        write("tester.md", " \n\t");
        expect(yield* read()).toMatchObject({ status: "missing", text: null });
      }),
    ),
  );

  it.effect("rejects a symlinked file, even to a file inside the checkout", () =>
    withCheckout(({ rolesDir, write, read }) =>
      Effect.gen(function* () {
        write("real.md", "inside");
        NodeFS.symlinkSync(
          NodePath.join(rolesDir, "real.md"),
          NodePath.join(rolesDir, "tester.md"),
        );
        expect(yield* read()).toMatchObject({ status: "symlink", text: null });
      }),
    ),
  );

  it.effect("rejects a symlinked file that points outside the checkout", () =>
    withCheckout(({ outside, rolesDir, read }) =>
      Effect.gen(function* () {
        NodeFS.writeFileSync(NodePath.join(outside, "secret.md"), "secret");
        NodeFS.mkdirSync(rolesDir, { recursive: true });
        NodeFS.symlinkSync(
          NodePath.join(outside, "secret.md"),
          NodePath.join(rolesDir, "tester.md"),
        );
        expect(yield* read()).toMatchObject({ status: "symlink", text: null });
      }),
    ),
  );

  it.effect("rejects a symlinked .umcode or roles directory", () =>
    withCheckout(({ root, outside, read }) =>
      Effect.gen(function* () {
        NodeFS.mkdirSync(NodePath.join(outside, "roles"), { recursive: true });
        NodeFS.writeFileSync(NodePath.join(outside, "roles", "tester.md"), "outside");
        NodeFS.symlinkSync(outside, NodePath.join(root, ".umcode"));
        expect((yield* read()).status).toBe("symlink");
        NodeFS.rmSync(NodePath.join(root, ".umcode"));
        NodeFS.mkdirSync(NodePath.join(root, ".umcode"));
        NodeFS.symlinkSync(
          NodePath.join(outside, "roles"),
          NodePath.join(root, ".umcode", "roles"),
        );
        expect((yield* read()).status).toBe("symlink");
      }),
    ),
  );

  const readAfterDir = (
    slug: string,
    afterSegments: ReadonlyArray<string>,
    swap: () => void,
    root: string,
  ) =>
    readRepoGuideline(root, slug, {
      onDirectoryOpened: (segments) => {
        if (segments.length === afterSegments.length) swap();
      },
    });

  it.effect("stays inside the held .umcode descriptor when .umcode is swapped mid-walk", () =>
    withCheckout(({ root, outside, write, read }) =>
      Effect.gen(function* () {
        write("tester.md", "inside");
        NodeFS.mkdirSync(NodePath.join(outside, "roles"), { recursive: true });
        NodeFS.writeFileSync(NodePath.join(outside, "roles", "tester.md"), "outside");
        const inFlight = yield* readAfterDir(
          "tester",
          [".umcode"],
          () => {
            NodeFS.renameSync(NodePath.join(root, ".umcode"), NodePath.join(root, ".moved"));
            NodeFS.symlinkSync(outside, NodePath.join(root, ".umcode"));
          },
          root,
        );
        expect(inFlight).toMatchObject({ status: "ok", text: "inside" });
        expect(yield* read()).toMatchObject({ status: "symlink", text: null });
      }),
    ),
  );

  it.effect("catches a roles directory swapped for an in-checkout symlink before it opens", () =>
    withCheckout(({ root, rolesDir, write }) =>
      Effect.gen(function* () {
        write("tester.md", "inside");
        const other = NodePath.join(root, "other");
        NodeFS.mkdirSync(other);
        NodeFS.writeFileSync(NodePath.join(other, "tester.md"), "elsewhere");
        const swapped = yield* readAfterDir(
          "tester",
          [".umcode"],
          () => {
            NodeFS.renameSync(rolesDir, NodePath.join(root, ".umcode", "moved"));
            NodeFS.symlinkSync(other, rolesDir);
          },
          root,
        );
        expect(swapped).toMatchObject({ status: "symlink", text: null });
      }),
    ),
  );

  it.effect("refuses a file swapped for a symlink before the open", () =>
    withCheckout(({ root, outside, rolesDir, write }) =>
      Effect.gen(function* () {
        write("tester.md", "inside");
        NodeFS.writeFileSync(NodePath.join(outside, "secret.md"), "secret");
        const swapped = yield* readAfterDir(
          "tester",
          [".umcode", "roles"],
          () => {
            NodeFS.rmSync(NodePath.join(rolesDir, "tester.md"));
            NodeFS.symlinkSync(
              NodePath.join(outside, "secret.md"),
              NodePath.join(rolesDir, "tester.md"),
            );
          },
          root,
        );
        expect(swapped).toMatchObject({ status: "symlink", text: null });
      }),
    ),
  );

  it.effect("fails closed when /proc/self/fd is unavailable instead of falling back", () =>
    withCheckout(({ root, outside, write }) =>
      Effect.gen(function* () {
        write("tester.md", "inside");
        const res = yield* readRepoGuideline(root, "tester", {
          procFdRoot: NodePath.join(outside, "no-proc"),
        });
        expect(res).toMatchObject({ status: "unreadable", text: null });
      }),
    ),
  );

  it.effect.skipIf(NodePath.sep === "\\")(
    "reports a FIFO as unreadable without blocking, before or mid-walk",
    () =>
      withCheckout(({ root, rolesDir, write, read }) =>
        Effect.gen(function* () {
          write("tester.md", "inside");
          const file = NodePath.join(rolesDir, "tester.md");
          NodeFS.rmSync(file);
          NodeChildProcess.execFileSync("mkfifo", [file]);
          expect(yield* read()).toMatchObject({ status: "unreadable", text: null });
          NodeFS.rmSync(file);
          write("tester.md", "inside");
          const swapped = yield* readAfterDir(
            "tester",
            [".umcode", "roles"],
            () => {
              NodeFS.rmSync(file);
              NodeChildProcess.execFileSync("mkfifo", [file]);
            },
            root,
          );
          expect(swapped).toMatchObject({ status: "unreadable", text: null });
        }),
      ),
  );

  it.effect("follows a checkout root that is itself a link", () =>
    withCheckout(({ root, outside, write }) =>
      Effect.gen(function* () {
        write("tester.md", "inside");
        const link = NodePath.join(outside, "checkout");
        NodeFS.symlinkSync(root, link);
        expect(yield* readRepoGuideline(link, "tester")).toMatchObject({
          status: "ok",
          text: "inside",
        });
      }),
    ),
  );

  it.effect("rejects a slug that could leave the roles directory", () =>
    withCheckout(({ root, write, read }) =>
      Effect.gen(function* () {
        write("tester.md", "inside");
        NodeFS.writeFileSync(NodePath.join(root, ".umcode", "up.md"), "up");
        for (const slug of ["../up", "..", "a/b", "Tester", "t"]) {
          expect((yield* read(slug)).status).toBe("outside_root");
        }
      }),
    ),
  );

  it.effect("accepts 8,192 bytes and rejects one byte more without loading it", () =>
    withCheckout(({ write, read }) =>
      Effect.gen(function* () {
        write("tester.md", "a".repeat(8192));
        expect((yield* read()).status).toBe("ok");
        write("tester.md", "a".repeat(8193));
        expect(yield* read()).toMatchObject({ status: "too_large", text: null });
      }),
    ),
  );

  it.effect("rejects invalid UTF-8 and NUL bytes", () =>
    withCheckout(({ write, read }) =>
      Effect.gen(function* () {
        write("tester.md", Uint8Array.from([0x61, 0xff, 0xfe, 0x62]));
        expect((yield* read()).status).toBe("not_utf8");
        write("tester.md", Uint8Array.from([0x61, 0x00, 0x62]));
        expect((yield* read()).status).toBe("not_utf8");
      }),
    ),
  );

  it.effect("reports a directory in place of the file as unreadable", () =>
    withCheckout(({ rolesDir, read }) =>
      Effect.gen(function* () {
        NodeFS.mkdirSync(NodePath.join(rolesDir, "tester.md"), { recursive: true });
        expect((yield* read()).status).toBe("unreadable");
      }),
    ),
  );

  it.effect.skipIf(process.getuid?.() === 0)("reports an unreadable file as unreadable", () =>
    withCheckout(({ rolesDir, write, read }) =>
      Effect.gen(function* () {
        write("tester.md", "secret");
        NodeFS.chmodSync(NodePath.join(rolesDir, "tester.md"), 0o000);
        expect((yield* read()).status).toBe("unreadable");
      }),
    ),
  );

  it.effect("reads .umcode/roles/_all.md for wildcard * with the same safety guards", () =>
    withCheckout(({ rolesDir, outside, write, read }) =>
      Effect.gen(function* () {
        expect(yield* read("*")).toEqual({
          slug: "*",
          path: ".umcode/roles/_all.md",
          status: "missing",
          text: null,
        });
        expect((yield* read("_all")).status).toBe("outside_root");
        write("_all.md", "\uFEFF  Shared repo rule.\n");
        expect(yield* read("*")).toEqual({
          slug: "*",
          path: ".umcode/roles/_all.md",
          status: "ok",
          text: "Shared repo rule.",
        });
        write("_all.md", "a".repeat(8193));
        expect(yield* read("*")).toMatchObject({ status: "too_large", text: null });
        NodeFS.rmSync(NodePath.join(rolesDir, "_all.md"));
        NodeFS.writeFileSync(NodePath.join(outside, "secret.md"), "secret");
        NodeFS.symlinkSync(NodePath.join(outside, "secret.md"), NodePath.join(rolesDir, "_all.md"));
        expect(yield* read("*")).toMatchObject({ status: "symlink", text: null });
      }),
    ),
  );
});

describe("guideline context", () => {
  const withStore = <A, E>(body: Effect.Effect<A, E, OrchStore>) =>
    body.pipe(Effect.provide(layerMemoryBare));

  it.effect("reads rows for global and the given root only, and the repo once per slug", () =>
    withStore(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* store.putRoleGuideline(null, "*", "G", 0);
        yield* store.putRoleGuideline("root-1", "tester", "R1", 0);
        yield* store.putRoleGuideline("root-2", "tester", "R2", 0);
        const out = yield* roleGuidelinesFor({
          root: "root-1",
          cwd: null,
          role: { slug: "tester", base: null },
        });
        expect(out.text).toContain("R1");
        expect(out.text).not.toContain("R2");
        expect(out.sections.find((section) => section.layer === "repo")?.status).toBe(
          "no_checkout",
        );
      }),
    ),
  );

  it.effect("skips the repo layer for a remote delegation", () =>
    withStore(
      Effect.gen(function* () {
        const out = yield* roleGuidelinesFor({
          root: "root-1",
          cwd: "/definitely/not/read",
          remote: true,
          role: { slug: "tester", base: "implementer" },
        });
        expect(out.sections.filter((section) => section.layer === "repo")).toEqual([
          expect.objectContaining({ applies: "*", status: "remote" }),
          expect.objectContaining({ applies: "implementer", status: "remote" }),
          expect.objectContaining({ applies: "tester", status: "remote" }),
        ]);
        expect(out.delivery.skipped).toEqual([{ source: "repo", status: "remote" }]);
      }),
    ),
  );

  it.effect("summarises sizes and sources only, and reports the shared rows", () =>
    withStore(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* store.putRoleGuideline(null, "*", "all", 0);
        yield* store.putRoleGuideline("root-1", "*", "mine", 0);
        yield* store.putRoleGuideline("root-1", "*", "mine!", 1);
        const out = yield* guidelineSummaries({
          root: "root-1",
          cwd: null,
          roles: [{ slug: "tester", base: null }],
        });
        expect(out.shared).toEqual({
          global: { bytes: 3, revision: 1 },
          root: { bytes: 5, revision: 2 },
          repo: { bytes: 0, fingerprint: "no_checkout" },
        });
        const summary = out.bySlug.get("tester")!;
        expect(summary.sources).toEqual(["global", "root"]);
        expect(summary.bytes).toBeGreaterThan(0);
        expect(Object.keys(summary).sort()).toEqual(["bytes", "revision", "sources"]);
        expect(summary.revision).toBe(3);
      }),
    ),
  );

  it.effect("moves the summary revision on an edit of equal size and on a clear", () =>
    withStore(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        const input = { root: null, cwd: null, roles: [{ slug: "tester", base: null }] };
        const revisionOf = () =>
          guidelineSummaries(input).pipe(Effect.map((out) => ({ ...out.bySlug.get("tester")! })));
        yield* store.putRoleGuideline(null, "tester", "abcd", 0);
        const first = yield* revisionOf();
        yield* store.putRoleGuideline(null, "tester", "wxyz", 1);
        const second = yield* revisionOf();
        expect(second.bytes).toBe(first.bytes);
        expect(second.revision).toBeGreaterThan(first.revision);
        yield* store.putRoleGuideline(null, "tester", null, 2);
        const cleared = yield* revisionOf();
        expect(cleared).toMatchObject({ bytes: 0, sources: [] });
        expect(cleared.revision).toBeGreaterThan(second.revision);
      }),
    ),
  );

  it.effect("builds the preview with every slot, exact text, tokens and budget", () =>
    withStore(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* store.putRoleGuideline(null, "tester", "Write tests first.", 0);
        const preview = yield* roleGuidelinesPreview({
          root: null,
          cwd: null,
          role: { slug: "tester", base: "implementer" },
        });
        expect(preview.slug).toBe("tester");
        expect(preview.checkoutRoot).toBeNull();
        expect(preview.sections).toHaveLength(9);
        expect(preview.rendered).toContain("Write tests first.");
        expect(preview.bytes).toBe(size(preview.rendered));
        expect(preview.approxTokens).toBe(Math.ceil(preview.bytes / 4));
        expect(preview.budget).toBe(12_288);
      }),
    ),
  );

  it.effect("returns null instead of failing when the database read fails", () => {
    const broken = Layer.succeed(OrchStore, {
      listRoleGuidelines: () => Effect.fail(new OrchStoreError({ message: "disk gone" })),
    } as never);
    return Effect.gen(function* () {
      const failed = yield* Effect.flip(
        roleGuidelinesFor({ root: null, cwd: null, role: { slug: "tester", base: null } }),
      );
      expect(failed).toBeInstanceOf(OrchStoreError);
      expect(
        yield* roleGuidelinesOrNull({
          root: null,
          cwd: null,
          role: { slug: "tester", base: null },
        }),
      ).toBeNull();
      const summaries = yield* guidelineSummaries({
        root: null,
        cwd: null,
        roles: [{ slug: "tester", base: null }],
      });
      expect(summaries.bySlug.size).toBe(0);
    }).pipe(Effect.provide(broken));
  });

  it.effect("reads a real checkout through the context", () =>
    withStore(
      Effect.gen(function* () {
        const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "guidelines-ctx-"));
        try {
          NodeFS.mkdirSync(NodePath.join(root, ".umcode", "roles"), { recursive: true });
          NodeFS.writeFileSync(NodePath.join(root, ".umcode", "roles", "_all.md"), "Shared repo");
          NodeFS.writeFileSync(NodePath.join(root, ".umcode", "roles", "tester.md"), "Repo rule");
          const context = yield* guidelineContext({ root: null, cwd: root });
          expect(context.shared.repo.bytes).toBe(11);
          expect(context.shared.repo.fingerprint).toEqual(expect.any(String));
          const allOut = yield* context.render({ slug: "*", base: null });
          expect(allOut.text).toContain("Shared repo");
          expect(allOut.summary.sources).toEqual(["repo"]);
          const out = yield* context.render({ slug: "tester", base: null });
          expect(out.text).toContain("Shared repo");
          expect(out.text).toContain("Repo rule");
          expect(out.text.indexOf("Shared repo")).toBeLessThan(out.text.indexOf("Repo rule"));
          expect(out.summary.sources).toEqual(["repo"]);

          // Same-length edit of _all.md changes the shared repo fingerprint so UI previews refresh.
          NodeFS.writeFileSync(NodePath.join(root, ".umcode", "roles", "_all.md"), "Shared EDIT");
          const updated = yield* guidelineContext({ root: null, cwd: root });
          expect(updated.shared.repo.bytes).toBe(11);
          expect(updated.shared.repo.fingerprint).not.toBe(context.shared.repo.fingerprint);
        } finally {
          NodeFS.rmSync(root, { recursive: true, force: true });
        }
      }),
    ),
  );
});

describe("readRepoGuidelineCached", () => {
  const withCountedCheckout = (
    body: (checkout: {
      readonly root: string;
      readonly file: string;
      readonly reads: () => number;
      readonly read: (slug?: string) => Effect.Effect<RepoSection>;
    }) => Effect.Effect<void>,
  ) =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        resetGuidelineCacheForTests();
        const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "guidelines-cache-"));
        const open = vi.spyOn(NodeFS.promises, "open");
        return { root, open };
      }),
      ({ root, open }) =>
        body({
          root,
          file: NodePath.join(root, ".umcode", "roles", "tester.md"),
          reads: () => open.mock.calls.length,
          read: (slug = "tester") => readRepoGuidelineCached(root, slug),
        }),
      ({ root, open }) =>
        Effect.sync(() => {
          open.mockRestore();
          NodeFS.rmSync(root, { recursive: true, force: true });
        }),
    );

  const write = (file: string, text: string) => {
    NodeFS.mkdirSync(NodePath.dirname(file), { recursive: true });
    NodeFS.writeFileSync(file, text);
  };

  it.effect("does not re-read a file whose stat is unchanged", () =>
    withCountedCheckout(({ file, reads, read }) =>
      Effect.gen(function* () {
        write(file, "Run the suite.");
        expect((yield* read()).text).toBe("Run the suite.");
        const afterFirst = reads();
        expect(afterFirst).toBeGreaterThan(0);
        expect((yield* read()).text).toBe("Run the suite.");
        expect((yield* read()).text).toBe("Run the suite.");
        expect(reads()).toBe(afterFirst);
      }),
    ),
  );

  it.effect("returns new content when the size or the mtime changes", () =>
    withCountedCheckout(({ file, reads, read }) =>
      Effect.gen(function* () {
        write(file, "Run the suite.");
        yield* read();
        write(file, "Run the whole suite.");
        expect((yield* read()).text).toBe("Run the whole suite.");
        const afterSize = reads();
        write(file, "Run the whole SUITE.");
        const farFutureSeconds = 4_102_444_800;
        NodeFS.utimesSync(file, farFutureSeconds, farFutureSeconds);
        expect((yield* read()).text).toBe("Run the whole SUITE.");
        expect(reads()).toBeGreaterThan(afterSize);
      }),
    ),
  );

  it.effect(
    "caches an absent file and picks it up when it appears, then drops it when deleted",
    () =>
      withCountedCheckout(({ file, reads, read }) =>
        Effect.gen(function* () {
          expect((yield* read()).status).toBe("missing");
          const afterFirst = reads();
          expect((yield* read()).status).toBe("missing");
          expect(reads()).toBe(afterFirst);

          write(file, "Now present.");
          expect(yield* read()).toMatchObject({ status: "ok", text: "Now present." });

          NodeFS.rmSync(file);
          expect((yield* read()).status).toBe("missing");
          const afterDelete = reads();
          expect((yield* read()).status).toBe("missing");
          expect(reads()).toBe(afterDelete);
        }),
      ),
  );

  it.effect("keys the cache by checkout and slug", () =>
    withCountedCheckout(({ root, file, read }) =>
      Effect.gen(function* () {
        write(file, "Tester rule");
        write(NodePath.join(root, ".umcode", "roles", "reviewer.md"), "Reviewer rule");
        expect((yield* read("tester")).text).toBe("Tester rule");
        expect((yield* read("reviewer")).text).toBe("Reviewer rule");
        expect((yield* read("tester")).text).toBe("Tester rule");
      }),
    ),
  );

  it.effect("does not cache a swapped-in symlink as the earlier regular file", () =>
    withCountedCheckout(({ root, file, read }) =>
      Effect.gen(function* () {
        write(file, "Real rule");
        expect((yield* read()).status).toBe("ok");
        const target = NodePath.join(root, "elsewhere.md");
        NodeFS.writeFileSync(target, "Real rule");
        NodeFS.rmSync(file);
        NodeFS.symlinkSync(target, file);
        expect((yield* read()).status).toBe("symlink");
      }),
    ),
  );
});
