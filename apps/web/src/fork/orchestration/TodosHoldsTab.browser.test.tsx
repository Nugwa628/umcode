import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";

import { act, render } from "../../../test/render";
import { getClientSettings } from "~/hooks/useSettings";
import { rightPanelHostRef, useRightPanelStore } from "~/rightPanelStore";
import { TodosHoldsTab } from "./TodosHoldsTab";
import type { FlagView, HoldItem, HoldsView, TodoItem, UndeliveredUnpark } from "./wire";

const ENVIRONMENT = "environment-todos" as EnvironmentId;
const ROOT = "root-todos" as ThreadId;
const ref = scopeThreadRef(ENVIRONMENT, ROOT);

const state = vi.hoisted(() => ({ operate: true }));

vi.mock("~/state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/session")>()),
  useEnvironmentScope: () => state.operate,
}));

const todo = (id: string, over: Partial<TodoItem> = {}): TodoItem => ({
  threadId: ROOT,
  id,
  title: `Todo ${id}`,
  status: "pending",
  front: null,
  doneCondition: null,
  ref: null,
  ownerThreadId: null,
  originThreadId: ROOT,
  checklist: [],
  journal: [],
  sortKey: 1,
  revision: 3,
  createdAt: "2026-12-04T10:00:00.000Z",
  updatedAt: "2026-12-04T10:00:00.000Z",
  closedAt: null,
  closedBy: null,
  handedUpFrom: null,
  ...over,
});

const hold = (id: string, over: Partial<HoldItem> = {}): HoldItem => ({
  id,
  section: "waiting",
  kind: "todo",
  title: `Hold ${id}`,
  detail: null,
  threadId: null,
  ...over,
});

const flag = (over: Partial<FlagView> = {}): FlagView => ({
  threadId: ROOT,
  kind: "needs_recheck",
  episode: "boot-1",
  detail: {},
  raisedAt: "2026-12-04T10:00:00.000Z",
  ...over,
});

interface Posted {
  readonly path: string;
  readonly body: Record<string, unknown> | null;
}

const posts: Array<Posted> = [];
let reply: { status: number; body: unknown } = { status: 200, body: null };
const originalFetch = globalThis.fetch;
let installed = false;

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

function installStub() {
  posts.length = 0;
  reply = { status: 200, body: null };
  if (installed) return;
  installed = true;
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const request = new Request(input, init);
    const url = new URL(request.url);
    if (!url.pathname.startsWith("/api/fork/orchestration/")) return originalFetch(input, init);
    const text = await request.text();
    posts.push({
      path: url.pathname.slice("/api/fork/orchestration".length),
      body: text === "" ? null : (JSON.parse(text) as Record<string, unknown>),
    });
    return json(reply.status, reply.body);
  }) as typeof fetch;
}

const response = (item: TodoItem, notify?: object) => ({
  version: 1,
  todo: item,
  replayed: false,
  ...(notify === undefined ? {} : { notify }),
});

const tab = (props: Partial<Parameters<typeof TodosHoldsTab>[0]> = {}) => (
  <TodosHoldsTab
    shown={ref}
    panelRef={ref}
    todos={[]}
    undelivered={[]}
    holds={undefined}
    flags={[]}
    threadTitles={new Map()}
    onOpenScripts={() => undefined}
    {...props}
  />
);

const mount = async (props: Partial<Parameters<typeof TodosHoldsTab>[0]> = {}, operate = true) => {
  installStub();
  state.operate = operate;
  useRightPanelStore.setState({ byThreadKey: {}, threadPanelVisibilityByThreadKey: {} });
  await page.viewport(1000, 900);
  return render(tab(props));
};

const press = async (name: string | RegExp) => {
  const button = page.getByRole("button", { name, exact: typeof name === "string" });
  await expect.element(button).toBeVisible();
  await act(() => (button.element() as HTMLElement).click());
};

const row = (id: string) => document.querySelector<HTMLElement>(`[data-umcode-todo="${id}"]`)!;

describe("owner links", () => {
  it("hands the owner to onOpenThread instead of the right panel", async () => {
    const opened: Array<string> = [];
    await using _screen = await mount({
      todos: [todo("o", { ownerThreadId: "owner-thread" as ThreadId })],
      threadTitles: new Map([["owner-thread", "Owner One"]]),
      onOpenThread: (threadId) => opened.push(threadId),
    });
    await press("Open owner Owner One");
    expect(opened).toEqual(["owner-thread"]);
    expect(useRightPanelStore.getState().byThreadKey).toEqual({});
  });
});

describe("journal thread links", () => {
  const DELEGATED =
    "thread:delegated-task:command%3Amcp%3Aabc%3Adelegate-task%3Aumcode-1" as ThreadId;
  const entry = (text: string, at = "2026-12-04T10:00:00.000Z") => ({
    at,
    by: "system" as const,
    text,
  });
  const last = (id: string) => row(id).querySelector<HTMLElement>("[data-umcode-journal-last]")!;

  it("renders a clickable thread chip in the collapsed preview instead of the raw link", async () => {
    const opened: Array<string> = [];
    await using _screen = await mount({
      todos: [
        todo("a", {
          journal: [entry(`owner <t3-thread://v2/${ENVIRONMENT}/${DELEGATED}> ended completed`)],
        }),
      ],
      threadTitles: new Map([[DELEGATED, "Fix flaky test"]]),
      onOpenThread: (threadId) => opened.push(threadId),
    });
    await expect
      .element(page.getByRole("button", { name: "Open thread Fix flaky test" }))
      .toBeVisible();
    expect(last("a").textContent).toBe("owner Fix flaky test ended completed");
    expect(row("a").textContent).not.toContain("t3-thread://");
    await press("Open thread Fix flaky test");
    expect(opened).toEqual([DELEGATED]);
  });

  it("keeps a plain preview's text exactly", async () => {
    await using _screen = await mount({
      todos: [todo("a", { journal: [entry("just <b> text")] })],
    });
    await expect.element(page.getByText("just <b> text")).toBeVisible();
    expect(last("a").textContent).toBe("just <b> text");
    expect(last("a").querySelector("button")).toBeNull();
  });

  it("renders chips in the expanded journal and falls back to the label, then to Agent", async () => {
    const opened: Array<string> = [];
    await using _screen = await mount({
      todos: [
        todo("a", {
          journal: [
            entry(`handed to <t3-thread://v2/${ENVIRONMENT}/live-1>`, "2026-12-04T10:00:00.000Z"),
            entry(
              `see [Old name](t3-thread://v2/${ENVIRONMENT}/live-2)`,
              "2026-12-04T10:01:00.000Z",
            ),
            entry(
              `see [Old name](t3-thread://v2/${ENVIRONMENT}/gone-1)`,
              "2026-12-04T10:02:00.000Z",
            ),
            entry(`lost <t3-thread://v2/${ENVIRONMENT}/gone-2>`, "2026-12-04T10:03:00.000Z"),
          ],
        }),
      ],
      threadTitles: new Map([
        ["live-1", "Live One"],
        ["live-2", "Live Two"],
      ]),
      onOpenThread: (threadId) => opened.push(threadId),
    });
    await press("Journal");
    await expect.element(page.getByRole("button", { name: "Open thread Live One" })).toBeVisible();
    await expect.element(page.getByRole("button", { name: "Open thread Live Two" })).toBeVisible();
    await expect.element(page.getByRole("button", { name: "Open thread Old name" })).toBeVisible();
    await expect.element(page.getByRole("button", { name: "Open thread Agent" })).toBeVisible();
    expect(row("a").textContent).not.toContain("t3-thread://");
    await press("Open thread Live One");
    await press("Open thread Live Two");
    await press("Open thread Old name");
    await press("Open thread Agent");
    expect(opened).toEqual(["live-1", "live-2", "gone-1", "gone-2"]);
  });

  it("does not hand a cross-environment link to the same-environment opener", async () => {
    const opened: Array<string> = [];
    await using _screen = await mount({
      todos: [
        todo("a", {
          journal: [entry("<t3-thread://v2/environment-elsewhere/remote-1> ended")],
        }),
      ],
      threadTitles: new Map([["remote-1", "Local namesake"]]),
      onOpenThread: (threadId) => opened.push(threadId),
    });
    await expect.element(page.getByRole("button", { name: "Open thread Agent" })).toBeVisible();
    expect(last("a").textContent).toBe("Agent ended");
    await press("Open thread Agent");
    expect(opened).toEqual([]);
  });
});

describe("todo list", () => {
  it("renders each status with its glyph, strikes done ones and mutes dropped ones", async () => {
    await using _screen = await mount({
      todos: [
        todo("p", { title: "Pending one", sortKey: 1 }),
        todo("i", { title: "Working one", status: "in_progress", sortKey: 2 }),
        todo("d", { title: "Done one", status: "done", closedAt: "2026-12-04T11:00:00.000Z" }),
        todo("x", {
          title: "Dropped one",
          status: "dropped",
          closedAt: "2026-12-04T10:30:00.000Z",
        }),
      ],
    });
    await expect.element(page.getByText("Pending one")).toBeVisible();
    expect(row("p").querySelector('[aria-label="Pending"]')).not.toBeNull();
    expect(row("i").querySelector('[aria-label="In progress"]')).not.toBeNull();
    expect(
      [...document.querySelectorAll("[data-umcode-todo]")].map((element) =>
        element.getAttribute("data-umcode-todo"),
      ),
    ).toEqual(["p", "i"]);
    expect(page.getByText("Done one").elements()).toHaveLength(0);
    await press("Closed 2");
    await expect.element(page.getByText("Done one")).toBeVisible();
    expect(page.getByText("Done one").element().className).toContain("line-through");
    expect(page.getByText("Dropped one").element().className).toContain("text-muted-foreground");
    expect(row("d").querySelector('[aria-label="Done"]')).not.toBeNull();
    expect(row("x").querySelector('[aria-label="Dropped"]')).not.toBeNull();
  });

  it("shows another thread's todos nowhere and says so when there is nothing", async () => {
    await using _screen = await mount({
      todos: [todo("m", { threadId: "member" as ThreadId, title: "Member's" })],
    });
    await expect.element(page.getByText("Nothing is parked or waiting on you.")).toBeVisible();
    expect(page.getByText("Member's").elements()).toHaveLength(0);
  });

  it("shows the done condition, expands the checklist and the journal", async () => {
    await using _screen = await mount({
      todos: [
        todo("a", {
          doneCondition: "CI is green",
          checklist: [
            { id: "1", text: "write", done: true },
            { id: "2", text: "ship", done: false },
          ],
          journal: [
            { at: "2026-12-04T10:00:00.000Z", by: "agent", text: "started" },
            { at: "2026-12-04T10:05:00.000Z", by: "owner", text: "looks good" },
          ],
        }),
      ],
    });
    await expect.element(page.getByText("Done when: CI is green")).toBeVisible();
    await expect.element(page.getByRole("button", { name: "Checklist 1/2" })).toBeVisible();
    expect(page.getByText("write").elements()).toHaveLength(0);
    await press("Checklist 1/2");
    await expect.element(page.getByText("write")).toBeVisible();
    await expect.element(page.getByText("ship")).toBeVisible();
    expect(page.getByRole("list", { name: "Checklist" }).element().textContent).toContain("write");
    expect(row("a").querySelector("[data-umcode-journal-last]")?.textContent).toBe("looks good");
    await press("Journal");
    await expect.element(page.getByText("agent · started")).toBeVisible();
    await expect.element(page.getByText("owner · looks good")).toBeVisible();
    expect(row("a").querySelector("[data-umcode-journal-last]")).toBeNull();
  });

  it("offers no journal toggle for a single line", async () => {
    await using _screen = await mount({
      todos: [
        todo("a", { journal: [{ at: "2026-12-04T10:00:00.000Z", by: "system", text: "only" }] }),
      ],
    });
    await expect.element(page.getByText("only")).toBeVisible();
    expect(page.getByRole("button", { name: "Journal" }).elements()).toHaveLength(0);
  });

  it("opens the owner's thread from the owner chip, in either place", async () => {
    await using screen = await mount({
      todos: [todo("a", { ownerThreadId: "child-1" as ThreadId })],
      threadTitles: new Map([["child-1", "Lead A"]]),
    });
    const chip = page.getByRole("button", { name: "Open owner Lead A" });
    await expect.element(chip).toBeVisible();
    await act(() => (chip.element() as HTMLElement).click());
    const key = scopedThreadKey(rightPanelHostRef(ref));
    const surfaces = () =>
      (useRightPanelStore.getState().byThreadKey[key]?.surfaces ?? []).filter(
        (surface) => surface.kind === "thread",
      );
    if (getClientSettings().sideThreadOpenTarget === "panel") {
      await expect.poll(() => surfaces().length).toBe(1);
    } else {
      await expect.poll(() => screen.router?.state.location.pathname).toContain("child-1");
    }
  });

  it("badges a todo that needs a recheck and dismisses its flag", async () => {
    await using _screen = await mount({
      todos: [todo("a", { needsRecheck: true, title: "Watching PR" })],
      flags: [flag({ detail: { todoId: "a" } })],
    });
    await expect.element(page.getByText("Needs recheck")).toBeVisible();
    reply = { status: 200, body: { version: 1, dismissed: true } };
    await press("Dismiss recheck");
    await expect
      .poll(() => posts.map((post) => post.path))
      .toEqual([`/threads/${ROOT}/flags/needs_recheck/boot-1/dismiss`]);
  });
});

describe("fronts", () => {
  const parked = todo("park", {
    title: "Parked work",
    front: { state: "parked", why: "Waiting on infra", unparkCondition: "the DB is back" },
  });
  const needsYou = todo("need", {
    title: "Decision",
    sortKey: 2,
    front: { state: "needs_owner", why: "Pick a region", unparkCondition: "you choose" },
  });

  it("styles a parked front amber and a needs-you front violet, with why and unpark condition", async () => {
    await using _screen = await mount({ todos: [parked, needsYou] });
    await expect.element(page.getByText("Waiting on infra")).toBeVisible();
    await expect.element(page.getByText("Unpark when: the DB is back")).toBeVisible();
    await expect.element(page.getByText("Pick a region")).toBeVisible();
    await expect.element(page.getByText("Unpark when: you choose")).toBeVisible();
    expect(row("park").className).toContain("border-l-amber-500");
    expect(row("park").getAttribute("data-umcode-front")).toBe("parked");
    expect(row("need").className).toContain("border-l-violet-500");
    expect(row("need").getAttribute("data-umcode-front")).toBe("needs_owner");
    expect(row("park").textContent).toContain("Parked");
    expect(row("need").textContent).toContain("Needs you");
  });

  it("unparks with the todo's revision and tells the agent by default", async () => {
    reply = { status: 200, body: null };
    await using _screen = await mount({ todos: [parked] });
    reply = {
      status: 200,
      body: response({ ...parked, front: null, revision: 4 }, { state: "sent" }),
    };
    await press("Unpark");
    await expect
      .poll(() => posts)
      .toEqual([
        {
          path: `/threads/${ROOT}/todos/park/actions`,
          body: { action: "unpark", expectedRevision: 3, notify: true },
        },
      ]);
  });

  it("does not tell the agent when the box is cleared", async () => {
    await using _screen = await mount({ todos: [parked] });
    reply = { status: 200, body: response({ ...parked, front: null, revision: 4 }) };
    const box = page.getByRole("checkbox", { name: "Tell the agent" });
    await expect.element(box).toBeVisible();
    await act(() => (box.element() as HTMLElement).click());
    await press("Unpark");
    await expect
      .poll(() => posts[0]?.body)
      .toEqual({
        action: "unpark",
        expectedRevision: 3,
        notify: false,
      });
  });

  it("says so when the agent could not be told", async () => {
    await using _screen = await mount({ todos: [parked] });
    reply = {
      status: 200,
      body: response(
        { ...parked, front: null, revision: 4 },
        { state: "pending", error: "The thread is offline." },
      ),
    };
    await press("Unpark");
    await expect.element(page.getByText("The thread is offline.")).toBeVisible();
  });

  it("retires a front with its revision", async () => {
    await using _screen = await mount({ todos: [needsYou] });
    reply = { status: 200, body: response({ ...needsYou, status: "dropped", revision: 4 }) };
    await press("Retire");
    await expect.poll(() => posts[0]?.body).toEqual({ action: "retire", expectedRevision: 3 });
  });
});

describe("plain todos", () => {
  it("marks an open todo done or retires it, and reopens a closed one", async () => {
    const open = todo("a", { title: "Open one" });
    const closed = todo("b", {
      title: "Closed one",
      status: "done",
      revision: 7,
      closedAt: "2026-12-04T11:00:00.000Z",
    });
    await using _screen = await mount({ todos: [open, closed] });
    reply = { status: 200, body: response({ ...open, status: "done", revision: 4 }) };
    await press("Done");
    await expect.poll(() => posts[0]?.body).toEqual({ action: "done", expectedRevision: 3 });
    await expect.element(page.getByRole("button", { name: "Retire", exact: true })).toBeEnabled();
    await press("Retire");
    await expect.poll(() => posts[1]?.body).toEqual({ action: "retire", expectedRevision: 3 });
    await press("Closed 1");
    await expect.element(page.getByRole("button", { name: "Reopen", exact: true })).toBeEnabled();
    await press("Reopen");
    await expect
      .poll(() => posts[2])
      .toEqual({
        path: `/threads/${ROOT}/todos/b/actions`,
        body: { action: "reopen", expectedRevision: 7 },
      });
    expect(page.getByRole("button", { name: "Unpark" }).elements()).toHaveLength(0);
  });

  it("explains a stale action instead of overwriting", async () => {
    await using _screen = await mount({ todos: [todo("a")] });
    reply = { status: 409, body: { error: "stale", message: "Stale.", currentRevision: 9 } };
    await press("Done");
    await expect.element(page.getByText("Changed elsewhere; reloaded.")).toBeVisible();
    expect(posts).toHaveLength(1);
  });

  it("relays a refusal", async () => {
    await using _screen = await mount({ todos: [todo("a")] });
    reply = { status: 422, body: { error: "bad_request", message: "Not open." } };
    await press("Done");
    await expect.element(page.getByText("Not open.")).toBeVisible();
  });

  it("shows the server's capacity message on reopen, not the stale one", async () => {
    const closed = todo("b", {
      status: "done",
      revision: 7,
      closedAt: "2026-12-04T11:00:00.000Z",
    });
    await using _screen = await mount({ todos: [closed] });
    const message = "This list already has 200 open todos; close one first.";
    reply = { status: 422, body: { error: "limit_reached", message } };
    await press("Closed 1");
    await press("Reopen");
    await expect.element(page.getByText(message)).toBeVisible();
    expect(page.getByText("Changed elsewhere; reloaded.").elements()).toHaveLength(0);
  });

  it("is read-only without the operate scope", async () => {
    await using _screen = await mount(
      {
        todos: [
          todo("a", { title: "Plain" }),
          todo("f", {
            title: "Fronted",
            sortKey: 2,
            front: { state: "parked", why: "w", unparkCondition: "c" },
          }),
          todo("c", { title: "Closed", status: "done", closedAt: "2026-12-04T11:00:00.000Z" }),
        ],
      },
      false,
    );
    await expect.element(page.getByText("Plain")).toBeVisible();
    await expect.element(page.getByText(/^Read-only:/)).toBeVisible();
    await press("Closed 1");
    await expect.element(page.getByText("Closed", { exact: true })).toBeVisible();
    for (const name of ["Done", "Retire", "Unpark", "Reopen"]) {
      expect(page.getByRole("button", { name, exact: true }).elements()).toHaveLength(0);
    }
  });
});

describe("undelivered unpark notes", () => {
  const note = (over: Partial<UndeliveredUnpark> = {}): UndeliveredUnpark => ({
    threadId: ROOT,
    todoId: "park" as UndeliveredUnpark["todoId"],
    title: "Parked work",
    fromRevision: 5,
    attempts: 2,
    error: "The thread is offline.",
    ...over,
  });

  it("lists the shown thread's notes and retries with the original revision", async () => {
    const other = note({
      threadId: "other-thread" as ThreadId,
      todoId: "elsewhere" as UndeliveredUnpark["todoId"],
      title: "Elsewhere",
    });
    await using _screen = await mount({ undelivered: [note(), other] });
    await expect.element(page.getByText("Not yet told the agent")).toBeVisible();
    await expect.element(page.getByText("Parked work")).toBeVisible();
    await expect.element(page.getByText("The thread is offline.")).toBeVisible();
    await expect.element(page.getByText("2 attempts")).toBeVisible();
    expect(page.getByText("Elsewhere").elements()).toHaveLength(0);
    reply = { status: 200, body: response(todo("park", { revision: 6 })) };
    await press("Retry Parked work");
    await expect
      .poll(() => posts[0])
      .toEqual({
        path: `/threads/${ROOT}/todos/park/actions`,
        body: { action: "unpark", expectedRevision: 5, notify: true },
      });
  });

  it("says so when the retry still could not tell the agent", async () => {
    await using _screen = await mount({ undelivered: [note({ error: null, attempts: 0 })] });
    reply = {
      status: 200,
      body: response(todo("park"), { state: "pending", error: "Still offline." }),
    };
    await press("Retry Parked work");
    await expect.element(page.getByText("Still offline.")).toBeVisible();
  });

  it("offers no retry without the operate scope", async () => {
    await using _screen = await mount({ undelivered: [note()] }, false);
    await expect.element(page.getByText("Parked work")).toBeVisible();
    expect(page.getByRole("button", { name: /^Retry/ }).elements()).toHaveLength(0);
  });
});

describe("holds", () => {
  const holds = (items: Partial<HoldsView> = {}): HoldsView => ({
    total: 0,
    running: [],
    waiting: [],
    ...items,
  });

  it("splits actively running from waiting, in that order, and hides an empty section", async () => {
    await using _screen = await mount({
      holds: holds({
        total: 2,
        running: [
          hold("r", { section: "running", kind: "descendant_working", title: "Lead working" }),
        ],
        waiting: [hold("w", { title: "Open question", kind: "pending_request" })],
      }),
    });
    const running = page.getByRole("region", { name: "Actively running" });
    const waiting = page.getByRole("region", { name: "Waiting / owes work" });
    await expect.element(running).toBeVisible();
    await expect.element(waiting).toBeVisible();
    expect(running.element().textContent).toContain("Lead working");
    expect(waiting.element().textContent).toContain("Open question");
    expect(
      running.element().compareDocumentPosition(waiting.element()) &
        Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();
  });

  it("renders no running section when only waiting holds exist", async () => {
    await using _screen = await mount({
      holds: holds({ total: 1, waiting: [hold("w", { title: "Only waiting" })] }),
    });
    await expect.element(page.getByText("Only waiting")).toBeVisible();
    expect(page.getByRole("region", { name: "Actively running" }).elements()).toHaveLength(0);
  });

  it("opens a thread hold, goes to Scripts for a script hold and links a PR", async () => {
    const onOpenScripts = vi.fn();
    await using screen = await mount({
      onOpenScripts,
      holds: holds({
        total: 3,
        running: [
          hold("t", {
            section: "running",
            kind: "descendant_working",
            title: "Worker",
            threadId: "child-9" as ThreadId,
          }),
          hold("s", {
            section: "running",
            kind: "script_run",
            title: "Script run",
            scriptRunId: "run-1",
          }),
        ],
        waiting: [
          hold("p", { kind: "watched_pr", title: "PR #12", url: "https://example.test/pull/12" }),
        ],
      }),
    });
    await press(/Script run/);
    expect(onOpenScripts).toHaveBeenCalledTimes(1);
    const link = page.getByRole("link", { name: /PR #12/ });
    await expect.element(link).toBeVisible();
    expect(link.element().getAttribute("href")).toBe("https://example.test/pull/12");
    await press(/Worker/);
    const key = scopedThreadKey(rightPanelHostRef(ref));
    if (getClientSettings().sideThreadOpenTarget === "panel") {
      await expect
        .poll(
          () =>
            (useRightPanelStore.getState().byThreadKey[key]?.surfaces ?? []).filter(
              (surface) => surface.kind === "thread",
            ).length,
        )
        .toBe(1);
    } else {
      await expect.poll(() => screen.router?.state.location.pathname).toContain("child-9");
    }
  });

  it("badges a hold that needs a recheck and dismisses a flag hold with its episode", async () => {
    await using _screen = await mount({
      holds: holds({
        total: 1,
        waiting: [
          hold("f", {
            kind: "flag",
            title: "Recheck PR watch",
            needsRecheck: true,
            threadId: "child-2" as ThreadId,
            flagKind: "needs_recheck",
            flagEpisode: "boot 7",
          }),
        ],
      }),
    });
    await expect.element(page.getByText("Needs recheck")).toBeVisible();
    reply = { status: 200, body: { version: 1, dismissed: true } };
    await press("Dismiss Recheck PR watch");
    await expect
      .poll(() => posts.map((post) => post.path))
      .toEqual(["/threads/child-2/flags/needs_recheck/boot%207/dismiss"]);
  });

  it("offers no dismiss without the operate scope", async () => {
    await using _screen = await mount(
      {
        holds: holds({
          total: 1,
          waiting: [
            hold("f", {
              kind: "flag",
              title: "A flag",
              flagKind: "quiet",
              flagEpisode: "e",
              threadId: ROOT,
            }),
          ],
        }),
      },
      false,
    );
    await expect.element(page.getByText("A flag")).toBeVisible();
    expect(page.getByRole("button", { name: /Dismiss/ }).elements()).toHaveLength(0);
  });
});
