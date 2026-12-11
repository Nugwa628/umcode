/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { SideThreadOpenIntent } from "@t3tools/client-runtime/side-thread";
import { secondTick } from "@t3tools/client-runtime/clock";
import {
  AuthOrchestrationOperateScope,
  type ScopedThreadRef,
  type ThreadId,
} from "@t3tools/contracts";
import { useNavigate } from "@tanstack/react-router";
import { use, useState, useSyncExternalStore } from "react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { Popover, PopoverPopup, PopoverTrigger } from "~/components/ui/popover";
import { Textarea } from "~/components/ui/textarea";
import { SideThreadsOpenContext, useSideThreadTrigger } from "~/hooks/useSideThreadTrigger";
import { openSideThread } from "~/lib/sideChatPane";
import { useEnvironmentScope } from "~/state/session";
import { buildThreadRouteParams } from "~/threadRoutes";
import type { Mutated } from "../orchestration/client";
import { buildTimelineLayout, formatDuration, formatTokens, type TimelineBar } from "./timeline";
import type { ScriptSteerResponse, ScriptTimeline, ScriptTimelineSteer } from "./wire";

const LANE_PX = 28;
const STEER_MIN_REM = 6.5;

const OUTCOME_VARIANT = {
  completed: "success",
  reused: "info",
  held: "warning",
  failed: "error",
  refused: "error",
} as const;

export type SteerOutcome = Mutated<ScriptSteerResponse>;

export interface SteerRequest {
  readonly label: string;
  readonly text: string;
  readonly callName: string;
  readonly attemptIndex: number;
}

type SteerRecord = Pick<
  ScriptTimelineSteer,
  "state" | "error" | "message" | "landedRunId" | "childThreadId"
>;

const recordNotice = ({
  state,
  error,
  message,
}: SteerRecord): { text: string; failed: boolean } => {
  switch (state) {
    case "steered":
      return { text: "Steered: the worker took your text into its current turn.", failed: false };
    case "queued":
      return {
        text: "Queued to steer or follow up when the worker accepts input.",
        failed: false,
      };
    case "started_followup":
      return {
        text: "The worker's turn had just ended; your text started a follow-up turn.",
        failed: false,
      };
    case "pending":
      return { text: "Sent; the worker has not taken it yet.", failed: false };
    case "rejected":
      return { text: `Rejected: ${error ?? message}`, failed: true };
  }
};

type ShownSteer = { text: string; failed: boolean; followUp: SteerRecord | null };

const recordShown = (record: SteerRecord): ShownSteer => ({
  ...recordNotice(record),
  followUp: record.state === "started_followup" && record.landedRunId !== null ? record : null,
});

/** What a steer shows now: the timeline's record of it once it has one, else the POST's answer. */
const steerShown = (
  outcome: SteerOutcome,
  steers: ReadonlyArray<ScriptTimelineSteer> | undefined,
): ShownSteer => {
  if (outcome._tag === "Failed") return { text: outcome.message, failed: true, followUp: null };
  if (outcome._tag === "Stale") {
    return { text: "The run changed; try again.", failed: true, followUp: null };
  }
  return recordShown(steers?.find((steer) => steer.seq === outcome.value.seq) ?? outcome.value);
};

const steersOf = (steers: ReadonlyArray<ScriptTimelineSteer> | undefined, bar: TimelineBar) =>
  (steers ?? []).filter(
    (steer) => steer.callName === bar.callName && steer.attemptIndex === bar.attempt,
  );

const NO_SUBSCRIBE = () => () => {};

/** The shared wall-clock second while live, so running bars grow; frozen at the run's end once ended. */
function useNow(endedAt: string | null): number {
  const live = endedAt === null;
  const [mountedAt] = useState(() => Date.now());
  const endedMs = live ? Number.NaN : Date.parse(endedAt);
  const frozen = () => (Number.isNaN(endedMs) ? mountedAt : endedMs);
  return useSyncExternalStore(
    live ? secondTick.subscribe : NO_SUBSCRIBE,
    live ? secondTick.getSnapshot : frozen,
    live ? secondTick.getSnapshot : frozen,
  );
}

function useOpenWorker(threadRef: ScopedThreadRef) {
  const navigate = useNavigate();
  return (threadId: string, intent: SideThreadOpenIntent) =>
    openSideThread({
      threadRef: scopeThreadRef(threadRef.environmentId, threadId as ThreadId),
      panelRef: threadRef,
      intent,
      navigate: (target) =>
        void navigate({ to: "/$environmentId/$threadId", params: buildThreadRouteParams(target) }),
    });
}

function SteerPopover({
  bar,
  threadRef,
  steers,
  canSubmit,
  sending,
  onSending,
  sent,
  onSent,
  onSteer,
}: {
  readonly bar: TimelineBar;
  readonly threadRef: ScopedThreadRef;
  readonly steers: ReadonlyArray<ScriptTimelineSteer> | undefined;
  readonly canSubmit: boolean;
  readonly sending: boolean;
  readonly onSending: (next: boolean) => void;
  readonly sent: SteerOutcome | null;
  readonly onSent: (outcome: SteerOutcome) => void;
  readonly onSteer: (request: SteerRequest) => Promise<SteerOutcome>;
}) {
  const trigger = useSideThreadTrigger();
  const canOpen = use(SideThreadsOpenContext);
  const openWorker = useOpenWorker(threadRef);
  const [text, setText] = useState("");
  const latest = steersOf(steers, bar).reduce<ScriptTimelineSteer | null>(
    (best, steer) => (best === null || steer.seq > best.seq ? steer : best),
    null,
  );
  const shown =
    sent !== null ? steerShown(sent, steers) : latest === null ? null : recordShown(latest);
  const send = async () => {
    const trimmed = text.trim();
    if (trimmed === "" || sending || !canSubmit) return;
    onSending(true);
    const outcome = await onSteer({
      label: bar.label,
      text: trimmed,
      callName: bar.callName,
      attemptIndex: bar.attempt,
    });
    onSending(false);
    onSent(outcome);
    if (!steerShown(outcome, steers).failed) setText("");
  };
  return (
    <Popover>
      <PopoverTrigger
        render={
          <Button
            size="xs"
            variant="outline"
            aria-label={canSubmit ? `Steer ${bar.label}` : `Steer result ${bar.label}`}
          />
        }
      >
        {canSubmit ? "Steer" : "Steered"}
      </PopoverTrigger>
      <PopoverPopup width="md" align="end">
        <form
          className="flex flex-col gap-2"
          onSubmit={(event) => {
            event.preventDefault();
            void send();
          }}
        >
          {canSubmit ? (
            <Textarea
              aria-label={`Steer ${bar.label} with`}
              value={text}
              onChange={(event) => setText(event.target.value)}
              placeholder="Tell this worker what to do differently"
            />
          ) : null}
          <div className="flex items-center gap-2">
            {canSubmit ? (
              <Button type="submit" size="xs" disabled={sending || text.trim() === ""}>
                Send
              </Button>
            ) : null}
            {shown === null ? null : (
              <div className="flex flex-col gap-1">
                <p
                  role="status"
                  className={shown.failed ? "text-xs text-destructive-foreground" : "text-xs"}
                >
                  {shown.text}
                </p>
                {shown.followUp === null ? null : canOpen ? (
                  <button
                    type="button"
                    className="text-left text-xs underline"
                    data-landed-run-id={shown.followUp.landedRunId}
                    {...trigger((intent) => openWorker(shown.followUp!.childThreadId, intent))}
                  >
                    {`Open worker thread (follow-up ${shown.followUp.landedRunId})`}
                  </button>
                ) : (
                  <span className="text-xs">{`Follow-up ${shown.followUp.landedRunId}`}</span>
                )}
              </div>
            )}
          </div>
        </form>
      </PopoverPopup>
    </Popover>
  );
}

function Bar({
  bar,
  layout,
  threadRef,
  steerable,
  steers,
  onSteer,
}: {
  readonly bar: TimelineBar;
  readonly layout: { readonly originMs: number; readonly spanMs: number };
  readonly threadRef: ScopedThreadRef;
  readonly steerable: boolean;
  readonly steers: ReadonlyArray<ScriptTimelineSteer> | undefined;
  readonly onSteer: (request: SteerRequest) => Promise<SteerOutcome>;
}) {
  const trigger = useSideThreadTrigger();
  const canOpen = use(SideThreadsOpenContext);
  const openWorker = useOpenWorker(threadRef);
  const [sending, setSending] = useState(false);
  const [sent, setSent] = useState<SteerOutcome | null>(null);
  const hasPopover = steerable || sending || sent !== null || steersOf(steers, bar).length > 0;
  const model = bar.model ?? "unknown model";
  const summary = `${bar.label} · ${model} · ${formatDuration(bar.durationMs)}`;
  const outcome = bar.outcome === null ? "running" : bar.outcome;
  const threadId = bar.threadId;
  const open = (intent: SideThreadOpenIntent) => {
    if (threadId !== null) openWorker(threadId, intent);
  };
  const left = ((bar.startMs - layout.originMs) / layout.spanMs) * 100;
  const width = (bar.durationMs / layout.spanMs) * 100;
  const body = (
    <>
      <span className="min-w-0 flex-1 truncate">{summary}</span>
      <Badge
        size="sm"
        variant={bar.outcome === null ? "info" : OUTCOME_VARIANT[bar.outcome]}
        className="shrink-0"
      >
        {outcome}
      </Badge>
    </>
  );
  return (
    <div
      className={`absolute flex h-6 min-w-1 items-center gap-1 overflow-hidden rounded-sm border px-1 text-xs ${bar.swatch}`}
      style={{
        top: bar.lane * LANE_PX,
        left: hasPopover ? `min(${left}%, calc(100% - ${STEER_MIN_REM}rem))` : `${left}%`,
        width: `${width}%`,
        minWidth: hasPopover ? `${STEER_MIN_REM}rem` : undefined,
      }}
    >
      {threadId === null || !canOpen ? (
        <span
          className="flex min-w-0 flex-1 items-center gap-1"
          role="img"
          aria-label={`${summary}, ${outcome}`}
        >
          {body}
        </span>
      ) : (
        <button
          type="button"
          className="flex min-w-0 flex-1 items-center gap-1 text-left"
          aria-label={`${summary}, ${outcome}`}
          {...trigger(open)}
        >
          {body}
        </button>
      )}
      {hasPopover ? (
        <SteerPopover
          bar={bar}
          threadRef={threadRef}
          steers={steers}
          canSubmit={steerable}
          sending={sending}
          onSending={setSending}
          sent={sent}
          onSent={setSent}
          onSteer={onSteer}
        />
      ) : null}
    </div>
  );
}

const tokenChips = (
  title: string,
  rows: ReadonlyArray<{ readonly name: string; readonly total: number; readonly unknown: boolean }>,
) => (
  <div className="flex flex-wrap items-center gap-1" role="group" aria-label={title}>
    <span className="text-muted-foreground">{title}</span>
    {rows.map((row) => (
      <Badge
        key={row.name}
        size="sm"
        variant="outline"
        title={row.unknown ? "Usage unknown for some workers" : undefined}
      >
        {row.name} {formatTokens(row)}
      </Badge>
    ))}
  </div>
);

export function TimelineView({
  timeline,
  threadRef,
  onSteer,
}: {
  readonly timeline: ScriptTimeline;
  readonly threadRef: ScopedThreadRef;
  readonly onSteer: (request: SteerRequest) => Promise<SteerOutcome>;
}) {
  const canOperate = useEnvironmentScope(threadRef.environmentId, AuthOrchestrationOperateScope);
  const now = useNow(timeline.endedAt);
  const layout = buildTimelineLayout(timeline, now);
  return (
    <div className="flex flex-col gap-3 text-sm" aria-label="Script timeline" role="group">
      <div className="flex flex-col gap-1 text-xs">
        <p>
          <span className="text-muted-foreground">Wall time</span> {formatDuration(layout.wallMs)}
          {layout.longest === null ? null : (
            <>
              {" · "}
              <span className="text-muted-foreground">Longest</span> {layout.longest.label} (
              {formatDuration(layout.longest.durationMs)})
            </>
          )}
        </p>
        {tokenChips(
          "Tokens by phase",
          layout.tokensByPhase.map((row) => ({ ...row, name: row.phase })),
        )}
        {tokenChips(
          "Tokens by model",
          layout.tokensByModel.map((row) => ({ ...row, name: row.model })),
        )}
      </div>
      {layout.bars.length === 0 ? (
        <p className="text-muted-foreground">No workers have started yet.</p>
      ) : (
        <>
          <div className="overflow-x-auto">
            <div className="relative min-w-[28rem]" style={{ height: layout.laneCount * LANE_PX }}>
              {layout.bars.map((bar) => (
                <Bar
                  key={bar.key}
                  bar={bar}
                  layout={layout}
                  threadRef={threadRef}
                  steerable={canOperate && bar.outcome === null}
                  steers={timeline.steers}
                  onSteer={onSteer}
                />
              ))}
            </div>
            <div className="flex justify-between text-2xs text-muted-foreground">
              <span>0s</span>
              <span>{formatDuration(layout.spanMs)}</span>
            </div>
          </div>
          <ul className="flex flex-wrap gap-2 text-xs" aria-label="Phases">
            {layout.legend.map((entry) => (
              <li key={entry.phase} className="flex items-center gap-1">
                <span className={`size-2.5 rounded-sm border ${entry.swatch}`} aria-hidden />
                {entry.phase}
              </li>
            ))}
          </ul>
        </>
      )}
    </div>
  );
}
