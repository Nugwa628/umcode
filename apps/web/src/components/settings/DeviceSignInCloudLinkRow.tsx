import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import {
  type AtomCommandResult,
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import type {
  EnvironmentCloudDeviceSignInPollResult,
  EnvironmentCloudDeviceSignInStartResult,
  EnvironmentId,
} from "@t3tools/contracts";
import { useAtomValue } from "@effect/atom-react";
import { Atom } from "effect/reactivity";
import { useGT, useMessages } from "gt-react";
import { useState } from "react";

import { useCloudLinkState } from "~/cloud/cloudLinkState";
import type { CloudLinkMode } from "~/cloud/linkEnvironment";
import { deviceSignOut, pollDeviceSignIn, startDeviceSignIn } from "~/cloud/linkEnvironmentAtoms";
import { ensureLocalApi } from "~/localApi";
import { appAtomRegistry } from "~/rpc/atomRegistry";
import { useAtomCommand } from "../../state/use-atom-command";
import { Button } from "../ui/button";
import { SettingsRow } from "./settingsLayout";

// RFC 8628 §3.5: slow_down adds five seconds to the polling interval.
const SLOW_DOWN_MS = 5_000;

interface PendingSignIn {
  readonly userCode: string;
  readonly verificationUrl: string;
}

interface ActiveSignIn {
  readonly controller: AbortController;
  readonly code: PendingSignIn | null;
}

// Outlives the Settings row so the code stays visible after navigating away and back.
const activeSignInAtom = Atom.family((environmentId: EnvironmentId) =>
  Atom.make<ActiveSignIn | null>(null).pipe(
    Atom.keepAlive,
    Atom.withLabel(`cloud:device-sign-in:${environmentId}`),
  ),
);

const wait = (ms: number, signal: AbortSignal) =>
  new Promise<void>((resolve) => {
    const timer = setTimeout(resolve, ms);
    signal.addEventListener("abort", () => {
      clearTimeout(timer);
      resolve();
    });
  });

const openInBrowser = (url: string) => {
  void ensureLocalApi()
    .shell.openExternal(url)
    .catch(() => undefined);
};

type SignInOutcome =
  | { readonly _tag: "Linked" | "Cancelled" | "Expired" }
  | { readonly _tag: "Failed"; readonly result: AtomCommandResult<unknown, unknown> };

/** Polls at the server's interval until the browser approval links the environment. */
async function runDeviceSignIn(input: {
  readonly signal: AbortSignal;
  readonly start: () => Promise<
    AtomCommandResult<EnvironmentCloudDeviceSignInStartResult, unknown>
  >;
  readonly poll: (
    deviceCode: string,
  ) => Promise<AtomCommandResult<EnvironmentCloudDeviceSignInPollResult, unknown>>;
  readonly onCode: (code: PendingSignIn) => void;
}): Promise<SignInOutcome> {
  const started = await input.start();
  if (started._tag === "Failure") return { _tag: "Failed", result: started };
  const { deviceCode, userCode, verificationUrl } = started.value;
  input.onCode({ userCode, verificationUrl });
  let interval = started.value.intervalSeconds * 1_000;
  const deadline = Date.now() + started.value.expiresInSeconds * 1_000;
  while (Date.now() < deadline) {
    await wait(interval, input.signal);
    if (input.signal.aborted) return { _tag: "Cancelled" };
    const result = await input.poll(deviceCode);
    if (result._tag === "Failure") return { _tag: "Failed", result };
    if (result.value.status === "linked") return { _tag: "Linked" };
    if (result.value.slowDown) interval += SLOW_DOWN_MS;
  }
  return { _tag: "Expired" };
}

/**
 * T3 Connect for builds whose desktop origin the production Clerk instance rejects: the
 * environment signs in with its CLI OAuth client through a browser device code and links itself.
 */
export function DeviceSignInCloudLinkRow({
  environmentId,
  canManageRelay,
}: {
  readonly environmentId: EnvironmentId;
  readonly canManageRelay: boolean;
}) {
  const gt = useGT();
  const messages = useMessages();
  const linkState = useCloudLinkState(environmentId);
  const start = useAtomCommand(startDeviceSignIn, { reportFailure: false });
  const poll = useAtomCommand(pollDeviceSignIn, { reportFailure: false });
  const signOut = useAtomCommand(deviceSignOut, { reportFailure: false });
  const active = useAtomValue(activeSignInAtom(environmentId));
  const pending = active?.code ?? null;
  const [signingOut, setSigningOut] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const busy = active !== null || signingOut;

  const target = linkState.target;
  const data = linkState.data;
  const linked = data !== null && data.linked && !data.linkRevoked;

  const reportFailure = (result: AtomCommandResult<unknown, unknown>) => {
    if (result._tag !== "Failure" || isAtomCommandInterrupted(result)) return;
    const cause = squashAtomCommandFailure(result);
    setError(
      (cause instanceof Error ? thrownErrorMessage(cause, messages) : null) ??
        gt`Could not update T3 Connect.`,
    );
  };

  const signIn = async (mode: CloudLinkMode) => {
    if (!target || active) return;
    const activeAtom = activeSignInAtom(environmentId);
    const controller = new AbortController();
    appAtomRegistry.set(activeAtom, { controller, code: null });
    setError(null);
    const outcome = await runDeviceSignIn({
      signal: controller.signal,
      start: () => start({ target, mode }, { signal: controller.signal }),
      poll: (deviceCode) => poll({ target, deviceCode, mode }, { signal: controller.signal }),
      onCode: (code) => {
        appAtomRegistry.set(activeAtom, { controller, code });
        openInBrowser(code.verificationUrl);
      },
    });
    if (appAtomRegistry.get(activeAtom)?.controller === controller) {
      appAtomRegistry.set(activeAtom, null);
    }
    linkState.refresh();
    if (outcome._tag === "Failed") reportFailure(outcome.result);
    if (outcome._tag === "Expired") setError(gt`The sign-in code expired. Start again.`);
  };

  const cancel = () => {
    active?.controller.abort();
  };

  const disconnect = async () => {
    if (!target) return;
    setError(null);
    setSigningOut(true);
    const result = await signOut({ target });
    if (result._tag === "Failure") reportFailure(result);
    setSigningOut(false);
    linkState.refresh();
  };

  const description = pending
    ? gt`Approve code ${pending.userCode} in your browser to sign in with your T3 account.`
    : linked
      ? data.managedTunnelActive
        ? data.tunnelHostname
          ? gt`Signed in. Other devices on your T3 account can reach this machine at ${data.tunnelHostname}.`
          : gt`Signed in. This machine is linked to your T3 account.`
        : gt`Signed in. This machine publishes agent activity to your T3 account without remote access.`
      : gt`Sign in with your T3 account in the browser to make this machine reachable through T3 Connect.`;

  const disabled = !canManageRelay || target === null || linkState.isPending;

  return (
    <SettingsRow
      title={gt`T3 Connect`}
      description={error ? `${description} ${error}` : description}
      control={
        pending ? (
          <div className="flex gap-2">
            <Button
              size="sm"
              variant="outline"
              onClick={() => openInBrowser(pending.verificationUrl)}
            >
              {gt`Open browser`}
            </Button>
            <Button size="sm" variant="ghost" onClick={cancel}>
              {gt`Cancel`}
            </Button>
          </div>
        ) : linked ? (
          <Button size="sm" variant="outline" disabled={disabled || busy} onClick={disconnect}>
            {gt`Sign out`}
          </Button>
        ) : (
          <div className="flex gap-2">
            <Button
              size="sm"
              variant="ghost"
              disabled={disabled || busy}
              onClick={() => void signIn("publish_only")}
            >
              {gt`Notifications only`}
            </Button>
            <Button size="sm" disabled={disabled || busy} onClick={() => void signIn("managed")}>
              {gt`Sign in with browser`}
            </Button>
          </div>
        )
      }
    />
  );
}
