import { useAtomValue } from "@effect/atom-react";
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import { managedCapabilityDenial } from "@t3tools/client-runtime/contract-labels";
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
import { isClerkDeviceVerificationUrl } from "@t3tools/shared/relayAuth";
import { Atom } from "effect/reactivity";
import { useGT, useMessages } from "gt-react";
import { useEffect, useEffectEvent, useState } from "react";

import { useCloudLinkState } from "~/cloud/cloudLinkState";
import type { CloudLinkMode } from "~/cloud/linkEnvironment";
import {
  cancelDeviceSignIn,
  deviceSignOut,
  pollDeviceSignIn,
  startDeviceSignIn,
} from "~/cloud/linkEnvironmentAtoms";
import { resolveCloudPublicConfig } from "~/cloud/publicConfig";
import { ensureLocalApi } from "~/localApi";
import { appAtomRegistry } from "~/rpc/atomRegistry";
import { useManagedPolicy } from "~/state/managedPolicy";
import { useEnvironmentCanConfigureRelay } from "~/state/session";
import { useAtomCommand } from "../../state/use-atom-command";
import { Button } from "../ui/button";
import { SettingsRow } from "./settingsLayout";
import { useSearchableSetting } from "./settingsSearch";

interface PendingSignIn {
  readonly attemptId: string;
  readonly userCode: string;
  readonly verificationUrl: string;
}

interface DeviceSignInState {
  readonly controller: AbortController | null;
  readonly code: PendingSignIn | null;
  readonly error: string | null;
}

const IDLE: DeviceSignInState = { controller: null, code: null, error: null };

// Outlives the Settings row, so the code and the last error stay with their environment.
const deviceSignInAtom = Atom.family((environmentId: EnvironmentId) =>
  Atom.make<DeviceSignInState>(IDLE).pipe(
    Atom.keepAlive,
    Atom.withLabel(`cloud:device-sign-in:${environmentId}`),
  ),
);

const toDelayMs = (seconds: number) => Math.max(1, Number.isFinite(seconds) ? seconds : 1) * 1_000;

const wait = (ms: number, signal: AbortSignal) =>
  new Promise<void>((resolve) => {
    if (signal.aborted) return resolve();
    const done = () => {
      clearTimeout(timer);
      signal.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal.addEventListener("abort", done, { once: true });
  });

const openInBrowser = (url: string) => {
  void ensureLocalApi()
    .shell.openExternal(url)
    .catch(() => undefined);
};

/** Only this build's Clerk sign-in pages may be opened, whatever environment asked for it. */
const isTrustedVerificationUrl = (url: string) => {
  const { clerkPublishableKey } = resolveCloudPublicConfig();
  return clerkPublishableKey !== null && isClerkDeviceVerificationUrl(url, clerkPublishableKey);
};

type SignInOutcome =
  | { readonly _tag: "Linked" }
  | { readonly _tag: "Cancelled" | "Expired" | "Untrusted"; readonly attemptId: string | null }
  | { readonly _tag: "Failed"; readonly result: AtomCommandResult<unknown, unknown> };

/** Polls when the server says to until the browser approval links the environment. */
async function runDeviceSignIn(input: {
  readonly signal: AbortSignal;
  readonly start: () => Promise<
    AtomCommandResult<EnvironmentCloudDeviceSignInStartResult, unknown>
  >;
  readonly poll: (
    attemptId: string,
  ) => Promise<AtomCommandResult<EnvironmentCloudDeviceSignInPollResult, unknown>>;
  readonly isTrustedUrl: (url: string) => boolean;
  readonly onCode: (code: PendingSignIn) => void;
}): Promise<SignInOutcome> {
  const started = await input.start();
  if (input.signal.aborted || isAtomCommandInterrupted(started)) {
    return {
      _tag: "Cancelled",
      attemptId: started._tag === "Success" ? started.value.attemptId : null,
    };
  }
  if (started._tag === "Failure") return { _tag: "Failed", result: started };
  const { attemptId, userCode, verificationUrl } = started.value;
  if (!input.isTrustedUrl(verificationUrl)) return { _tag: "Untrusted", attemptId };
  input.onCode({ attemptId, userCode, verificationUrl });
  let delayMs = toDelayMs(started.value.intervalSeconds);
  const deadline = Date.now() + started.value.expiresInSeconds * 1_000;
  while (Date.now() < deadline) {
    await wait(delayMs, input.signal);
    if (input.signal.aborted) return { _tag: "Cancelled", attemptId };
    const result = await input.poll(attemptId);
    if (input.signal.aborted || isAtomCommandInterrupted(result)) {
      return { _tag: "Cancelled", attemptId };
    }
    if (result._tag === "Failure") return { _tag: "Failed", result };
    if (result.value.status === "linked") return { _tag: "Linked" };
    delayMs = toDelayMs(result.value.retryAfterSeconds);
  }
  return { _tag: "Expired", attemptId };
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
  const setting = useSearchableSetting();
  const linkState = useCloudLinkState(environmentId);
  const canConfigureRelay = useEnvironmentCanConfigureRelay(environmentId);
  const connectDenial = managedCapabilityDenial(
    useManagedPolicy(environmentId),
    "connect",
    messages,
  );
  const stateAtom = deviceSignInAtom(environmentId);
  const signInState = useAtomValue(stateAtom);
  const start = useAtomCommand(startDeviceSignIn, { reportFailure: false });
  const poll = useAtomCommand(pollDeviceSignIn, { reportFailure: false });
  const cancel = useAtomCommand(cancelDeviceSignIn, { reportFailure: false });
  const signOut = useAtomCommand(deviceSignOut, { reportFailure: false });
  const [signingOut, setSigningOut] = useState(false);

  // The hostname appears once cloudflared connects, after linking returns.
  const refreshLinkState = useEffectEvent(linkState.refresh);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- refreshes the cloud link state every 30 s while mounted
  useEffect(() => {
    const interval = window.setInterval(() => refreshLinkState(), 30_000);
    return () => window.clearInterval(interval);
  }, []);

  const target = linkState.target;
  const data = linkState.data;
  const linked = data !== null && data.linked && !data.linkRevoked;
  const revoked = data !== null && data.linked && data.linkRevoked;
  const pending = signInState.code;
  const signingIn = signInState.controller !== null;
  const busy = signingIn || signingOut;
  // Linking needs both relay scopes; the server checks them too, before anything is installed.
  const hasLinkScopes = canManageRelay && canConfigureRelay;
  const canSignIn = hasLinkScopes && connectDenial === undefined;
  const controlsDisabled = target === null || linkState.isPending || busy;

  const updateState = (next: Partial<DeviceSignInState>) =>
    appAtomRegistry.set(stateAtom, { ...appAtomRegistry.get(stateAtom), ...next });

  const failureMessage = (result: AtomCommandResult<unknown, unknown>) => {
    if (result._tag !== "Failure" || isAtomCommandInterrupted(result)) return null;
    const cause = squashAtomCommandFailure(result);
    return (
      (cause instanceof Error ? thrownErrorMessage(cause, messages) : null) ??
      gt`Could not update T3 Connect.`
    );
  };

  const signIn = async (mode: CloudLinkMode) => {
    if (target === null || !canSignIn || appAtomRegistry.get(stateAtom).controller !== null) {
      return;
    }
    const controller = new AbortController();
    updateState({ controller, code: null, error: null });
    const outcome = await runDeviceSignIn({
      signal: controller.signal,
      start: () => start({ target, mode }, { signal: controller.signal }),
      poll: (attemptId) => poll({ target, attemptId }, { signal: controller.signal }),
      isTrustedUrl: isTrustedVerificationUrl,
      onCode: (code) => {
        updateState({ code });
        openInBrowser(code.verificationUrl);
      },
    });
    if (outcome._tag !== "Linked" && outcome._tag !== "Failed" && outcome.attemptId !== null) {
      void cancel({ target, attemptId: outcome.attemptId });
    }
    const error =
      outcome._tag === "Failed"
        ? failureMessage(outcome.result)
        : outcome._tag === "Expired"
          ? gt`The sign-in code expired. Start again.`
          : outcome._tag === "Untrusted"
            ? gt`The environment returned a sign-in page outside T3 Connect, so it was not opened.`
            : null;
    // Sign-out may have replaced this attempt; leave its state alone.
    if (appAtomRegistry.get(stateAtom).controller === controller) {
      updateState({ controller: null, code: null, error });
    }
    linkState.refresh();
  };

  const disconnect = async () => {
    if (target === null) return;
    signInState.controller?.abort();
    updateState({ controller: null, code: null, error: null });
    setSigningOut(true);
    const result = await signOut({ target });
    if (result._tag === "Failure") updateState({ error: failureMessage(result) });
    setSigningOut(false);
    linkState.refresh();
  };

  const description = pending
    ? gt`Approve code ${{ code: pending.userCode }} in your browser to sign in with your T3 account.`
    : signingIn
      ? gt`Starting T3 Connect sign-in…`
      : revoked
        ? gt`T3 Connect removed this environment's link. Sign in again to relink it, or sign out to clear it.`
        : linked
          ? data.managedTunnelActive
            ? data.tunnelHostname
              ? gt`Signed in. Other devices on your T3 account can reach this environment at ${{ hostname: data.tunnelHostname }}.`
              : gt`Signed in. This environment is linked to your T3 account.`
            : data.publishAgentActivity
              ? gt`Signed in. This environment publishes agent activity to your T3 account without remote access.`
              : gt`Signed in without remote access. Agent activity publishing is off.`
          : connectDenial !== undefined
            ? connectDenial
            : hasLinkScopes
              ? gt`Sign in with your T3 account in the browser to make this environment reachable through T3 Connect.`
              : gt`To sign in to T3 Connect, pair this connection with both the Manage relay and relay configuration permissions.`;

  const error = signInState.error ?? linkState.error;

  const signInButtons = (
    <>
      <Button
        size="sm"
        variant="ghost"
        disabled={controlsDisabled || !canSignIn}
        onClick={() => void signIn("publish_only")}
      >
        {gt`Notifications only`}
      </Button>
      <Button
        size="sm"
        disabled={controlsDisabled || !canSignIn}
        onClick={() => void signIn("managed")}
      >
        {revoked ? gt`Sign in again` : gt`Sign in with browser`}
      </Button>
    </>
  );
  const signOutButton = (
    <Button
      size="sm"
      variant="outline"
      disabled={controlsDisabled || !canManageRelay}
      onClick={() => void disconnect()}
    >
      {gt`Sign out`}
    </Button>
  );

  return (
    <SettingsRow
      title={setting("t3-connect").title}
      description={description}
      status={error === null ? undefined : <span className="block text-destructive">{error}</span>}
      managed={linked || revoked ? undefined : connectDenial}
      control={
        signingIn ? (
          <div className="flex gap-2">
            {pending ? (
              <Button
                size="sm"
                variant="outline"
                onClick={() => openInBrowser(pending.verificationUrl)}
              >
                {gt`Open browser`}
              </Button>
            ) : null}
            <Button size="sm" variant="ghost" onClick={() => signInState.controller?.abort()}>
              {gt`Cancel`}
            </Button>
          </div>
        ) : linked ? (
          signOutButton
        ) : revoked ? (
          <div className="flex gap-2">
            {signOutButton}
            {signInButtons}
          </div>
        ) : (
          <div className="flex gap-2">{signInButtons}</div>
        )
      }
    />
  );
}
