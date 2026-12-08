import {
  EnvironmentId,
  type EnvironmentCloudDeviceSignInPollResult,
  type EnvironmentCloudLinkStateResult,
  type ManagedPolicySummary,
} from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";
import { userEvent } from "vite-plus/test/browser";

import "~/index.css";
import { AppAtomRegistryProvider } from "~/rpc/atomRegistry";
import { render } from "../../../test/render";
import { DeviceSignInCloudLinkRow } from "./DeviceSignInCloudLinkRow";

const TRUSTED_URL = "https://accounts.example.test/device?user_code=ABCD-EFGH";

const server = vi.hoisted(() => ({
  linkState: null as EnvironmentCloudLinkStateResult | null,
  verificationUrl: "",
  pollResult: {
    status: "pending",
    retryAfterSeconds: 60,
  } as EnvironmentCloudDeviceSignInPollResult,
  canConfigureRelay: true,
  policy: undefined as ManagedPolicySummary | undefined,
  starts: [] as Array<{ environmentId: string; mode: string }>,
  cancels: [] as Array<string>,
  signOuts: 0,
  opened: [] as Array<string>,
}));

const UNLINKED: EnvironmentCloudLinkStateResult = {
  linked: false,
  cloudUserId: null,
  relayUrl: null,
  relayIssuer: null,
  managedTunnelActive: false,
  publishAgentActivity: false,
};

function setup(overrides: Partial<typeof server> = {}) {
  Object.assign(server, {
    linkState: UNLINKED,
    verificationUrl: TRUSTED_URL,
    pollResult: { status: "pending", retryAfterSeconds: 60 },
    canConfigureRelay: true,
    policy: undefined,
    starts: [],
    cancels: [],
    signOuts: 0,
    opened: [],
    ...overrides,
  });
}

vi.mock(import("~/connection/runtime"), async (original) => {
  const { Atom } = await import("effect/reactivity");
  const Layer = await import("effect/Layer");
  return { ...(await original()), connectionAtomRuntime: Atom.runtime(Layer.empty) as never };
});
vi.mock(import("~/cloud/linkEnvironment"), async (original) => {
  const Effect = await import("effect/Effect");
  return {
    ...(await original()),
    readCloudLinkState: () => Effect.sync(() => server.linkState ?? UNLINKED),
    startDeviceSignIn: (input) =>
      Effect.sync(() => {
        server.starts.push({ environmentId: input.target.environmentId, mode: input.mode });
        return {
          attemptId: `attempt-${server.starts.length}`,
          userCode: "ABCD-EFGH",
          verificationUrl: server.verificationUrl,
          intervalSeconds: 0,
          expiresInSeconds: 600,
        };
      }),
    pollDeviceSignIn: () =>
      Effect.sync(() => {
        if (server.pollResult.status === "linked") {
          server.linkState = { ...UNLINKED, linked: true, cloudUserId: "user-1" };
        }
        return server.pollResult;
      }),
    cancelDeviceSignIn: (input) =>
      Effect.sync(() => {
        server.cancels.push(input.attemptId);
      }),
    deviceSignOut: () =>
      Effect.sync(() => {
        server.signOuts += 1;
        server.linkState = UNLINKED;
      }),
  };
});
vi.mock(import("~/cloud/publicConfig"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    hasCloudPublicConfig: () => false,
    resolveCloudPublicConfig: () => ({
      ...actual.resolveCloudPublicConfig(),
      clerkPublishableKey: `pk_test_${btoa("clerk.example.test$")}`,
    }),
  };
});
vi.mock(import("~/cloud/connectCliAuth"), async (original) => ({
  ...(await original()),
  deviceSignInAvailable: () => true,
}));
vi.mock(import("~/state/session"), async (original) => ({
  ...(await original()),
  readEnvironmentScope: () => true,
  useEnvironmentScope: () => true,
  useEnvironmentCanConfigureRelay: () => server.canConfigureRelay,
}));
vi.mock(import("~/state/managedPolicy"), async (original) => ({
  ...(await original()),
  useManagedPolicy: () => server.policy,
}));
vi.mock(import("~/localApi"), async (original) => ({
  ...(await original()),
  ensureLocalApi: (() => ({
    shell: {
      openExternal: async (url: string) => {
        server.opened.push(url);
        return true;
      },
    },
  })) as never,
}));

function Row({ environmentId }: { readonly environmentId: string }) {
  return (
    <AppAtomRegistryProvider>
      <DeviceSignInCloudLinkRow environmentId={EnvironmentId.make(environmentId)} canManageRelay />
    </AppAtomRegistryProvider>
  );
}

describe("DeviceSignInCloudLinkRow", () => {
  it("opens the verification page and cancels the attempt on the server", async () => {
    setup();
    await using screen = await render(<Row environmentId="cancel" />);

    await userEvent.click(screen.getByRole("button", { name: "Sign in with browser" }));
    await expect.element(screen.getByText(/Approve code ABCD-EFGH/)).toBeVisible();
    expect(server.opened).toEqual([TRUSTED_URL]);
    expect(server.starts).toEqual([{ environmentId: "cancel", mode: "managed" }]);

    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    await expect
      .element(screen.getByRole("button", { name: "Sign in with browser" }))
      .toBeVisible();
    expect(server.cancels).toEqual(["attempt-1"]);
  });

  it("starts a notifications-only sign-in", async () => {
    setup();
    await using screen = await render(<Row environmentId="publish-only" />);

    await userEvent.click(screen.getByRole("button", { name: "Notifications only" }));
    await expect.element(screen.getByText(/Approve code/)).toBeVisible();
    expect(server.starts).toEqual([{ environmentId: "publish-only", mode: "publish_only" }]);
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
  });

  it("refuses to open a verification page outside this build's Clerk instance", async () => {
    setup({ verificationUrl: "vscode://evil.test/device" });
    await using screen = await render(<Row environmentId="untrusted" />);

    await userEvent.click(screen.getByRole("button", { name: "Sign in with browser" }));
    await expect
      .element(screen.getByText(/outside T3 Connect, so it was not opened/))
      .toBeVisible();
    expect(server.opened).toEqual([]);
    expect(server.cancels).toEqual(["attempt-1"]);
  });

  it("keeps the code after leaving Settings and keeps errors with their environment", async () => {
    setup();
    {
      await using first = await render(<Row environmentId="persist" />);
      await userEvent.click(first.getByRole("button", { name: "Sign in with browser" }));
      await expect.element(first.getByText(/Approve code ABCD-EFGH/)).toBeVisible();
    }
    await using back = await render(<Row environmentId="persist" />);
    await expect.element(back.getByText(/Approve code ABCD-EFGH/)).toBeVisible();
    await userEvent.click(back.getByRole("button", { name: "Cancel" }));

    server.verificationUrl = "http://accounts.example.test/device";
    await userEvent.click(back.getByRole("button", { name: "Sign in with browser" }));
    await expect.element(back.getByText(/so it was not opened/)).toBeVisible();

    await using other = await render(<Row environmentId="another-environment" />);
    await expect.element(other.getByRole("button", { name: "Sign in with browser" })).toBeVisible();
    await expect.element(other.getByText(/so it was not opened/)).not.toBeInTheDocument();
  });

  it("shows the linked state once the server reports the approval", async () => {
    setup({ pollResult: { status: "linked", identity: "me@example.test" } });
    await using screen = await render(<Row environmentId="linked" />);

    await userEvent.click(screen.getByRole("button", { name: "Sign in with browser" }));
    await expect.element(screen.getByRole("button", { name: "Sign out" })).toBeVisible();
    expect(server.cancels).toEqual([]);
  });

  it("offers sign-out and sign-in again for a revoked link", async () => {
    setup({ linkState: { ...UNLINKED, linked: true, linkRevoked: true, cloudUserId: "old" } });
    await using screen = await render(<Row environmentId="revoked" />);

    await expect.element(screen.getByText(/removed this environment's link/)).toBeVisible();
    await expect.element(screen.getByRole("button", { name: "Sign in again" })).toBeEnabled();
    await userEvent.click(screen.getByRole("button", { name: "Sign out" }));
    await expect
      .element(screen.getByRole("button", { name: "Sign in with browser" }))
      .toBeVisible();
    expect(server.signOuts).toBe(1);
  });

  it("does not offer sign-in without the relay configuration scope", async () => {
    setup({ canConfigureRelay: false });
    await using screen = await render(<Row environmentId="no-configure" />);

    await expect.element(screen.getByText(/relay configuration permissions/)).toBeVisible();
    await expect
      .element(screen.getByRole("button", { name: "Sign in with browser" }))
      .toBeDisabled();
    await expect.element(screen.getByRole("button", { name: "Notifications only" })).toBeDisabled();
  });

  it("does not offer sign-in when the managed policy turns T3 Connect off", async () => {
    setup({
      policy: { organization: "Example Corp", lockedSettings: [], limits: { connect: false } },
    });
    await using screen = await render(<Row environmentId="policy" />);

    await expect.element(screen.getByText(/Example Corp/).first()).toBeVisible();
    await expect
      .element(screen.getByRole("button", { name: "Sign in with browser" }))
      .toBeDisabled();
    expect(server.starts).toEqual([]);
  });

  it("keeps Sign out clickable on a revoked link when the managed policy turns T3 Connect off", async () => {
    setup({
      linkState: { ...UNLINKED, linked: true, linkRevoked: true, cloudUserId: "old" },
      policy: { organization: "Example Corp", lockedSettings: [], limits: { connect: false } },
    });
    await using screen = await render(<Row environmentId="revoked-policy" />);

    await expect.element(screen.getByRole("button", { name: "Sign in again" })).toBeDisabled();
    await expect.element(screen.getByRole("button", { name: "Notifications only" })).toBeDisabled();
    const signOutButton = screen.getByRole("button", { name: "Sign out" });
    await expect.element(signOutButton).toBeEnabled();
    await signOutButton.click();
    await expect.poll(() => server.signOuts).toBe(1);
  });
});
