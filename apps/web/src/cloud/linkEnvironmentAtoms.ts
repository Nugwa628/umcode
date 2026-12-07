import {
  createAtomCommandScheduler,
  createRuntimeCommand,
} from "@t3tools/client-runtime/state/runtime";

import { connectionAtomRuntime } from "../connection/runtime";
import {
  cancelDeviceSignIn as cancelDeviceSignInWithCloud,
  checkCloudReachability,
  deviceSignOut as deviceSignOutFromCloud,
  pollDeviceSignIn as pollDeviceSignInWithCloud,
  startDeviceSignIn as startDeviceSignInWithCloud,
  linkEnvironmentToCloud,
  readCloudLinkState,
  type CloudLinkMode,
  type CloudLinkTarget,
  unlinkEnvironmentFromCloud,
  updateCloudPreferences,
} from "./linkEnvironment";

const cloudLinkScheduler = createAtomCommandScheduler();
const cloudLinkConcurrency = {
  mode: "serial" as const,
  key: (input: { readonly target: CloudLinkTarget }) => input.target.environmentId,
};

export const linkEnvironment = createRuntimeCommand(connectionAtomRuntime, {
  label: "web:cloud:link-environment",
  scheduler: cloudLinkScheduler,
  concurrency: cloudLinkConcurrency,
  execute: (input: {
    readonly target: CloudLinkTarget;
    readonly clerkToken: string;
    readonly mode?: CloudLinkMode;
  }) => linkEnvironmentToCloud(input),
});

export const unlinkEnvironment = createRuntimeCommand(connectionAtomRuntime, {
  label: "web:cloud:unlink-environment",
  scheduler: cloudLinkScheduler,
  concurrency: cloudLinkConcurrency,
  execute: (input: { readonly target: CloudLinkTarget; readonly clerkToken: string | null }) =>
    unlinkEnvironmentFromCloud(input),
});

export const updateEnvironmentPreferences = createRuntimeCommand(connectionAtomRuntime, {
  label: "web:cloud:update-environment-preferences",
  scheduler: cloudLinkScheduler,
  concurrency: cloudLinkConcurrency,
  execute: (input: {
    readonly target: CloudLinkTarget;
    readonly publishAgentActivity: boolean;
    readonly holdWebhooksWhileOffline?: boolean;
  }) => updateCloudPreferences(input),
});

export const checkReachability = createRuntimeCommand(connectionAtomRuntime, {
  label: "web:cloud:check-reachability",
  execute: (input: { readonly target: CloudLinkTarget }) => checkCloudReachability(input),
});

export const readLinkState = createRuntimeCommand(connectionAtomRuntime, {
  label: "web:cloud:read-link-state",
  execute: (input: { readonly target: CloudLinkTarget }) => readCloudLinkState(input),
});

export const startDeviceSignIn = createRuntimeCommand(connectionAtomRuntime, {
  label: "web:cloud:start-device-sign-in",
  scheduler: cloudLinkScheduler,
  concurrency: cloudLinkConcurrency,
  execute: (input: { readonly target: CloudLinkTarget; readonly mode: CloudLinkMode }) =>
    startDeviceSignInWithCloud(input),
});

export const pollDeviceSignIn = createRuntimeCommand(connectionAtomRuntime, {
  label: "web:cloud:poll-device-sign-in",
  execute: (input: { readonly target: CloudLinkTarget; readonly attemptId: string }) =>
    pollDeviceSignInWithCloud(input),
});

export const cancelDeviceSignIn = createRuntimeCommand(connectionAtomRuntime, {
  label: "web:cloud:cancel-device-sign-in",
  execute: (input: { readonly target: CloudLinkTarget; readonly attemptId: string }) =>
    cancelDeviceSignInWithCloud(input),
});

export const deviceSignOut = createRuntimeCommand(connectionAtomRuntime, {
  label: "web:cloud:device-sign-out",
  scheduler: cloudLinkScheduler,
  concurrency: cloudLinkConcurrency,
  execute: (input: { readonly target: CloudLinkTarget }) => deviceSignOutFromCloud(input),
});
