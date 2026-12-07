import { describe, expect, it } from "vite-plus/test";

import {
  ClerkPublishableKeyFrontendApiError,
  clerkFrontendApiHostnameFromPublishableKey,
  clerkFrontendApiUrlFromPublishableKey,
  isClerkDeviceVerificationUrl,
} from "./relayAuth.ts";

const clerkPublishableKey = (hostname: string): string => `pk_test_${btoa(`${hostname}$`)}`;

const captureError = (run: () => unknown): unknown => {
  try {
    run();
  } catch (cause) {
    return cause;
  }
  throw new Error("Expected operation to throw");
};

describe("Clerk relay auth", () => {
  it("derives a custom Frontend API hostname from a Clerk publishable key", () => {
    expect(clerkFrontendApiHostnameFromPublishableKey(clerkPublishableKey("clerk.t3.codes"))).toBe(
      "clerk.t3.codes",
    );
    expect(clerkFrontendApiUrlFromPublishableKey(clerkPublishableKey("clerk.t3.codes"))).toBe(
      "https://clerk.t3.codes",
    );
  });

  it("reports semantic frontend API failures without inventing a cause", () => {
    const emptyError = captureError(() => clerkFrontendApiUrlFromPublishableKey("pk_test_"));
    const pathFrontendApi = "clerk.t3.codes/path";
    const pathError = captureError(() =>
      clerkFrontendApiUrlFromPublishableKey(clerkPublishableKey(pathFrontendApi)),
    );

    expect(emptyError).toBeInstanceOf(ClerkPublishableKeyFrontendApiError);
    expect(emptyError).toMatchObject({
      keyPrefix: "pk_test",
      frontendApi: "",
      reason: "empty",
    });
    expect((emptyError as Error & { cause?: unknown }).cause).toBeUndefined();
    expect(pathError).toBeInstanceOf(ClerkPublishableKeyFrontendApiError);
    expect(pathError).toMatchObject({
      keyPrefix: "pk_test",
      frontendApi: pathFrontendApi,
      reason: "contains-path",
    });
    expect((pathError as Error & { cause?: unknown }).cause).toBeUndefined();
  });

  it.each([
    ["https://accounts.t3.codes/device?user_code=ABCD-EFGH", "clerk.t3.codes", true],
    ["https://clerk.t3.codes/oauth/device", "clerk.t3.codes", true],
    ["https://happy-cat-1.accounts.dev/device", "happy-cat-1.clerk.accounts.dev", true],
    ["http://accounts.t3.codes/device", "clerk.t3.codes", false],
    ["https://accounts.t3.codes:8443/device", "clerk.t3.codes", false],
    ["https://user@accounts.t3.codes/device", "clerk.t3.codes", false],
    ["https://accounts.t3.codes.evil.test/device", "clerk.t3.codes", false],
    ["https://evil.test/device", "clerk.t3.codes", false],
    ["vscode://open?url=x", "clerk.t3.codes", false],
    ["not a url", "clerk.t3.codes", false],
  ])("accepts %s as a device verification URL for %s: %s", (url, frontendApi, expected) => {
    expect(isClerkDeviceVerificationUrl(url, clerkPublishableKey(frontendApi))).toBe(expected);
  });
});
