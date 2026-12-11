import { describe, expect, it, vi } from "vite-plus/test";

import { act, fakeTimers, render } from "../../test/render";
import { useNowAfterAny } from "./useNowAfterAny";

function Probe(props: { deadlinesMs: readonly number[] }) {
  const nowMs = useNowAfterAny(props.deadlinesMs);
  return (
    <output>{props.deadlinesMs.map((deadlineMs) => (nowMs >= deadlineMs ? "1" : "0"))}</output>
  );
}

describe("useNowAfterAny", () => {
  it("flips each deadline as it passes and ignores ones already behind", async () => {
    using _timers = fakeTimers({ now: 5_000 });
    await using screen = await render(<Probe deadlinesMs={[9_000, 1_000, 7_000]} />, {
      // A bare hook probe; nothing here navigates.
      router: false,
    });
    await expect.element(screen.getByText("010")).toBeInTheDocument();

    await act(() => vi.advanceTimersByTime(2_000));
    await expect.element(screen.getByText("011")).toBeInTheDocument();

    await act(() => vi.advanceTimersByTime(2_000));
    await expect.element(screen.getByText("111")).toBeInTheDocument();
  });
});
