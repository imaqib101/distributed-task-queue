import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import { BackpressureController } from "../src/backpressure";

describe("BackpressureController", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("admits until high watermark then rejects", () => {
    const bp = new BackpressureController({ highWatermark: 3, lowWatermark: 1 });

    expect(bp.tryAdmit()).toBe(true);
    expect(bp.tryAdmit()).toBe(true);
    expect(bp.tryAdmit()).toBe(true);
    expect(bp.isOpen()).toBe(false);
    expect(bp.tryAdmit()).toBe(false);

    expect(bp.getStats()).toMatchObject({
      depth: 3,
      state: "closed",
      totalAdmitted: 3,
      totalRejected: 1,
    });
  });

  it("re-opens only after depth falls to low watermark", () => {
    const bp = new BackpressureController({ highWatermark: 4, lowWatermark: 2 });

    expect(bp.tryAdmit(4)).toBe(true);
    expect(bp.getState()).toBe("closed");

    bp.release(1);
    expect(bp.getDepth()).toBe(3);
    expect(bp.getState()).toBe("closed");
    expect(bp.tryAdmit()).toBe(false);

    bp.release(1);
    expect(bp.getDepth()).toBe(2);
    expect(bp.getState()).toBe("open");
    expect(bp.tryAdmit()).toBe(true);
  });

  it("waitForCapacity resolves when release opens the gate", async () => {
    const bp = new BackpressureController({
      highWatermark: 2,
      lowWatermark: 0,
      waitTimeoutMs: 5000,
    });

    expect(bp.tryAdmit(2)).toBe(true);
    expect(bp.isOpen()).toBe(false);

    const waiting = bp.waitForCapacity();
    expect(bp.getStats().waitingProducers).toBe(1);

    bp.release(2);
    await waiting;

    expect(bp.getDepth()).toBe(1);
    expect(bp.getStats().waitingProducers).toBe(0);
    expect(bp.getStats().totalAdmitted).toBe(2);
  });

  it("waitForCapacity times out and increments rejected", async () => {
    const bp = new BackpressureController({
      highWatermark: 1,
      lowWatermark: 0,
      waitTimeoutMs: 1000,
    });

    expect(bp.tryAdmit()).toBe(true);

    const pending = bp.waitForCapacity();
    const assertion = expect(pending).rejects.toThrow(/timed out/);

    await vi.advanceTimersByTimeAsync(1000);
    await assertion;

    expect(bp.getStats().totalRejected).toBe(1);
    expect(bp.getStats().waitingProducers).toBe(0);
  });

  it("reset opens the gate and rejects waiters", async () => {
    const bp = new BackpressureController({
      highWatermark: 1,
      lowWatermark: 0,
      waitTimeoutMs: 0,
    });

    expect(bp.tryAdmit()).toBe(true);
    const pending = bp.waitForCapacity();
    const assertion = expect(pending).rejects.toThrow(/reset/);

    bp.reset();
    await assertion;

    expect(bp.getDepth()).toBe(0);
    expect(bp.isOpen()).toBe(true);
  });

  it("validates constructor and unit arguments", () => {
    expect(
      () => new BackpressureController({ highWatermark: 0 })
    ).toThrow(RangeError);
    expect(
      () =>
        new BackpressureController({ highWatermark: 2, lowWatermark: 3 })
    ).toThrow(RangeError);

    const bp = new BackpressureController({ highWatermark: 2 });
    expect(() => bp.tryAdmit(0)).toThrow(RangeError);
    expect(() => bp.release(-1)).toThrow(RangeError);
  });
});
