import { describe, it, expect, vi } from "vitest";
import {
  IdempotencyGuard,
  DuplicateTaskError,
  IdempotencyPayloadMismatchError,
} from "../src/idempotencyGuard.js";

describe("IdempotencyGuard", () => {
  it("executes once and returns cached result on duplicate completed key", async () => {
    let now = 1_000;
    const guard = new IdempotencyGuard({ ttlMs: 5_000, now: () => now });
    const handler = vi.fn(async () => ({ orderId: "ord-123", status: "ok" }));

    const first = await guard.executeWithMeta("key-1", handler);
    expect(first).toEqual({
      value: { orderId: "ord-123", status: "ok" },
      deduplicated: false,
      source: "executed",
    });

    now += 1_000;
    const second = await guard.executeWithMeta("key-1", handler);
    expect(second).toEqual({
      value: { orderId: "ord-123", status: "ok" },
      deduplicated: true,
      source: "cached",
    });
    expect(handler).toHaveBeenCalledTimes(1);

    const metrics = guard.getMetrics();
    expect(metrics.totalRequests).toBe(2);
    expect(metrics.misses).toBe(1);
    expect(metrics.cacheHits).toBe(1);
  });

  it("re-executes after TTL expires", async () => {
    let now = 1_000;
    const guard = new IdempotencyGuard({ ttlMs: 2_000, now: () => now });
    let count = 0;
    const handler = vi.fn(async () => ++count);

    expect(await guard.execute("k", handler)).toBe(1);
    now += 2_000;
    expect(await guard.execute("k", handler)).toBe(2);
    expect(handler).toHaveBeenCalledTimes(2);
    expect(guard.getMetrics().evictedExpired).toBe(1);
  });

  it("coalesces concurrent in-flight executions sharing the same key", async () => {
    const guard = new IdempotencyGuard({ coalesceInFlight: true });
    let resolveFn!: (val: string) => void;
    const handler = vi.fn(
      () =>
        new Promise<string>((resolve) => {
          resolveFn = resolve;
        })
    );

    const p1 = guard.executeWithMeta("inflight-1", handler);
    const p2 = guard.executeWithMeta("inflight-1", handler);
    const p3 = guard.executeWithMeta("inflight-1", handler);

    expect(handler).toHaveBeenCalledTimes(1);
    resolveFn("done");

    const [r1, r2, r3] = await Promise.all([p1, p2, p3]);
    expect(r1).toEqual({ value: "done", deduplicated: false, source: "executed" });
    expect(r2).toEqual({ value: "done", deduplicated: true, source: "coalesced" });
    expect(r3).toEqual({ value: "done", deduplicated: true, source: "coalesced" });
    expect(guard.getMetrics().inFlightCoalesced).toBe(2);
  });

  it("rejects concurrent in-flight duplicates when coalesceInFlight is false", async () => {
    const guard = new IdempotencyGuard({ coalesceInFlight: false });
    let resolveFn!: (val: string) => void;
    const handler = vi.fn(
      () =>
        new Promise<string>((resolve) => {
          resolveFn = resolve;
        })
    );

    const p1 = guard.execute("inflight-2", handler);
    await expect(guard.execute("inflight-2", handler)).rejects.toThrow(
      DuplicateTaskError
    );
    expect(guard.getMetrics().rejectedDuplicates).toBe(1);

    resolveFn("ok");
    await expect(p1).resolves.toBe("ok");
  });

  it("rejects completed duplicates when onDuplicateCompleted is 'reject'", async () => {
    const guard = new IdempotencyGuard({
      onDuplicateCompleted: "reject",
      ttlMs: 10_000,
    });
    await guard.execute("once", async () => 42);
    await expect(guard.execute("once", async () => 99)).rejects.toThrow(
      DuplicateTaskError
    );
    expect(guard.getMetrics().rejectedDuplicates).toBe(1);
  });

  it("detects payload mismatches with canonical JSON fingerprinting", async () => {
    const guard = new IdempotencyGuard();
    // Different key order, same semantic payload -> should match
    await guard.execute("pay-1", async () => "ok", { a: 1, b: { x: 10, y: 20 } });
    await expect(
      guard.execute("pay-1", async () => "ok", { b: { y: 20, x: 10 }, a: 1 })
    ).resolves.toBe("ok");

    // Different payload value -> should throw IdempotencyPayloadMismatchError
    await expect(
      guard.execute("pay-1", async () => "ok", { a: 2, b: { x: 10, y: 20 } })
    ).rejects.toThrow(IdempotencyPayloadMismatchError);
    expect(guard.getMetrics().payloadMismatches).toBe(1);
  });

  it("does not cache failures when failureTtlMs is 0, allowing immediate retry", async () => {
    const guard = new IdempotencyGuard({ failureTtlMs: 0 });
    let attempt = 0;
    const flaky = vi.fn(async () => {
      attempt++;
      if (attempt === 1) throw new Error("transient failure");
      return "recovered";
    });

    await expect(guard.execute("retry-key", flaky)).rejects.toThrow("transient failure");
    expect(guard.has("retry-key")).toBe(false);
    await expect(guard.execute("retry-key", flaky)).resolves.toBe("recovered");
    expect(flaky).toHaveBeenCalledTimes(2);
  });

  it("caches failures when failureTtlMs > 0 until expiry", async () => {
    let now = 1_000;
    const guard = new IdempotencyGuard({ failureTtlMs: 3_000, now: () => now });
    const failing = vi.fn(async () => {
      throw new Error("permanent error");
    });

    await expect(guard.execute("fail-key", failing)).rejects.toThrow("permanent error");
    await expect(guard.execute("fail-key", failing)).rejects.toThrow("permanent error");
    expect(failing).toHaveBeenCalledTimes(1);

    now += 3_000;
    await expect(guard.execute("fail-key", failing)).rejects.toThrow("permanent error");
    expect(failing).toHaveBeenCalledTimes(2);
  });

  it("evicts oldest LRU entry when maxEntries is reached", async () => {
    const guard = new IdempotencyGuard({ maxEntries: 2, ttlMs: 60_000 });
    await guard.execute("k1", async () => 1);
    await guard.execute("k2", async () => 2);
    // Access k1 to refresh its LRU position; k2 becomes oldest
    await guard.execute("k1", async () => 10);
    await guard.execute("k3", async () => 3);

    expect(guard.has("k1")).toBe(true);
    expect(guard.has("k2")).toBe(false);
    expect(guard.has("k3")).toBe(true);
    expect(guard.getMetrics().evictedCapacity).toBe(1);
  });

  it("supports manual sweep, invalidate, getRecord, clear, and dispose", async () => {
    let now = 1_000;
    const guard = new IdempotencyGuard({
      ttlMs: 1_000,
      sweepIntervalMs: 5_000,
      now: () => now,
    });

    await guard.execute("a", async () => "val-a");
    await guard.execute("b", async () => "val-b");
    expect(guard.getRecord("a")?.status).toBe("COMPLETED");

    expect(guard.invalidate("a")).toBe(true);
    expect(guard.has("a")).toBe(false);

    now += 1_500;
    expect(guard.sweep()).toBe(1);
    expect(guard.has("b")).toBe(false);

    guard.clear();
    guard.dispose();
  });

  it("validates constructor options and empty keys", async () => {
    expect(() => new IdempotencyGuard({ ttlMs: -1 })).toThrow(RangeError);
    expect(() => new IdempotencyGuard({ failureTtlMs: -5 })).toThrow(RangeError);
    expect(() => new IdempotencyGuard({ maxEntries: 0 })).toThrow(RangeError);

    const guard = new IdempotencyGuard();
    await expect(guard.execute("", async () => 1)).rejects.toThrow();
  });
});
