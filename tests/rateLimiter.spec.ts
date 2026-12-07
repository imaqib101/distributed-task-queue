import { describe, it, expect } from "vitest";
import { TokenBucketRateLimiter } from "../src/rateLimiter";

describe("TokenBucketRateLimiter", () => {
  it("allows burst up to capacity and rejects when exhausted", () => {
    let now = 1000;
    const limiter = new TokenBucketRateLimiter({
      capacity: 3,
      refillRatePerSecond: 1,
      now: () => now,
    });

    expect(limiter.tryConsume("tenant-a")).toEqual({
      allowed: true,
      remaining: 2,
      retryAfterMs: 0,
      limit: 3,
    });
    expect(limiter.tryConsume("tenant-a")).toEqual({
      allowed: true,
      remaining: 1,
      retryAfterMs: 0,
      limit: 3,
    });
    expect(limiter.tryConsume("tenant-a")).toEqual({
      allowed: true,
      remaining: 0,
      retryAfterMs: 0,
      limit: 3,
    });

    const rejected = limiter.tryConsume("tenant-a");
    expect(rejected.allowed).toBe(false);
    expect(rejected.remaining).toBe(0);
    expect(rejected.retryAfterMs).toBe(1000);
    expect(rejected.limit).toBe(3);
  });

  it("refills tokens continuously over elapsed time up to capacity", () => {
    let now = 0;
    const limiter = new TokenBucketRateLimiter({
      capacity: 5,
      refillRatePerSecond: 2, // 1 token per 500ms
      now: () => now,
    });

    // Drain all 5 tokens
    expect(limiter.tryConsume("q1", 5).allowed).toBe(true);
    expect(limiter.peek("q1").tokens).toBe(0);

    // Advance 750ms -> 1.5 tokens refilled
    now += 750;
    expect(limiter.peek("q1").tokens).toBeCloseTo(1.5, 5);
    expect(limiter.tryConsume("q1", 2).allowed).toBe(false);
    expect(limiter.tryConsume("q1", 1).allowed).toBe(true);

    // Advance 10s -> capped at capacity (5)
    now += 10000;
    expect(limiter.peek("q1").tokens).toBe(5);
  });

  it("isolates buckets per key and supports per-key policy overrides", () => {
    let now = 0;
    const limiter = new TokenBucketRateLimiter({
      capacity: 2,
      refillRatePerSecond: 1,
      now: () => now,
    });

    limiter.setPolicy("enterprise", { capacity: 10, refillRatePerSecond: 5 });

    expect(limiter.tryConsume("free", 2).allowed).toBe(true);
    expect(limiter.tryConsume("free", 1).allowed).toBe(false);

    // Enterprise key is unaffected and uses its higher burst limit
    expect(limiter.tryConsume("enterprise", 8)).toEqual({
      allowed: true,
      remaining: 2,
      retryAfterMs: 0,
      limit: 10,
    });
  });

  it("evicts idle buckets with pruneIdle() and tracks stats", () => {
    let now = 0;
    const limiter = new TokenBucketRateLimiter({
      capacity: 2,
      refillRatePerSecond: 1,
      idleTtlMs: 5000,
      now: () => now,
    });

    limiter.tryConsume("a");
    now += 3000;
    limiter.tryConsume("b");
    limiter.tryConsume("b");
    limiter.tryConsume("b"); // rejected

    expect(limiter.getStats()).toEqual({
      activeBuckets: 2,
      totalAllowed: 3,
      totalRejected: 1,
    });

    // At t=5000, 'a' has been idle for 5000ms (evicted), 'b' only 2000ms (kept)
    now = 5000;
    expect(limiter.pruneIdle()).toBe(1);
    expect(limiter.getStats().activeBuckets).toBe(1);

    limiter.reset();
    expect(limiter.getStats()).toEqual({
      activeBuckets: 0,
      totalAllowed: 0,
      totalRejected: 0,
    });
  });

  it("validates invalid constructor and consume arguments", () => {
    expect(
      () => new TokenBucketRateLimiter({ capacity: 0, refillRatePerSecond: 1 })
    ).toThrow(RangeError);
    expect(
      () => new TokenBucketRateLimiter({ capacity: 1, refillRatePerSecond: 0 })
    ).toThrow(RangeError);

    const limiter = new TokenBucketRateLimiter({ capacity: 2, refillRatePerSecond: 1 });
    expect(() => limiter.tryConsume("k", 0)).toThrow(RangeError);
    expect(limiter.tryConsume("k", 5).allowed).toBe(false);
  });
});
