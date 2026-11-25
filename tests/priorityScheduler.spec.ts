import { describe, it, expect, beforeEach } from "vitest";
import {
  PriorityTaskScheduler,
  TokenBucket,
  type PrioritySchedulerConfig,
} from "../src/priorityScheduler";
import type { Task } from "../src/types";

// ─── Helpers ─────────────────────────────────────────────────────────────────

function makeTask<T>(
  id: string,
  payload: T,
  priority: Task<T>["priority"] = "NORMAL"
): Task<T> {
  return { id, payload, priority, retries: 0, maxRetries: 3 };
}

// A scheduler where all buckets have unlimited capacity (effectively no rate
// limiting) — used to test pure round-robin / ordering behaviour.
function unlimitedScheduler<T>(): PriorityTaskScheduler<T> {
  const cfg: PrioritySchedulerConfig = {
    CRITICAL: { bucket: { capacity: 10_000, refillRatePerMs: 1_000 }, weight: 8 },
    HIGH:     { bucket: { capacity: 10_000, refillRatePerMs: 1_000 }, weight: 4 },
    NORMAL:   { bucket: { capacity: 10_000, refillRatePerMs: 1_000 }, weight: 2 },
    LOW:      { bucket: { capacity: 10_000, refillRatePerMs: 1_000 }, weight: 1 },
  };
  return new PriorityTaskScheduler<T>(cfg);
}

// ─── TokenBucket ─────────────────────────────────────────────────────────────

describe("TokenBucket", () => {
  it("starts full (capacity tokens available)", () => {
    const t0 = 1_000;
    const bucket = new TokenBucket({ capacity: 10, refillRatePerMs: 1 }, t0);
    expect(bucket.available(t0)).toBe(10);
  });

  it("tryConsume returns true when tokens available and decrements", () => {
    const t0 = 1_000;
    const bucket = new TokenBucket({ capacity: 5, refillRatePerMs: 0 }, t0);
    expect(bucket.tryConsume(t0)).toBe(true);
    expect(bucket.available(t0)).toBe(4);
  });

  it("tryConsume returns false when empty", () => {
    const t0 = 1_000;
    const bucket = new TokenBucket({ capacity: 1, refillRatePerMs: 0 }, t0);
    bucket.tryConsume(t0); // drains the bucket
    expect(bucket.tryConsume(t0)).toBe(false);
  });

  it("refills over time up to capacity cap", () => {
    const t0 = 1_000;
    // 1 token per ms; capacity 5 → fills in 5 ms
    const bucket = new TokenBucket({ capacity: 5, refillRatePerMs: 1 }, t0);
    bucket.setTokens(0);
    // After 3 ms → 3 tokens
    expect(bucket.available(t0 + 3)).toBeCloseTo(3, 5);
    // After 10 ms → capped at 5
    expect(bucket.available(t0 + 10)).toBe(5);
  });

  it("does not go below zero on concurrent consume calls", () => {
    const t0 = 1_000;
    const bucket = new TokenBucket({ capacity: 3, refillRatePerMs: 0 }, t0);
    const results = [
      bucket.tryConsume(t0),
      bucket.tryConsume(t0),
      bucket.tryConsume(t0),
      bucket.tryConsume(t0), // must fail
    ];
    expect(results).toEqual([true, true, true, false]);
  });
});

// ─── PriorityTaskScheduler — basic operations ─────────────────────────────────

describe("PriorityTaskScheduler — basic operations", () => {
  let scheduler: PriorityTaskScheduler<string>;

  beforeEach(() => {
    scheduler = unlimitedScheduler<string>();
  });

  it("starts with zero pending tasks", () => {
    expect(scheduler.totalPending()).toBe(0);
  });

  it("enqueue increases pending count", () => {
    scheduler.enqueue(makeTask("t1", "a", "HIGH"));
    scheduler.enqueue(makeTask("t2", "b", "LOW"));
    expect(scheduler.totalPending()).toBe(2);
  });

  it("enqueueBatch adds all tasks", () => {
    scheduler.enqueueBatch([
      makeTask("t1", "a", "NORMAL"),
      makeTask("t2", "b", "NORMAL"),
      makeTask("t3", "c", "CRITICAL"),
    ]);
    expect(scheduler.totalPending()).toBe(3);
  });

  it("dispatch returns null when all queues are empty", () => {
    expect(scheduler.dispatch()).toBeNull();
  });

  it("dispatch returns a task and decrements pending count", () => {
    scheduler.enqueue(makeTask("t1", "hello", "NORMAL"));
    const task = scheduler.dispatch();
    expect(task).not.toBeNull();
    expect(task!.id).toBe("t1");
    expect(scheduler.totalPending()).toBe(0);
  });

  it("assigns default priority NORMAL when task.priority is undefined", () => {
    const t: Task<string> = { id: "t-x", payload: "x", retries: 0, maxRetries: 1 };
    scheduler.enqueue(t);
    expect(scheduler.pendingByPriority().NORMAL).toBe(1);
  });
});

// ─── PriorityTaskScheduler — weighted round-robin ─────────────────────────────

describe("PriorityTaskScheduler — weighted round-robin dispatch", () => {
  it("dispatches CRITICAL tasks before HIGH and NORMAL in the same round", () => {
    const s = unlimitedScheduler<string>();
    s.enqueue(makeTask("n1", "n", "NORMAL"));
    s.enqueue(makeTask("h1", "h", "HIGH"));
    s.enqueue(makeTask("c1", "c", "CRITICAL"));

    // With default weights (8/4/2/1), CRITICAL is tried first within a round.
    const t = s.dispatch();
    expect(t!.priority).toBe("CRITICAL");
  });

  it("distributes tasks proportionally to weights across a full round", () => {
    // Custom equal weights so we get a clean 1:1:1:1 ratio for testing.
    const s = new PriorityTaskScheduler<number>({
      CRITICAL: { bucket: { capacity: 9999, refillRatePerMs: 1000 }, weight: 1 },
      HIGH:     { bucket: { capacity: 9999, refillRatePerMs: 1000 }, weight: 1 },
      NORMAL:   { bucket: { capacity: 9999, refillRatePerMs: 1000 }, weight: 1 },
      LOW:      { bucket: { capacity: 9999, refillRatePerMs: 1000 }, weight: 1 },
    });

    // 4 tasks of each priority (16 total).
    for (let i = 0; i < 4; i++) {
      s.enqueue(makeTask(`c${i}`, i, "CRITICAL"));
      s.enqueue(makeTask(`h${i}`, i, "HIGH"));
      s.enqueue(makeTask(`n${i}`, i, "NORMAL"));
      s.enqueue(makeTask(`l${i}`, i, "LOW"));
    }

    const dispatched = s.dispatchBatch(16);
    const counts: Record<string, number> = {
      CRITICAL: 0, HIGH: 0, NORMAL: 0, LOW: 0,
    };
    for (const t of dispatched) counts[t.priority!]++;

    // Each lane should have been dispatched exactly 4 times.
    expect(counts.CRITICAL).toBe(4);
    expect(counts.HIGH).toBe(4);
    expect(counts.NORMAL).toBe(4);
    expect(counts.LOW).toBe(4);
  });

  it("skips empty lanes without blocking dispatch from non-empty lanes", () => {
    const s = unlimitedScheduler<string>();
    // Only LOW tasks — scheduler must not stall on empty CRITICAL/HIGH/NORMAL.
    s.enqueue(makeTask("l1", "a", "LOW"));
    s.enqueue(makeTask("l2", "b", "LOW"));

    const batch = s.dispatchBatch(5);
    expect(batch).toHaveLength(2);
    expect(batch.every(t => t.priority === "LOW")).toBe(true);
  });
});

// ─── PriorityTaskScheduler — token-bucket rate limiting ───────────────────────

describe("PriorityTaskScheduler — token-bucket rate limiting", () => {
  it("throttles a lane when its bucket is empty", () => {
    const t0 = 1_000_000;
    const s = new PriorityTaskScheduler<string>(
      {
        NORMAL: { bucket: { capacity: 2, refillRatePerMs: 0 }, weight: 1 },
        // Other lanes get unlimited tokens so they don't interfere.
        CRITICAL: { bucket: { capacity: 9999, refillRatePerMs: 1000 }, weight: 1 },
        HIGH:     { bucket: { capacity: 9999, refillRatePerMs: 1000 }, weight: 1 },
        LOW:      { bucket: { capacity: 9999, refillRatePerMs: 1000 }, weight: 1 },
      },
      t0
    );

    // Enqueue 4 NORMAL tasks but the bucket only has 2 tokens.
    for (let i = 0; i < 4; i++) s.enqueue(makeTask(`n${i}`, "x", "NORMAL"));

    const batch = s.dispatchBatch(4, t0);
    // Only 2 could be dispatched (token limit).
    expect(batch).toHaveLength(2);
    expect(s.totalPending()).toBe(2); // 2 still waiting
  });

  it("allows dispatch again after token bucket refills", () => {
    const t0 = 1_000_000;
    const s = new PriorityTaskScheduler<string>(
      {
        NORMAL: { bucket: { capacity: 2, refillRatePerMs: 1 }, weight: 1 }, // 1 token/ms
        CRITICAL: { bucket: { capacity: 9999, refillRatePerMs: 1000 }, weight: 1 },
        HIGH:     { bucket: { capacity: 9999, refillRatePerMs: 1000 }, weight: 1 },
        LOW:      { bucket: { capacity: 9999, refillRatePerMs: 1000 }, weight: 1 },
      },
      t0
    );

    for (let i = 0; i < 4; i++) s.enqueue(makeTask(`n${i}`, "x", "NORMAL"));

    // Two dispatched at t0 (full bucket).
    const first = s.dispatchBatch(4, t0);
    expect(first).toHaveLength(2);

    // After 3 ms the bucket has refilled 3 tokens (capped at 2 = capacity).
    const second = s.dispatchBatch(4, t0 + 3);
    expect(second).toHaveLength(2); // the remaining 2 tasks
    expect(s.totalPending()).toBe(0);
  });
});

// ─── PriorityTaskScheduler — metrics ─────────────────────────────────────────

describe("PriorityTaskScheduler — metrics", () => {
  it("tracks dispatched counts per priority", () => {
    const s = unlimitedScheduler<string>();
    s.enqueue(makeTask("c1", "x", "CRITICAL"));
    s.enqueue(makeTask("h1", "x", "HIGH"));
    s.enqueue(makeTask("n1", "x", "NORMAL"));
    s.dispatchBatch(3);

    const m = s.metrics();
    expect(m.dispatched.CRITICAL).toBe(1);
    expect(m.dispatched.HIGH).toBe(1);
    expect(m.dispatched.NORMAL).toBe(1);
    expect(m.dispatched.LOW).toBe(0);
  });

  it("tracks throttled counts when tokens exhausted", () => {
    const t0 = 2_000_000;
    const s = new PriorityTaskScheduler<string>(
      {
        // LOW has 0 capacity → always throttled.
        LOW: { bucket: { capacity: 0, refillRatePerMs: 0 }, weight: 1 },
        CRITICAL: { bucket: { capacity: 9999, refillRatePerMs: 1000 }, weight: 1 },
        HIGH:     { bucket: { capacity: 9999, refillRatePerMs: 1000 }, weight: 1 },
        NORMAL:   { bucket: { capacity: 9999, refillRatePerMs: 1000 }, weight: 1 },
      },
      t0
    );

    s.enqueue(makeTask("l1", "x", "LOW"));
    s.dispatch(t0); // LOW is throttled; nothing dispatched

    const m = s.metrics();
    expect(m.throttled.LOW).toBeGreaterThanOrEqual(1);
    expect(m.queueDepths.LOW).toBe(1);
  });
});
