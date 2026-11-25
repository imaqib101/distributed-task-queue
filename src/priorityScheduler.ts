/**
 * PriorityTaskScheduler — Fair, rate-limited scheduler across priority lanes
 *
 * Wraps a TaskQueue and adds two production-critical features on top of raw
 * priority ordering:
 *
 *   1. Per-priority token buckets — each lane has an independent refill rate
 *      (tokens/sec) so a CRITICAL flood cannot starve NORMAL or LOW tasks.
 *
 *   2. Weighted round-robin across lanes — when multiple lanes have both
 *      pending tasks AND available tokens, the scheduler interleaves them
 *      according to configurable weights, preventing complete starvation.
 *
 * Design notes
 * ─────────────
 * • No I/O. All state is in-process; the scheduler is synchronous and fully
 *   unit-testable without timers or real Redis.
 * • The token bucket refill is lazy: buckets are topped-up on every call to
 *   `canDispatch()` or `dispatch()`, based on elapsed wall-clock time.
 * • Weights default to 8:4:2:1 (CRITICAL:HIGH:NORMAL:LOW) — a common
 *   production starting point that still lets CRITICAL tasks dominate while
 *   guaranteeing low-priority progress.
 */

import type { Task, TaskPriority } from "./types";

// ── Token bucket ────────────────────────────────────────────────────────────

export interface TokenBucketConfig {
  /** Maximum tokens the bucket can hold (burst capacity). */
  capacity: number;
  /** Tokens added per millisecond (= refillRate / 1000 for tokens/sec). */
  refillRatePerMs: number;
}

export class TokenBucket {
  private tokens: number;
  private lastRefillAt: number;
  readonly capacity: number;
  readonly refillRatePerMs: number;

  constructor(config: TokenBucketConfig, nowMs: number = Date.now()) {
    this.capacity = config.capacity;
    this.refillRatePerMs = config.refillRatePerMs;
    this.tokens = config.capacity; // start full
    this.lastRefillAt = nowMs;
  }

  /** Refill based on elapsed time; returns current token count. */
  refill(nowMs: number = Date.now()): number {
    const elapsedMs = Math.max(0, nowMs - this.lastRefillAt);
    const newTokens = elapsedMs * this.refillRatePerMs;
    this.tokens = Math.min(this.capacity, this.tokens + newTokens);
    this.lastRefillAt = nowMs;
    return this.tokens;
  }

  /** Returns true and consumes one token if available; false otherwise. */
  tryConsume(nowMs: number = Date.now()): boolean {
    this.refill(nowMs);
    if (this.tokens >= 1) {
      this.tokens -= 1;
      return true;
    }
    return false;
  }

  /** Current token count (after lazy refill). */
  available(nowMs: number = Date.now()): number {
    return this.refill(nowMs);
  }

  /** Force-set token count (useful in tests). */
  setTokens(n: number): void {
    this.tokens = Math.min(n, this.capacity);
  }
}

// ── Scheduler config ────────────────────────────────────────────────────────

export interface PriorityLaneConfig {
  /** Token bucket parameters for this priority lane. */
  bucket: TokenBucketConfig;
  /**
   * Round-robin weight (positive integer). Higher = more dispatch slots in
   * each round. Defaults are 8 / 4 / 2 / 1.
   */
  weight?: number;
}

export type PrioritySchedulerConfig = Partial<
  Record<TaskPriority, PriorityLaneConfig>
>;

export interface SchedulerMetrics {
  dispatched: Record<TaskPriority, number>;
  throttled: Record<TaskPriority, number>;
  queueDepths: Record<TaskPriority, number>;
}

// ── Default configs ─────────────────────────────────────────────────────────

const DEFAULT_WEIGHTS: Record<TaskPriority, number> = {
  CRITICAL: 8,
  HIGH: 4,
  NORMAL: 2,
  LOW: 1,
};

const DEFAULT_BUCKET_CONFIGS: Record<TaskPriority, TokenBucketConfig> = {
  CRITICAL: { capacity: 100, refillRatePerMs: 0.1 },  // 100 tokens/sec
  HIGH:     { capacity: 60,  refillRatePerMs: 0.06 }, //  60 tokens/sec
  NORMAL:   { capacity: 30,  refillRatePerMs: 0.03 }, //  30 tokens/sec
  LOW:      { capacity: 10,  refillRatePerMs: 0.01 }, //  10 tokens/sec
};

// ── PriorityTaskScheduler ───────────────────────────────────────────────────

export class PriorityTaskScheduler<T = unknown> {
  private readonly queues: Map<TaskPriority, Task<T>[]>;
  private readonly buckets: Map<TaskPriority, TokenBucket>;
  private readonly weights: Record<TaskPriority, number>;
  private readonly priorities: TaskPriority[] = [
    "CRITICAL",
    "HIGH",
    "NORMAL",
    "LOW",
  ];

  // Round-robin state: remaining slots for the current round per priority.
  private rrSlots: Record<TaskPriority, number>;
  // Cursor: index into `priorities` array for the current RR position.
  private rrCursor: number = 0;

  // Metrics counters
  private _dispatched: Record<TaskPriority, number> = {
    CRITICAL: 0, HIGH: 0, NORMAL: 0, LOW: 0,
  };
  private _throttled: Record<TaskPriority, number> = {
    CRITICAL: 0, HIGH: 0, NORMAL: 0, LOW: 0,
  };

  constructor(config: PrioritySchedulerConfig = {}, nowMs?: number) {
    this.queues = new Map();
    this.buckets = new Map();
    this.weights = { ...DEFAULT_WEIGHTS };
    this.rrSlots = { CRITICAL: 0, HIGH: 0, NORMAL: 0, LOW: 0 };

    for (const p of this.priorities) {
      this.queues.set(p, []);
      const laneConfig = config[p];
      const bucketConfig = laneConfig?.bucket ?? DEFAULT_BUCKET_CONFIGS[p];
      this.buckets.set(p, new TokenBucket(bucketConfig, nowMs));
      if (laneConfig?.weight !== undefined) {
        this.weights[p] = laneConfig.weight;
      }
    }

    this.resetRound();
  }

  // ── Enqueue ────────────────────────────────────────────────────────────────

  enqueue(task: Task<T>): void {
    const priority: TaskPriority = task.priority ?? "NORMAL";
    task.priority = priority;
    task.enqueuedAt = task.enqueuedAt ?? Date.now();
    this.queues.get(priority)!.push(task);
  }

  enqueueBatch(tasks: Task<T>[]): void {
    for (const t of tasks) this.enqueue(t);
  }

  // ── Dispatch ───────────────────────────────────────────────────────────────

  /**
   * Attempt to dispatch (dequeue and return) the next task according to the
   * weighted round-robin policy and token availability.
   *
   * The algorithm:
   *   1. Walk the priority array starting at `rrCursor`.
   *   2. For the current lane, if it has tasks AND remaining RR slots, try
   *      its token bucket.
   *      • Token consumed → dispatch the task, advance cursor within the slot.
   *      • Throttled        → record, advance cursor to the next lane.
   *   3. If a lane is empty, skip it (don't consume its RR slot) and advance.
   *   4. When all lanes are exhausted in this round, reset and retry once.
   *      The retry allows newly-eligible lanes (non-empty, has tokens) to be
   *      served in a fresh round rather than requiring the caller to re-call.
   *
   * Returns null if all queues are empty OR all eligible lanes are throttled.
   */
  dispatch(nowMs: number = Date.now()): Task<T> | null {
    // At most 2 full passes (current round + one reset).
    for (let pass = 0; pass < 2; pass++) {
      // Walk through all priorities once per pass.
      for (let attempt = 0; attempt < this.priorities.length; attempt++) {
        const priority = this.priorities[this.rrCursor];
        const queue = this.queues.get(priority)!;

        if (queue.length === 0 || this.rrSlots[priority] <= 0) {
          // Lane is empty or its round slots are exhausted — advance cursor.
          this.rrCursor = (this.rrCursor + 1) % this.priorities.length;
          continue;
        }

        const bucket = this.buckets.get(priority)!;
        if (!bucket.tryConsume(nowMs)) {
          // Throttled — count it, move to next lane.
          this._throttled[priority]++;
          this.rrCursor = (this.rrCursor + 1) % this.priorities.length;
          continue;
        }

        // Dispatch!
        this.rrSlots[priority]--;
        const task = queue.shift()!;
        this._dispatched[priority]++;
        // If this lane's slots are now exhausted, advance cursor.
        if (this.rrSlots[priority] <= 0) {
          this.rrCursor = (this.rrCursor + 1) % this.priorities.length;
        }
        return task;
      }

      // Completed a full pass without dispatching — reset round and try again.
      this.resetRound();
    }

    return null;
  }

  /**
   * Drain as many tasks as possible right now (up to `limit`) without
   * blocking on throttled lanes.
   */
  dispatchBatch(limit: number, nowMs: number = Date.now()): Task<T>[] {
    const out: Task<T>[] = [];
    for (let i = 0; i < limit; i++) {
      const task = this.dispatch(nowMs);
      if (!task) break;
      out.push(task);
    }
    return out;
  }

  // ── Introspection ──────────────────────────────────────────────────────────

  /** Total tasks waiting across all lanes. */
  totalPending(): number {
    let total = 0;
    for (const q of this.queues.values()) total += q.length;
    return total;
  }

  /** Per-lane pending counts. */
  pendingByPriority(): Record<TaskPriority, number> {
    const result = {} as Record<TaskPriority, number>;
    for (const p of this.priorities) {
      result[p] = this.queues.get(p)!.length;
    }
    return result;
  }

  /** Token availability per lane. */
  tokensByPriority(nowMs: number = Date.now()): Record<TaskPriority, number> {
    const result = {} as Record<TaskPriority, number>;
    for (const p of this.priorities) {
      result[p] = this.buckets.get(p)!.available(nowMs);
    }
    return result;
  }

  metrics(): SchedulerMetrics {
    return {
      dispatched: { ...this._dispatched },
      throttled:  { ...this._throttled },
      queueDepths: this.pendingByPriority(),
    };
  }

  // ── Round-robin internals ──────────────────────────────────────────────────

  private resetRound(): void {
    for (const p of this.priorities) {
      this.rrSlots[p] = this.weights[p];
    }
    this.rrCursor = 0;
  }
}
