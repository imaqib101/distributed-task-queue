import { createHash } from "node:crypto";

export type IdempotencyStatus = "IN_FLIGHT" | "COMPLETED" | "FAILED";

export type DuplicateCompletedBehavior = "return_cached" | "reject";

export interface IdempotencyGuardOptions {
  /** Time-to-live in ms for completed entries (default: 60_000) */
  ttlMs?: number;
  /** Time-to-live in ms for failed entries; 0 means do not cache failures (default: 0) */
  failureTtlMs?: number;
  /** Maximum number of entries retained before LRU eviction (default: 10_000) */
  maxEntries?: number;
  /** Coalesce concurrent in-flight executions sharing the same key (default: true) */
  coalesceInFlight?: boolean;
  /** Behavior when a completed key is seen again before TTL expiry (default: "return_cached") */
  onDuplicateCompleted?: DuplicateCompletedBehavior;
  /** Optional periodic sweep interval in ms; 0 disables background timer (default: 0) */
  sweepIntervalMs?: number;
  /** Injectable clock for deterministic testing (default: Date.now) */
  now?: () => number;
}

export interface IdempotencyRecord<T = unknown> {
  key: string;
  status: IdempotencyStatus;
  fingerprint?: string;
  result?: T;
  error?: string;
  createdAt: number;
  expiresAt: number;
}

export interface IdempotencyExecutionResult<T> {
  value: T;
  deduplicated: boolean;
  source: "executed" | "coalesced" | "cached";
}

export interface IdempotencyMetrics {
  totalRequests: number;
  misses: number;
  cacheHits: number;
  inFlightCoalesced: number;
  rejectedDuplicates: number;
  payloadMismatches: number;
  evictedExpired: number;
  evictedCapacity: number;
  activeEntries: number;
}

export class DuplicateTaskError extends Error {
  readonly key: string;
  readonly status: IdempotencyStatus;

  constructor(key: string, status: IdempotencyStatus) {
    super(`Duplicate task detected for idempotency key "${key}" (status: ${status})`);
    this.name = "DuplicateTaskError";
    this.key = key;
    this.status = status;
  }
}

export class IdempotencyPayloadMismatchError extends Error {
  readonly key: string;

  constructor(key: string) {
    super(`Idempotency key "${key}" was reused with a different payload`);
    this.name = "IdempotencyPayloadMismatchError";
    this.key = key;
  }
}

interface InternalEntry<T = unknown> {
  record: IdempotencyRecord<T>;
  inFlightPromise?: Promise<T>;
}

/**
 * Deterministic canonical JSON serializer so object key order does not
 * cause false-positive payload mismatches.
 */
function canonicalStringify(value: unknown): string {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonicalStringify(item)).join(",")}]`;
  }
  const obj = value as Record<string, unknown>;
  const keys = Object.keys(obj).sort();
  const parts: string[] = [];
  for (const k of keys) {
    if (obj[k] !== undefined) {
      parts.push(`${JSON.stringify(k)}:${canonicalStringify(obj[k])}`);
    }
  }
  return `{${parts.join(",")}}`;
}

function computeFingerprint(payload: unknown): string {
  const serialized = canonicalStringify(payload);
  return createHash("sha256").update(serialized).digest("hex");
}

/**
 * Idempotency Guard & Task Deduplicator for distributed task queues.
 *
 * Prevents duplicate execution under at-least-once delivery, webhook retries,
 * or concurrent duplicate submissions:
 * - Coalesces concurrent IN_FLIGHT executions for the same key.
 * - Caches COMPLETED results up to `ttlMs` (or rejects with DuplicateTaskError).
 * - Verifies payload fingerprints when `payload` is provided.
 * - Bounds memory via LRU eviction (`maxEntries`) and TTL sweeping.
 */
export class IdempotencyGuard {
  private readonly ttlMs: number;
  private readonly failureTtlMs: number;
  private readonly maxEntries: number;
  private readonly coalesceInFlight: boolean;
  private readonly onDuplicateCompleted: DuplicateCompletedBehavior;
  private readonly now: () => number;

  private readonly entries = new Map<string, InternalEntry>();
  private sweepTimer: ReturnType<typeof setInterval> | null = null;

  private totalRequests = 0;
  private misses = 0;
  private cacheHits = 0;
  private inFlightCoalesced = 0;
  private rejectedDuplicates = 0;
  private payloadMismatches = 0;
  private evictedExpired = 0;
  private evictedCapacity = 0;

  constructor(options: IdempotencyGuardOptions = {}) {
    this.ttlMs = options.ttlMs ?? 60_000;
    this.failureTtlMs = options.failureTtlMs ?? 0;
    this.maxEntries = options.maxEntries ?? 10_000;
    this.coalesceInFlight = options.coalesceInFlight ?? true;
    this.onDuplicateCompleted = options.onDuplicateCompleted ?? "return_cached";
    this.now = options.now ?? (() => Date.now());

    if (this.ttlMs < 0) {
      throw new RangeError("ttlMs must be non-negative");
    }
    if (this.failureTtlMs < 0) {
      throw new RangeError("failureTtlMs must be non-negative");
    }
    if (this.maxEntries < 1) {
      throw new RangeError("maxEntries must be at least 1");
    }

    const sweepIntervalMs = options.sweepIntervalMs ?? 0;
    if (sweepIntervalMs > 0) {
      this.sweepTimer = setInterval(() => {
        this.sweep();
      }, sweepIntervalMs);
      if (typeof this.sweepTimer.unref === "function") {
        this.sweepTimer.unref();
      }
    }
  }

  /**
   * Execute `fn` guarded by `key`, returning the result directly.
   */
  async execute<T>(
    key: string,
    fn: () => Promise<T>,
    payload?: unknown
  ): Promise<T> {
    const res = await this.executeWithMeta(key, fn, payload);
    return res.value;
  }

  /**
   * Execute `fn` guarded by `key`, returning the result along with deduplication metadata.
   */
  async executeWithMeta<T>(
    key: string,
    fn: () => Promise<T>,
    payload?: unknown
  ): Promise<IdempotencyExecutionResult<T>> {
    if (!key) {
      throw new Error("Idempotency key must be a non-empty string");
    }

    this.totalRequests++;
    const currentTime = this.now();
    const fingerprint = payload !== undefined ? computeFingerprint(payload) : undefined;

    const existing = this.entries.get(key);
    if (existing) {
      // Check expiry for settled entries
      if (
        existing.record.status !== "IN_FLIGHT" &&
        currentTime >= existing.record.expiresAt
      ) {
        this.entries.delete(key);
        this.evictedExpired++;
      } else {
        // Refresh LRU position
        this.entries.delete(key);
        this.entries.set(key, existing);

        if (
          fingerprint !== undefined &&
          existing.record.fingerprint !== undefined &&
          existing.record.fingerprint !== fingerprint
        ) {
          this.payloadMismatches++;
          throw new IdempotencyPayloadMismatchError(key);
        }

        if (existing.record.status === "IN_FLIGHT" && existing.inFlightPromise) {
          if (!this.coalesceInFlight) {
            this.rejectedDuplicates++;
            throw new DuplicateTaskError(key, "IN_FLIGHT");
          }
          this.inFlightCoalesced++;
          const value = await (existing.inFlightPromise as Promise<T>);
          return { value, deduplicated: true, source: "coalesced" };
        }

        if (existing.record.status === "COMPLETED") {
          if (this.onDuplicateCompleted === "reject") {
            this.rejectedDuplicates++;
            throw new DuplicateTaskError(key, "COMPLETED");
          }
          this.cacheHits++;
          return {
            value: existing.record.result as T,
            deduplicated: true,
            source: "cached",
          };
        }

        if (existing.record.status === "FAILED") {
          this.cacheHits++;
          throw new Error(existing.record.error ?? "Previous execution failed");
        }
      }
    }

    // Cache miss — evict oldest settled entry if at capacity
    this.misses++;
    this.evictIfFull();

    const record: IdempotencyRecord<T> = {
      key,
      status: "IN_FLIGHT",
      fingerprint,
      createdAt: currentTime,
      expiresAt: Number.POSITIVE_INFINITY,
    };

    const executionPromise = (async () => {
      try {
        const result = await fn();
        const completedAt = this.now();
        record.status = "COMPLETED";
        record.result = result;
        record.expiresAt = completedAt + this.ttlMs;
        if (this.ttlMs === 0) {
          this.entries.delete(key);
        }
        return result;
      } catch (err) {
        const failedAt = this.now();
        const message = err instanceof Error ? err.message : String(err);
        if (this.failureTtlMs > 0) {
          record.status = "FAILED";
          record.error = message;
          record.expiresAt = failedAt + this.failureTtlMs;
        } else {
          this.entries.delete(key);
        }
        throw err;
      } finally {
        const currentEntry = this.entries.get(key);
        if (currentEntry) {
          currentEntry.inFlightPromise = undefined;
        }
      }
    })();

    this.entries.set(key, {
      record,
      inFlightPromise: executionPromise,
    });

    const value = await executionPromise;
    return { value, deduplicated: false, source: "executed" };
  }

  /**
   * Returns true if a non-expired entry exists for `key`.
   */
  has(key: string): boolean {
    const entry = this.entries.get(key);
    if (!entry) return false;
    if (
      entry.record.status !== "IN_FLIGHT" &&
      this.now() >= entry.record.expiresAt
    ) {
      this.entries.delete(key);
      this.evictedExpired++;
      return false;
    }
    return true;
  }

  /**
   * Returns a shallow copy of the stored record if present and unexpired.
   */
  getRecord(key: string): Readonly<IdempotencyRecord<unknown>> | undefined {
    if (!this.has(key)) return undefined;
    const entry = this.entries.get(key);
    return entry ? { ...entry.record } : undefined;
  }

  /**
   * Manually invalidate a key so the next call executes fresh.
   */
  invalidate(key: string): boolean {
    return this.entries.delete(key);
  }

  /**
   * Evict all expired settled entries. Returns the number of entries removed.
   */
  sweep(): number {
    const currentTime = this.now();
    let removed = 0;
    for (const [key, entry] of this.entries.entries()) {
      if (
        entry.record.status !== "IN_FLIGHT" &&
        currentTime >= entry.record.expiresAt
      ) {
        this.entries.delete(key);
        removed++;
        this.evictedExpired++;
      }
    }
    return removed;
  }

  /**
   * Clear all tracked entries (does not reset cumulative metrics).
   */
  clear(): void {
    this.entries.clear();
  }

  /**
   * Return cumulative deduplication & cache metrics.
   */
  getMetrics(): IdempotencyMetrics {
    return {
      totalRequests: this.totalRequests,
      misses: this.misses,
      cacheHits: this.cacheHits,
      inFlightCoalesced: this.inFlightCoalesced,
      rejectedDuplicates: this.rejectedDuplicates,
      payloadMismatches: this.payloadMismatches,
      evictedExpired: this.evictedExpired,
      evictedCapacity: this.evictedCapacity,
      activeEntries: this.entries.size,
    };
  }

  /**
   * Stop any background sweep timer and release resources.
   */
  dispose(): void {
    if (this.sweepTimer !== null) {
      clearInterval(this.sweepTimer);
      this.sweepTimer = null;
    }
  }

  private evictIfFull(): void {
    if (this.entries.size < this.maxEntries) return;
    // First try sweeping expired entries
    this.sweep();
    if (this.entries.size < this.maxEntries) return;

    // Evict oldest non-in-flight entry (Map preserves insertion/LRU order)
    for (const [k, entry] of this.entries.entries()) {
      if (entry.record.status !== "IN_FLIGHT") {
        this.entries.delete(k);
        this.evictedCapacity++;
        return;
      }
    }
  }
}
