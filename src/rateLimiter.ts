/**
 * TokenBucketRateLimiter — Per-key token bucket rate limiter for worker task dispatch.
 *
 * Supports burst capacity, continuous fractional token refill, per-key policy overrides,
 * idle bucket eviction, and deterministic clock injection for unit testing.
 */

export interface RateLimitPolicy {
  /** Maximum number of tokens in the bucket (burst capacity). */
  capacity: number;
  /** Number of tokens refilled per second. */
  refillRatePerSecond: number;
}

export interface RateLimiterOptions extends RateLimitPolicy {
  /**
   * Optional TTL in milliseconds after which an idle full bucket is evicted.
   * Defaults to 0 (no automatic eviction).
   */
  idleTtlMs?: number;
  /** Default clock provider for deterministic testing (defaults to Date.now). */
  now?: () => number;
}

export interface RateLimitResult {
  allowed: boolean;
  remaining: number;
  retryAfterMs: number;
  limit: number;
}

export interface RateLimitSnapshot {
  key: string;
  tokens: number;
  capacity: number;
  refillRatePerSecond: number;
}

export interface RateLimiterStats {
  activeBuckets: number;
  totalAllowed: number;
  totalRejected: number;
}

interface BucketState {
  tokens: number;
  lastRefillAt: number;
  lastAccessAt: number;
}

export class TokenBucketRateLimiter {
  private readonly defaultPolicy: RateLimitPolicy;
  private readonly idleTtlMs: number;
  private readonly getNow: () => number;

  private buckets = new Map<string, BucketState>();
  private keyPolicies = new Map<string, RateLimitPolicy>();

  private totalAllowed = 0;
  private totalRejected = 0;

  constructor(options: RateLimiterOptions) {
    if (options.capacity <= 0) {
      throw new RangeError("capacity must be greater than 0");
    }
    if (options.refillRatePerSecond <= 0) {
      throw new RangeError("refillRatePerSecond must be greater than 0");
    }

    this.defaultPolicy = {
      capacity: options.capacity,
      refillRatePerSecond: options.refillRatePerSecond,
    };
    this.idleTtlMs = Math.max(0, options.idleTtlMs ?? 0);
    this.getNow = options.now ?? (() => Date.now());
  }

  /**
   * Configure a custom rate limit policy for a specific key (e.g. tenant or queue).
   */
  setPolicy(key: string, policy: Partial<RateLimitPolicy>): void {
    const merged: RateLimitPolicy = {
      capacity: policy.capacity ?? this.defaultPolicy.capacity,
      refillRatePerSecond: policy.refillRatePerSecond ?? this.defaultPolicy.refillRatePerSecond,
    };
    if (merged.capacity <= 0) {
      throw new RangeError("capacity must be greater than 0");
    }
    if (merged.refillRatePerSecond <= 0) {
      throw new RangeError("refillRatePerSecond must be greater than 0");
    }

    this.keyPolicies.set(key, merged);
    const existing = this.buckets.get(key);
    if (existing && existing.tokens > merged.capacity) {
      existing.tokens = merged.capacity;
    }
  }

  /**
   * Attempt to consume `tokens` from the bucket for `key`.
   */
  tryConsume(key: string, tokens = 1): RateLimitResult {
    if (tokens <= 0) {
      throw new RangeError("tokens must be greater than 0");
    }

    const now = this.getNow();
    const policy = this.getPolicy(key);
    const bucket = this.getOrCreateRefilledBucket(key, policy, now);
    bucket.lastAccessAt = now;

    if (tokens > policy.capacity) {
      this.totalRejected += 1;
      const deficit = tokens - bucket.tokens;
      const retryAfterMs = Math.ceil((deficit / policy.refillRatePerSecond) * 1000);
      return {
        allowed: false,
        remaining: Math.floor(bucket.tokens),
        retryAfterMs,
        limit: policy.capacity,
      };
    }

    if (bucket.tokens >= tokens) {
      bucket.tokens -= tokens;
      this.totalAllowed += 1;
      return {
        allowed: true,
        remaining: Math.floor(bucket.tokens),
        retryAfterMs: 0,
        limit: policy.capacity,
      };
    }

    this.totalRejected += 1;
    const deficit = tokens - bucket.tokens;
    const retryAfterMs = Math.ceil((deficit / policy.refillRatePerSecond) * 1000);
    return {
      allowed: false,
      remaining: Math.floor(bucket.tokens),
      retryAfterMs,
      limit: policy.capacity,
    };
  }

  /**
   * Inspect the current token balance for `key` without consuming tokens.
   */
  peek(key: string): RateLimitSnapshot {
    const now = this.getNow();
    const policy = this.getPolicy(key);
    const existing = this.buckets.get(key);

    if (!existing) {
      return {
        key,
        tokens: policy.capacity,
        capacity: policy.capacity,
        refillRatePerSecond: policy.refillRatePerSecond,
      };
    }

    const elapsedMs = Math.max(0, now - existing.lastRefillAt);
    const refilled = (elapsedMs / 1000) * policy.refillRatePerSecond;
    const tokens = Math.min(policy.capacity, existing.tokens + refilled);

    return {
      key,
      tokens,
      capacity: policy.capacity,
      refillRatePerSecond: policy.refillRatePerSecond,
    };
  }

  /**
   * Evict buckets that have been idle longer than `idleTtlMs`.
   * Returns the number of evicted buckets.
   */
  pruneIdle(): number {
    if (this.idleTtlMs <= 0) {
      return 0;
    }

    const now = this.getNow();
    let evicted = 0;
    for (const [key, bucket] of this.buckets.entries()) {
      if (now - bucket.lastAccessAt >= this.idleTtlMs) {
        this.buckets.delete(key);
        evicted += 1;
      }
    }
    return evicted;
  }

  /**
   * Reset a single key's bucket or all buckets.
   */
  reset(key?: string): void {
    if (key !== undefined) {
      this.buckets.delete(key);
      return;
    }
    this.buckets.clear();
    this.totalAllowed = 0;
    this.totalRejected = 0;
  }

  /**
   * Return aggregate rate limiter telemetry.
   */
  getStats(): RateLimiterStats {
    return {
      activeBuckets: this.buckets.size,
      totalAllowed: this.totalAllowed,
      totalRejected: this.totalRejected,
    };
  }

  private getPolicy(key: string): RateLimitPolicy {
    return this.keyPolicies.get(key) ?? this.defaultPolicy;
  }

  private getOrCreateRefilledBucket(
    key: string,
    policy: RateLimitPolicy,
    now: number
  ): BucketState {
    let bucket = this.buckets.get(key);
    if (!bucket) {
      bucket = {
        tokens: policy.capacity,
        lastRefillAt: now,
        lastAccessAt: now,
      };
      this.buckets.set(key, bucket);
      return bucket;
    }

    const elapsedMs = Math.max(0, now - bucket.lastRefillAt);
    if (elapsedMs > 0) {
      const added = (elapsedMs / 1000) * policy.refillRatePerSecond;
      bucket.tokens = Math.min(policy.capacity, bucket.tokens + added);
      bucket.lastRefillAt = now;
    }

    return bucket;
  }
}
