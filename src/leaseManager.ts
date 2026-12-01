export interface LeaseManagerOptions {
  /** Default visibility timeout in milliseconds before an un-acked lease expires. */
  defaultVisibilityTimeoutMs?: number;
  /** Maximum number of times a task can be leased/reclaimed before being dead-lettered. */
  maxDeliveries?: number;
  /** Maximum total lease lifetime in ms (prevents infinite heartbeat renewal). Optional. */
  maxLeaseDurationMs?: number;
  /** Injectable clock for deterministic testing. Defaults to Date.now. */
  now?: () => number;
}

export interface TaskLease<T = unknown> {
  leaseId: string;
  taskId: string;
  payload: T;
  workerId: string;
  fencingToken: number;
  deliveryCount: number;
  acquiredAt: number;
  expiresAt: number;
  lastRenewedAt: number;
}

export type LeaseRejectionReason =
  | "LEASE_NOT_FOUND"
  | "LEASE_EXPIRED"
  | "STALE_FENCING_TOKEN"
  | "WORKER_MISMATCH";

export interface LeaseOperationResult {
  ok: boolean;
  reason?: LeaseRejectionReason;
  lease?: TaskLease<unknown>;
}

export interface ReclaimResult<T = unknown> {
  requeued: Array<{ taskId: string; payload: T; deliveryCount: number; previousWorkerId: string }>;
  deadLettered: Array<{ taskId: string; payload: T; deliveryCount: number; previousWorkerId: string }>;
}

export interface LeaseManagerMetrics {
  activeLeases: number;
  totalAcquired: number;
  totalAcked: number;
  totalNacked: number;
  totalRenewed: number;
  totalExpiredReclaimed: number;
  totalDeadLettered: number;
  totalStaleRejections: number;
}

/**
 * Distributed Task Lease & Visibility Timeout Manager with monotonic fencing tokens.
 *
 * Guarantees at-most-one active lease per taskId at any point in time, supports
 * worker heartbeats (lease renewal), rejects stale fencing tokens from slow/partitioned
 * workers, and reclaims expired leases up to `maxDeliveries`.
 */
export class TaskLeaseManager<T = unknown> {
  private readonly defaultVisibilityTimeoutMs: number;
  private readonly maxDeliveries: number;
  private readonly maxLeaseDurationMs?: number;
  private readonly now: () => number;

  private fencingCounter = 0;
  private leaseSeq = 0;

  private readonly activeByLeaseId = new Map<string, TaskLease<T>>();
  private readonly leaseIdByTaskId = new Map<string, string>();
  private readonly deliveryCounts = new Map<string, number>();

  private totalAcquired = 0;
  private totalAcked = 0;
  private totalNacked = 0;
  private totalRenewed = 0;
  private totalExpiredReclaimed = 0;
  private totalDeadLettered = 0;
  private totalStaleRejections = 0;

  constructor(options: LeaseManagerOptions = {}) {
    const visibility = options.defaultVisibilityTimeoutMs ?? 30_000;
    const maxDeliveries = options.maxDeliveries ?? 5;

    if (visibility <= 0 || !Number.isFinite(visibility)) {
      throw new Error("defaultVisibilityTimeoutMs must be a positive finite number");
    }
    if (maxDeliveries < 1 || !Number.isInteger(maxDeliveries)) {
      throw new Error("maxDeliveries must be a positive integer");
    }
    if (
      options.maxLeaseDurationMs !== undefined &&
      (options.maxLeaseDurationMs <= 0 || !Number.isFinite(options.maxLeaseDurationMs))
    ) {
      throw new Error("maxLeaseDurationMs must be a positive finite number");
    }

    this.defaultVisibilityTimeoutMs = visibility;
    this.maxDeliveries = maxDeliveries;
    this.maxLeaseDurationMs = options.maxLeaseDurationMs;
    this.now = options.now ?? (() => Date.now());
  }

  /**
   * Attempts to acquire an exclusive lease for `taskId`.
   * Returns `null` if the task already has a non-expired active lease.
   * If a prior lease for `taskId` has expired, it is reclaimed first.
   */
  acquire(
    taskId: string,
    payload: T,
    workerId: string,
    visibilityTimeoutMs?: number
  ): TaskLease<T> | null {
    if (!taskId) throw new Error("taskId is required");
    if (!workerId) throw new Error("workerId is required");

    const ttl = visibilityTimeoutMs ?? this.defaultVisibilityTimeoutMs;
    if (ttl <= 0 || !Number.isFinite(ttl)) {
      throw new Error("visibilityTimeoutMs must be a positive finite number");
    }

    const currentTime = this.now();
    const existingLeaseId = this.leaseIdByTaskId.get(taskId);

    if (existingLeaseId) {
      const existing = this.activeByLeaseId.get(existingLeaseId);
      if (existing && existing.expiresAt > currentTime) {
        return null;
      }
      // Prior lease expired — clean it up before issuing a new lease
      this.activeByLeaseId.delete(existingLeaseId);
      this.leaseIdByTaskId.delete(taskId);
      this.totalExpiredReclaimed++;
    }

    const nextDelivery = (this.deliveryCounts.get(taskId) ?? 0) + 1;
    if (nextDelivery > this.maxDeliveries) {
      return null;
    }

    this.deliveryCounts.set(taskId, nextDelivery);
    this.fencingCounter++;
    this.leaseSeq++;

    const lease: TaskLease<T> = {
      leaseId: `lease_${this.leaseSeq}_${this.fencingCounter}`,
      taskId,
      payload,
      workerId,
      fencingToken: this.fencingCounter,
      deliveryCount: nextDelivery,
      acquiredAt: currentTime,
      expiresAt: currentTime + ttl,
      lastRenewedAt: currentTime,
    };

    this.activeByLeaseId.set(lease.leaseId, lease);
    this.leaseIdByTaskId.set(taskId, lease.leaseId);
    this.totalAcquired++;

    return { ...lease };
  }

  /**
   * Extends the visibility timeout for an active lease (worker heartbeat).
   */
  renew(
    leaseId: string,
    fencingToken: number,
    extensionMs?: number
  ): LeaseOperationResult {
    const ttl = extensionMs ?? this.defaultVisibilityTimeoutMs;
    if (ttl <= 0 || !Number.isFinite(ttl)) {
      throw new Error("extensionMs must be a positive finite number");
    }

    const lease = this.activeByLeaseId.get(leaseId);
    if (!lease) {
      this.totalStaleRejections++;
      return { ok: false, reason: "LEASE_NOT_FOUND" };
    }

    if (lease.fencingToken !== fencingToken) {
      this.totalStaleRejections++;
      return { ok: false, reason: "STALE_FENCING_TOKEN" };
    }

    const currentTime = this.now();
    if (lease.expiresAt <= currentTime) {
      this.totalStaleRejections++;
      return { ok: false, reason: "LEASE_EXPIRED" };
    }

    let nextExpiresAt = currentTime + ttl;
    if (this.maxLeaseDurationMs !== undefined) {
      const hardCap = lease.acquiredAt + this.maxLeaseDurationMs;
      if (currentTime >= hardCap) {
        this.totalStaleRejections++;
        return { ok: false, reason: "LEASE_EXPIRED" };
      }
      nextExpiresAt = Math.min(nextExpiresAt, hardCap);
    }

    lease.expiresAt = nextExpiresAt;
    lease.lastRenewedAt = currentTime;
    this.totalRenewed++;

    return { ok: true, lease: { ...lease } };
  }

  /**
   * Validates whether a worker's lease + fencingToken is currently authoritative.
   */
  validateFencingToken(leaseId: string, fencingToken: number, workerId?: string): LeaseOperationResult {
    const lease = this.activeByLeaseId.get(leaseId);
    if (!lease) {
      this.totalStaleRejections++;
      return { ok: false, reason: "LEASE_NOT_FOUND" };
    }
    if (lease.fencingToken !== fencingToken) {
      this.totalStaleRejections++;
      return { ok: false, reason: "STALE_FENCING_TOKEN" };
    }
    if (workerId !== undefined && lease.workerId !== workerId) {
      this.totalStaleRejections++;
      return { ok: false, reason: "WORKER_MISMATCH" };
    }
    if (lease.expiresAt <= this.now()) {
      this.totalStaleRejections++;
      return { ok: false, reason: "LEASE_EXPIRED" };
    }
    return { ok: true, lease: { ...lease } };
  }

  /**
   * Acknowledges successful task completion and permanently clears the task's delivery state.
   */
  ack(leaseId: string, fencingToken: number): LeaseOperationResult {
    const check = this.validateFencingToken(leaseId, fencingToken);
    if (!check.ok) {
      return check;
    }

    const lease = this.activeByLeaseId.get(leaseId)!;
    this.activeByLeaseId.delete(leaseId);
    this.leaseIdByTaskId.delete(lease.taskId);
    this.deliveryCounts.delete(lease.taskId);
    this.totalAcked++;

    return { ok: true, lease: { ...lease } };
  }

  /**
   * Negative-acknowledges a task (worker failed/aborted), releasing the lease immediately
   * so another worker can pick it up.
   */
  nack(leaseId: string, fencingToken: number): LeaseOperationResult {
    const check = this.validateFencingToken(leaseId, fencingToken);
    if (!check.ok) {
      return check;
    }

    const lease = this.activeByLeaseId.get(leaseId)!;
    this.activeByLeaseId.delete(leaseId);
    this.leaseIdByTaskId.delete(lease.taskId);
    this.totalNacked++;

    return { ok: true, lease: { ...lease } };
  }

  /**
   * Sweeps all active leases and reclaims any whose visibility timeout has elapsed.
   * Tasks that have reached `maxDeliveries` are returned in `deadLettered` and
   * cleared from delivery tracking; others are returned in `requeued`.
   */
  reclaimExpired(): ReclaimResult<T> {
    const currentTime = this.now();
    const requeued: ReclaimResult<T>["requeued"] = [];
    const deadLettered: ReclaimResult<T>["deadLettered"] = [];

    for (const [leaseId, lease] of this.activeByLeaseId.entries()) {
      if (lease.expiresAt <= currentTime) {
        this.activeByLeaseId.delete(leaseId);
        this.leaseIdByTaskId.delete(lease.taskId);
        this.totalExpiredReclaimed++;

        const entry = {
          taskId: lease.taskId,
          payload: lease.payload,
          deliveryCount: lease.deliveryCount,
          previousWorkerId: lease.workerId,
        };

        if (lease.deliveryCount >= this.maxDeliveries) {
          this.deliveryCounts.delete(lease.taskId);
          this.totalDeadLettered++;
          deadLettered.push(entry);
        } else {
          requeued.push(entry);
        }
      }
    }

    return { requeued, deadLettered };
  }

  getActiveLease(taskId: string): TaskLease<T> | undefined {
    const leaseId = this.leaseIdByTaskId.get(taskId);
    if (!leaseId) return undefined;
    const lease = this.activeByLeaseId.get(leaseId);
    if (!lease || lease.expiresAt <= this.now()) return undefined;
    return { ...lease };
  }

  getDeliveryCount(taskId: string): number {
    return this.deliveryCounts.get(taskId) ?? 0;
  }

  getMetrics(): LeaseManagerMetrics {
    const currentTime = this.now();
    let activeLeases = 0;
    for (const lease of this.activeByLeaseId.values()) {
      if (lease.expiresAt > currentTime) {
        activeLeases++;
      }
    }

    return {
      activeLeases,
      totalAcquired: this.totalAcquired,
      totalAcked: this.totalAcked,
      totalNacked: this.totalNacked,
      totalRenewed: this.totalRenewed,
      totalExpiredReclaimed: this.totalExpiredReclaimed,
      totalDeadLettered: this.totalDeadLettered,
      totalStaleRejections: this.totalStaleRejections,
    };
  }
}
