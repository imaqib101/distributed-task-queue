import { describe, it, expect } from "vitest";
import { TaskLeaseManager } from "../src/leaseManager";

describe("TaskLeaseManager", () => {
  it("acquires an exclusive lease with monotonic fencing tokens and blocks concurrent workers", () => {
    let clock = 1000;
    const manager = new TaskLeaseManager<{ job: string }>({
      defaultVisibilityTimeoutMs: 5000,
      now: () => clock,
    });

    const lease1 = manager.acquire("task-1", { job: "email" }, "worker-a");
    expect(lease1).not.toBeNull();
    expect(lease1!.taskId).toBe("task-1");
    expect(lease1!.workerId).toBe("worker-a");
    expect(lease1!.fencingToken).toBe(1);
    expect(lease1!.deliveryCount).toBe(1);
    expect(lease1!.expiresAt).toBe(6000);

    // Concurrent worker cannot acquire while lease is active
    clock = 3000;
    const blocked = manager.acquire("task-1", { job: "email" }, "worker-b");
    expect(blocked).toBeNull();

    // Different task gets next monotonic fencing token
    const lease2 = manager.acquire("task-2", { job: "sms" }, "worker-b");
    expect(lease2).not.toBeNull();
    expect(lease2!.fencingToken).toBe(2);
  });

  it("renews an active lease and enforces maxLeaseDurationMs hard cap", () => {
    let clock = 0;
    const manager = new TaskLeaseManager<string>({
      defaultVisibilityTimeoutMs: 1000,
      maxLeaseDurationMs: 2500,
      now: () => clock,
    });

    const lease = manager.acquire("task-1", "payload", "worker-a")!;
    expect(lease.expiresAt).toBe(1000);

    clock = 800;
    const r1 = manager.renew(lease.leaseId, lease.fencingToken, 1000);
    expect(r1.ok).toBe(true);
    expect(r1.lease!.expiresAt).toBe(1800);

    // Next renewal is capped at acquiredAt (0) + maxLeaseDurationMs (2500)
    clock = 1700;
    const r2 = manager.renew(lease.leaseId, lease.fencingToken, 1500);
    expect(r2.ok).toBe(true);
    expect(r2.lease!.expiresAt).toBe(2500);

    // Past hard cap, renewal is rejected
    clock = 2500;
    const r3 = manager.renew(lease.leaseId, lease.fencingToken, 500);
    expect(r3.ok).toBe(false);
    expect(r3.reason).toBe("LEASE_EXPIRED");
  });

  it("rejects stale fencing tokens after lease expiry and re-acquisition", () => {
    let clock = 1000;
    const manager = new TaskLeaseManager<string>({
      defaultVisibilityTimeoutMs: 2000,
      now: () => clock,
    });

    const staleLease = manager.acquire("task-1", "p1", "worker-slow")!;
    clock = 3500; // staleLease expired at 3000

    const freshLease = manager.acquire("task-1", "p1", "worker-fast")!;
    expect(freshLease.fencingToken).toBeGreaterThan(staleLease.fencingToken);
    expect(freshLease.deliveryCount).toBe(2);

    // Slow worker tries to ack/renew with old leaseId or old fencingToken
    const ackStale = manager.ack(staleLease.leaseId, staleLease.fencingToken);
    expect(ackStale.ok).toBe(false);
    expect(ackStale.reason).toBe("LEASE_NOT_FOUND");

    const ackWrongToken = manager.ack(freshLease.leaseId, staleLease.fencingToken);
    expect(ackWrongToken.ok).toBe(false);
    expect(ackWrongToken.reason).toBe("STALE_FENCING_TOKEN");

    // Fast worker with authoritative token succeeds
    const ackFresh = manager.ack(freshLease.leaseId, freshLease.fencingToken);
    expect(ackFresh.ok).toBe(true);
    expect(manager.getDeliveryCount("task-1")).toBe(0);
  });

  it("supports nack to immediately release a task while incrementing deliveryCount on next acquire", () => {
    let clock = 0;
    const manager = new TaskLeaseManager<string>({
      defaultVisibilityTimeoutMs: 5000,
      now: () => clock,
    });

    const l1 = manager.acquire("task-nack", "data", "worker-1")!;
    expect(l1.deliveryCount).toBe(1);

    clock = 500;
    const nackRes = manager.nack(l1.leaseId, l1.fencingToken);
    expect(nackRes.ok).toBe(true);
    expect(manager.getActiveLease("task-nack")).toBeUndefined();

    const l2 = manager.acquire("task-nack", "data", "worker-2")!;
    expect(l2.deliveryCount).toBe(2);
    expect(l2.fencingToken).toBeGreaterThan(l1.fencingToken);
  });

  it("reclaims expired leases and dead-letters tasks exceeding maxDeliveries", () => {
    let clock = 0;
    const manager = new TaskLeaseManager<string>({
      defaultVisibilityTimeoutMs: 1000,
      maxDeliveries: 2,
      now: () => clock,
    });

    // Task A: 1st delivery expires -> requeued
    manager.acquire("task-a", "pa", "w1");
    // Task B: 1st delivery expires -> requeued -> 2nd delivery expires -> dead-lettered
    manager.acquire("task-b", "pb", "w1");

    clock = 1500;
    const sweep1 = manager.reclaimExpired();
    expect(sweep1.requeued.map((x) => x.taskId)).toEqual(["task-a", "task-b"]);
    expect(sweep1.deadLettered).toEqual([]);

    // Re-acquire only task-b for its 2nd (max) delivery
    const b2 = manager.acquire("task-b", "pb", "w2")!;
    expect(b2.deliveryCount).toBe(2);

    clock = 3000;
    const sweep2 = manager.reclaimExpired();
    expect(sweep2.requeued).toEqual([]);
    expect(sweep2.deadLettered).toHaveLength(1);
    expect(sweep2.deadLettered[0]).toMatchObject({
      taskId: "task-b",
      deliveryCount: 2,
      previousWorkerId: "w2",
    });

    const metrics = manager.getMetrics();
    expect(metrics.activeLeases).toBe(0);
    expect(metrics.totalAcquired).toBe(3);
    expect(metrics.totalExpiredReclaimed).toBe(3);
    expect(metrics.totalDeadLettered).toBe(1);
  });

  it("validates workerId mismatch and invalid options", () => {
    const manager = new TaskLeaseManager<string>({ defaultVisibilityTimeoutMs: 1000 });
    const lease = manager.acquire("task-v", "p", "worker-owner")!;

    const mismatch = manager.validateFencingToken(
      lease.leaseId,
      lease.fencingToken,
      "worker-impostor"
    );
    expect(mismatch.ok).toBe(false);
    expect(mismatch.reason).toBe("WORKER_MISMATCH");

    expect(() => new TaskLeaseManager({ defaultVisibilityTimeoutMs: 0 })).toThrow();
    expect(() => new TaskLeaseManager({ maxDeliveries: 0 })).toThrow();
  });
});
