import { describe, it, expect, vi, beforeEach } from "vitest";
import { DelayedTaskScheduler } from "../src/delayedScheduler";
import { Task } from "../src/types";

describe("DelayedTaskScheduler", () => {
  let virtualNow: number;
  let scheduler: DelayedTaskScheduler;

  const createTask = (id: string, payload: any = {}): Task => ({
    id,
    payload,
    retries: 0,
    maxRetries: 3,
  });

  beforeEach(() => {
    virtualNow = 1_000_000;
    scheduler = new DelayedTaskScheduler({
      now: () => virtualNow,
    });
  });

  it("schedules tasks and updates size", () => {
    expect(scheduler.size).toBe(0);
    const task = createTask("t1");
    const entry = scheduler.schedule(task, 500);

    expect(scheduler.size).toBe(1);
    expect(entry.executeAt).toBe(1_000_500);
    expect(entry.scheduledAt).toBe(1_000_000);
  });

  it("correctly orders tasks via min-heap regardless of insertion sequence", () => {
    scheduler.schedule(createTask("t-mid"), 300);
    scheduler.schedule(createTask("t-late"), 600);
    scheduler.schedule(createTask("t-early"), 100);

    expect(scheduler.size).toBe(3);
    const peek = scheduler.peekNextDue();
    expect(peek?.task.id).toBe("t-early");
    expect(peek?.executeAt).toBe(1_000_100);

    // advance clock to 1_000_350 -> should poll early and mid, but not late
    virtualNow = 1_000_350;
    const due = scheduler.pollDue();
    expect(due.map((t) => t.id)).toEqual(["t-early", "t-mid"]);
    expect(scheduler.size).toBe(1);

    // advance clock to 1_000_700 -> should poll late
    virtualNow = 1_000_700;
    const remaining = scheduler.pollDue();
    expect(remaining.map((t) => t.id)).toEqual(["t-late"]);
    expect(scheduler.size).toBe(0);
  });

  it("supports scheduleAt with Date objects and epoch timestamps", () => {
    const futureDate = new Date(1_000_800);
    scheduler.scheduleAt(createTask("t-date"), futureDate);
    scheduler.scheduleAt(createTask("t-epoch"), 1_000_400);

    expect(scheduler.peekNextDue()?.task.id).toBe("t-epoch");

    virtualNow = 1_000_500;
    const due = scheduler.pollDue();
    expect(due.length).toBe(1);
    expect(due[0].id).toBe("t-epoch");
  });

  it("calculates getTimeUntilNextDue and getDueCount", () => {
    expect(scheduler.getTimeUntilNextDue()).toBeNull();
    expect(scheduler.getDueCount()).toBe(0);

    scheduler.schedule(createTask("t1"), 200);
    scheduler.schedule(createTask("t2"), 500);

    expect(scheduler.getTimeUntilNextDue()).toBe(200);
    expect(scheduler.getDueCount()).toBe(0);

    virtualNow = 1_000_250;
    expect(scheduler.getTimeUntilNextDue()).toBe(0);
    expect(scheduler.getDueCount()).toBe(1);

    virtualNow = 1_000_550;
    expect(scheduler.getDueCount()).toBe(2);
  });

  it("respects maxBatchSize when polling due tasks", () => {
    scheduler.schedule(createTask("t1"), 100);
    scheduler.schedule(createTask("t2"), 100);
    scheduler.schedule(createTask("t3"), 100);

    virtualNow = 1_000_200;
    expect(scheduler.getDueCount()).toBe(3);

    const batch1 = scheduler.pollDue(virtualNow, 2);
    expect(batch1.length).toBe(2);
    expect(scheduler.size).toBe(1);

    const batch2 = scheduler.pollDue(virtualNow, 2);
    expect(batch2.length).toBe(1);
    expect(scheduler.size).toBe(0);
  });

  it("cancels tasks accurately and restores heap balance", () => {
    scheduler.schedule(createTask("t1"), 100);
    scheduler.schedule(createTask("t2"), 200);
    scheduler.schedule(createTask("t3"), 300);
    scheduler.schedule(createTask("t4"), 400);

    // Cancel root
    expect(scheduler.cancel("t1")).toBe(true);
    expect(scheduler.size).toBe(3);
    expect(scheduler.peekNextDue()?.task.id).toBe("t2");

    // Cancel middle
    expect(scheduler.cancel("t3")).toBe(true);
    expect(scheduler.size).toBe(2);

    // Cancel nonexistent
    expect(scheduler.cancel("nonexistent")).toBe(false);

    // Cancel remaining
    expect(scheduler.cancel("t4")).toBe(true);
    expect(scheduler.cancel("t2")).toBe(true);
    expect(scheduler.size).toBe(0);
  });

  it("reschedules existing tasks", () => {
    scheduler.schedule(createTask("t1"), 500);
    expect(scheduler.peekNextDue()?.executeAt).toBe(1_000_500);

    // Reschedule earlier
    expect(scheduler.reschedule("t1", 100)).toBe(true);
    expect(scheduler.peekNextDue()?.executeAt).toBe(1_000_100);

    // Reschedule non-existent
    expect(scheduler.reschedule("unknown", 200)).toBe(false);
  });

  it("dispatches due tasks directly to target queue", () => {
    const targetQueue: { tasks: Task[]; enqueue: (t: Task) => void } = {
      tasks: [],
      enqueue(t) {
        this.tasks.push(t);
      },
    };

    scheduler.schedule(createTask("t1"), 100);
    scheduler.schedule(createTask("t2"), 200);
    scheduler.schedule(createTask("t3"), 500);

    virtualNow = 1_000_250;
    const dispatched = scheduler.dispatchDueToQueue(targetQueue);

    expect(dispatched).toBe(2);
    expect(targetQueue.tasks.map((t) => t.id)).toEqual(["t1", "t2"]);
    expect(scheduler.size).toBe(1);
  });

  it("clears all pending tasks", () => {
    scheduler.schedule(createTask("t1"), 100);
    scheduler.schedule(createTask("t2"), 200);
    expect(scheduler.size).toBe(2);

    scheduler.clear();
    expect(scheduler.size).toBe(0);
    expect(scheduler.peekNextDue()).toBeNull();
  });
});
