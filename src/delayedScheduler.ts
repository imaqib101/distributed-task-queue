/**
 * DelayedTaskScheduler — In-memory min-heap scheduler for delayed / deferred task execution.
 *
 * Implements timed task dispatch similar to Redis ZSET-backed delayed queues (e.g. BullMQ delayed jobs,
 * Celery countdown/ETA), using a binary min-heap ordered by `executeAt` timestamp for O(log N) scheduling
 * and O(1) next-due inspection.
 */

import type { Task } from "./types";

export interface ScheduledEntry<T = any> {
  task: Task<T>;
  executeAt: number;
  scheduledAt: number;
}

export interface DelayedSchedulerOptions {
  /** Default clock provider for deterministic testing (defaults to Date.now). */
  now?: () => number;
}

export class DelayedTaskScheduler<T = any> {
  private heap: ScheduledEntry<T>[] = [];
  private taskIndex = new Map<string, number>(); // taskId -> heap index
  private readonly getNow: () => number;

  constructor(options: DelayedSchedulerOptions = {}) {
    this.getNow = options.now ?? (() => Date.now());
  }

  /**
   * Total number of scheduled tasks currently pending execution.
   */
  get size(): number {
    return this.heap.length;
  }

  /**
   * Schedules a task to execute after a specified delay in milliseconds.
   */
  schedule(task: Task<T>, delayMs: number): ScheduledEntry<T> {
    const now = this.getNow();
    const executeAt = now + Math.max(0, delayMs);
    return this.scheduleAt(task, executeAt);
  }

  /**
   * Schedules a task to execute at a specific absolute timestamp (epoch ms or Date).
   */
  scheduleAt(task: Task<T>, timestamp: number | Date): ScheduledEntry<T> {
    const executeAt = timestamp instanceof Date ? timestamp.getTime() : timestamp;
    const now = this.getNow();

    // If task ID already exists in schedule, update/reschedule it
    if (this.taskIndex.has(task.id)) {
      this.cancel(task.id);
    }

    const entry: ScheduledEntry<T> = {
      task,
      executeAt,
      scheduledAt: now,
    };

    this.heap.push(entry);
    const index = this.heap.length - 1;
    this.taskIndex.set(task.id, index);
    this.bubbleUp(index);

    return entry;
  }

  /**
   * Inspects the next task scheduled to execute without removing it.
   * Returns null if no tasks are scheduled.
   */
  peekNextDue(): ScheduledEntry<T> | null {
    return this.heap.length > 0 ? { ...this.heap[0] } : null;
  }

  /**
   * Returns milliseconds remaining until the earliest scheduled task is due.
   * Returns 0 if already due, or null if no tasks are scheduled.
   */
  getTimeUntilNextDue(currentNow?: number): number | null {
    if (this.heap.length === 0) return null;
    const now = currentNow ?? this.getNow();
    const diff = this.heap[0].executeAt - now;
    return Math.max(0, diff);
  }

  /**
   * Returns the count of scheduled tasks currently ready to run (executeAt <= now).
   */
  getDueCount(currentNow?: number): number {
    const now = currentNow ?? this.getNow();
    let count = 0;
    for (const entry of this.heap) {
      if (entry.executeAt <= now) {
        count++;
      }
    }
    return count;
  }

  /**
   * Extracts and returns all tasks whose execution timestamp is due (executeAt <= now),
   * ordered by earliest executeAt first.
   *
   * @param currentNow Optional override timestamp for evaluation (defaults to now).
   * @param maxBatchSize Optional cap on number of tasks to pop.
   */
  pollDue(currentNow?: number, maxBatchSize?: number): Task<T>[] {
    const now = currentNow ?? this.getNow();
    const limit = maxBatchSize !== undefined && maxBatchSize > 0 ? maxBatchSize : Infinity;
    const dueTasks: Task<T>[] = [];

    while (this.heap.length > 0 && dueTasks.length < limit) {
      if (this.heap[0].executeAt > now) {
        break;
      }
      const entry = this.popMin();
      if (entry) {
        dueTasks.push(entry.task);
      }
    }

    return dueTasks;
  }

  /**
   * Drains all currently due tasks directly into a destination queue (such as TaskQueue).
   * Returns the number of tasks dispatched.
   */
  dispatchDueToQueue(
    targetQueue: { enqueue: (task: Task<T>) => void },
    currentNow?: number,
    maxBatchSize?: number
  ): number {
    const due = this.pollDue(currentNow, maxBatchSize);
    for (const task of due) {
      targetQueue.enqueue(task);
    }
    return due.length;
  }

  /**
   * Cancels a scheduled task by ID.
   * Returns true if task was found and removed, false otherwise.
   */
  cancel(taskId: string): boolean {
    const index = this.taskIndex.get(taskId);
    if (index === undefined) return false;

    const lastIndex = this.heap.length - 1;
    if (index === lastIndex) {
      this.heap.pop();
      this.taskIndex.delete(taskId);
      return true;
    }

    this.swap(index, lastIndex);
    this.heap.pop();
    this.taskIndex.delete(taskId);

    // After swapping the last element into `index`, restore heap property
    const parentIndex = Math.floor((index - 1) / 2);
    if (index > 0 && this.heap[index].executeAt < this.heap[parentIndex].executeAt) {
      this.bubbleUp(index);
    } else {
      this.sinkDown(index);
    }

    return true;
  }

  /**
   * Reschedules an existing scheduled task to a new timestamp or relative delay.
   * Returns true if rescheduled, false if task was not found.
   */
  reschedule(taskId: string, newDelayOrTimestamp: number | Date): boolean {
    const index = this.taskIndex.get(taskId);
    if (index === undefined) return false;

    const task = this.heap[index].task;
    this.cancel(taskId);

    if (newDelayOrTimestamp instanceof Date) {
      this.scheduleAt(task, newDelayOrTimestamp);
    } else if (newDelayOrTimestamp > 1_000_000_000_000) {
      // Looks like epoch timestamp (post-2001 ms)
      this.scheduleAt(task, newDelayOrTimestamp);
    } else {
      this.schedule(task, newDelayOrTimestamp);
    }
    return true;
  }

  /**
   * Clears all scheduled tasks.
   */
  clear(): void {
    this.heap = [];
    this.taskIndex.clear();
  }

  // ── Binary Min-Heap Internal Helpers ─────────────────────────────────────

  private popMin(): ScheduledEntry<T> | null {
    if (this.heap.length === 0) return null;
    const root = this.heap[0];
    this.taskIndex.delete(root.task.id);

    const last = this.heap.pop()!;
    if (this.heap.length > 0) {
      this.heap[0] = last;
      this.taskIndex.set(last.task.id, 0);
      this.sinkDown(0);
    }

    return root;
  }

  private bubbleUp(index: number): void {
    while (index > 0) {
      const parentIndex = Math.floor((index - 1) / 2);
      if (this.heap[index].executeAt < this.heap[parentIndex].executeAt) {
        this.swap(index, parentIndex);
        index = parentIndex;
      } else {
        break;
      }
    }
  }

  private sinkDown(index: number): void {
    const length = this.heap.length;
    while (true) {
      const leftChild = 2 * index + 1;
      const rightChild = 2 * index + 2;
      let smallest = index;

      if (
        leftChild < length &&
        this.heap[leftChild].executeAt < this.heap[smallest].executeAt
      ) {
        smallest = leftChild;
      }

      if (
        rightChild < length &&
        this.heap[rightChild].executeAt < this.heap[smallest].executeAt
      ) {
        smallest = rightChild;
      }

      if (smallest !== index) {
        this.swap(index, smallest);
        index = smallest;
      } else {
        break;
      }
    }
  }

  private swap(i: number, j: number): void {
    const temp = this.heap[i];
    this.heap[i] = this.heap[j];
    this.heap[j] = temp;
    this.taskIndex.set(this.heap[i].task.id, i);
    this.taskIndex.set(this.heap[j].task.id, j);
  }
}
