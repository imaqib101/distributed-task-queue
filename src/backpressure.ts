/**
 * BackpressureController — High/low watermark gate for queue depth protection.
 *
 * Tracks outstanding work units and opens/closes admission based on configurable
 * watermarks. Producers can await capacity before enqueueing; consumers release
 * pressure as work completes. Supports deterministic clock injection for tests.
 */

export type BackpressureState = "open" | "closed";

export interface BackpressureOptions {
  /**
   * Depth at/above which admission closes.
   * Must be >= lowWatermark and > 0.
   */
  highWatermark: number;

  /**
   * Depth at/below which a previously closed gate re-opens.
   * Defaults to Math.floor(highWatermark / 2).
   */
  lowWatermark?: number;

  /**
   * Maximum time waitForCapacity will block before rejecting.
   * Defaults to 0 (wait indefinitely).
   */
  waitTimeoutMs?: number;

  /** Optional clock provider for deterministic testing (defaults to Date.now). */
  now?: () => number;
}

export interface BackpressureStats {
  depth: number;
  highWatermark: number;
  lowWatermark: number;
  state: BackpressureState;
  totalAdmitted: number;
  totalReleased: number;
  totalRejected: number;
  waitingProducers: number;
}

interface Waiter {
  resolve: () => void;
  reject: (error: Error) => void;
  timer: ReturnType<typeof setTimeout> | null;
  createdAt: number;
}

export class BackpressureController {
  private readonly highWatermark: number;
  private readonly lowWatermark: number;
  private readonly waitTimeoutMs: number;
  private readonly getNow: () => number;

  private depth = 0;
  private state: BackpressureState = "open";
  private totalAdmitted = 0;
  private totalReleased = 0;
  private totalRejected = 0;
  private waiters: Waiter[] = [];

  constructor(options: BackpressureOptions) {
    if (!Number.isFinite(options.highWatermark) || options.highWatermark <= 0) {
      throw new RangeError("highWatermark must be a positive finite number");
    }

    const low =
      options.lowWatermark ?? Math.floor(options.highWatermark / 2);

    if (!Number.isFinite(low) || low < 0) {
      throw new RangeError("lowWatermark must be a non-negative finite number");
    }
    if (low > options.highWatermark) {
      throw new RangeError("lowWatermark must be <= highWatermark");
    }

    const waitTimeoutMs = options.waitTimeoutMs ?? 0;
    if (!Number.isFinite(waitTimeoutMs) || waitTimeoutMs < 0) {
      throw new RangeError("waitTimeoutMs must be a non-negative finite number");
    }

    this.highWatermark = options.highWatermark;
    this.lowWatermark = low;
    this.waitTimeoutMs = waitTimeoutMs;
    this.getNow = options.now ?? (() => Date.now());
  }

  /** Current outstanding work depth. */
  getDepth(): number {
    return this.depth;
  }

  /** Current admission state. */
  getState(): BackpressureState {
    return this.state;
  }

  /** True when producers may admit more work without waiting. */
  isOpen(): boolean {
    return this.state === "open";
  }

  /**
   * Attempt to admit `units` of work immediately.
   * Returns false (and increments rejected) when the gate is closed
   * or admitting would exceed the high watermark.
   */
  tryAdmit(units = 1): boolean {
    if (!Number.isFinite(units) || units <= 0) {
      throw new RangeError("units must be a positive finite number");
    }

    if (this.state === "closed" || this.depth + units > this.highWatermark) {
      this.totalRejected += 1;
      return false;
    }

    this.depth += units;
    this.totalAdmitted += 1;
    this.recomputeState();
    return true;
  }

  /**
   * Wait until capacity is available, then admit `units`.
   * Rejects with an Error when waitTimeoutMs elapses.
   */
  async waitForCapacity(units = 1): Promise<void> {
    if (!Number.isFinite(units) || units <= 0) {
      throw new RangeError("units must be a positive finite number");
    }

    if (this.tryAdmit(units)) {
      return;
    }

    // tryAdmit already counted a rejection for the failed attempt;
    // undo that accounting since this call is waiting, not rejecting yet.
    this.totalRejected = Math.max(0, this.totalRejected - 1);

    return new Promise<void>((resolve, reject) => {
      const waiter: Waiter = {
        resolve: () => {
          if (this.tryAdmit(units)) {
            resolve();
            return;
          }
          // Capacity raced away; re-queue at the front.
          this.waiters.unshift(waiter);
        },
        reject,
        timer: null,
        createdAt: this.getNow(),
      };

      if (this.waitTimeoutMs > 0) {
        waiter.timer = setTimeout(() => {
          this.removeWaiter(waiter);
          this.totalRejected += 1;
          reject(
            new Error(
              `BackpressureController.waitForCapacity timed out after ${this.waitTimeoutMs}ms`
            )
          );
        }, this.waitTimeoutMs);
      }

      this.waiters.push(waiter);
    });
  }

  /**
   * Release completed work units and wake waiting producers when below low watermark.
   */
  release(units = 1): void {
    if (!Number.isFinite(units) || units <= 0) {
      throw new RangeError("units must be a positive finite number");
    }

    this.depth = Math.max(0, this.depth - units);
    this.totalReleased += 1;
    this.recomputeState();
    this.drainWaiters();
  }

  /** Force depth to zero, open the gate, and reject any waiting producers. */
  reset(reason = "BackpressureController.reset"): void {
    this.depth = 0;
    this.state = "open";
    const pending = this.waiters.splice(0, this.waiters.length);
    for (const waiter of pending) {
      if (waiter.timer) {
        clearTimeout(waiter.timer);
      }
      waiter.reject(new Error(reason));
    }
  }

  getStats(): BackpressureStats {
    return {
      depth: this.depth,
      highWatermark: this.highWatermark,
      lowWatermark: this.lowWatermark,
      state: this.state,
      totalAdmitted: this.totalAdmitted,
      totalReleased: this.totalReleased,
      totalRejected: this.totalRejected,
      waitingProducers: this.waiters.length,
    };
  }

  private recomputeState(): void {
    if (this.depth >= this.highWatermark) {
      this.state = "closed";
      return;
    }
    if (this.state === "closed" && this.depth <= this.lowWatermark) {
      this.state = "open";
      return;
    }
    if (this.state === "open" && this.depth < this.highWatermark) {
      this.state = "open";
    }
  }

  private drainWaiters(): void {
    while (this.state === "open" && this.waiters.length > 0) {
      const next = this.waiters[0];
      // Peek whether admission would succeed without mutating rejected counts twice.
      if (this.depth + 1 > this.highWatermark) {
        break;
      }
      this.waiters.shift();
      if (next.timer) {
        clearTimeout(next.timer);
        next.timer = null;
      }
      next.resolve();
      // next.resolve may re-queue itself if capacity raced away
      if (this.waiters[0] === next) {
        break;
      }
    }
  }

  private removeWaiter(target: Waiter): void {
    const idx = this.waiters.indexOf(target);
    if (idx >= 0) {
      this.waiters.splice(idx, 1);
    }
    if (target.timer) {
      clearTimeout(target.timer);
      target.timer = null;
    }
  }
}
