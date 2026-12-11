export type TelegramTransferDirection = "upload" | "download";

export interface TelegramTransferSnapshot {
  concurrency: number;
  ceiling: number;
  latencyEwmaMs: number;
  baselineLatencyMs: number;
  throughputEwmaBytesPerSecond: number;
  cleanAcknowledgements: number;
  lastCongestionAt: number;
  cooldownUntil: number;
}

const CLEAN_ACKS_TO_GROW = 8;
const EWMA_ALPHA = 0.2;
const MIN_LATENCY_SPIKE_MS = 500;
const LATENCY_SPIKE_RATIO = 2.5;

/**
 * Shared adaptive controller for Telegram upload and download RPCs.
 * Additive increase after clean acknowledgements, multiplicative decrease
 * on network/rate-limit signals, and early congestion detection from RTT.
 */
type SlotWaiter = {
  resolve: (release: () => void) => void;
  reject: (error: Error) => void;
  signal?: AbortSignal;
  onAbort?: () => void;
};

export class TelegramNetworkTuner {
  private readonly states = new Map<TelegramTransferDirection, TelegramTransferSnapshot>();
  private readonly activeSlots = new Map<TelegramTransferDirection, number>();
  private readonly slotQueues = new Map<TelegramTransferDirection, SlotWaiter[]>();
  private readonly cooldownTimers = new Map<
    TelegramTransferDirection,
    ReturnType<typeof setTimeout>
  >();

  private state(
    direction: TelegramTransferDirection,
    preferred: number,
    ceiling: number,
  ): TelegramTransferSnapshot {
    const normalizedCeiling = Math.max(1, Math.floor(ceiling));
    let state = this.states.get(direction);
    if (!state) {
      const initial = Math.max(1, Math.min(normalizedCeiling, Math.floor(preferred)));
      state = {
        concurrency: initial,
        ceiling: normalizedCeiling,
        latencyEwmaMs: 0,
        baselineLatencyMs: 0,
        throughputEwmaBytesPerSecond: 0,
        cleanAcknowledgements: 0,
        lastCongestionAt: 0,
        cooldownUntil: 0,
      };
      this.states.set(direction, state);
    } else {
      state.ceiling = Math.max(state.ceiling, normalizedCeiling);
      state.concurrency = Math.max(1, Math.min(state.concurrency, state.ceiling));
    }
    return state;
  }

  getConcurrency(
    direction: TelegramTransferDirection,
    preferred: number,
    ceiling: number,
  ): number {
    const state = this.state(direction, preferred, ceiling);
    const limit = Math.max(1, Math.min(state.concurrency, Math.floor(ceiling)));
    this.drainSlotQueue(direction);
    return limit;
  }

  recordSuccess(
    direction: TelegramTransferDirection,
    bytes: number,
    durationMs: number,
    ceiling: number,
  ): number {
    const state = this.state(direction, 1, ceiling);
    const sampleMs = Math.max(1, durationMs);
    const sampleThroughput = Math.max(0, bytes) * 1000 / sampleMs;

    state.latencyEwmaMs = state.latencyEwmaMs === 0
      ? sampleMs
      : state.latencyEwmaMs * (1 - EWMA_ALPHA) + sampleMs * EWMA_ALPHA;
    state.baselineLatencyMs = state.baselineLatencyMs === 0
      ? sampleMs
      : Math.min(state.baselineLatencyMs, state.latencyEwmaMs);
    state.throughputEwmaBytesPerSecond = state.throughputEwmaBytesPerSecond === 0
      ? sampleThroughput
      : state.throughputEwmaBytesPerSecond * (1 - EWMA_ALPHA) +
        sampleThroughput * EWMA_ALPHA;

    // Do not ramp back up while a server-imposed flood cooldown is active,
    // even if requests already in flight happen to acknowledge successfully.
    if (Date.now() < state.cooldownUntil) {
      state.cleanAcknowledgements = 0;
      return Math.max(1, Math.min(state.concurrency, Math.floor(ceiling)));
    }

    const threshold = Math.max(
      MIN_LATENCY_SPIKE_MS,
      state.baselineLatencyMs * LATENCY_SPIKE_RATIO,
    );
    if (sampleMs > threshold && state.concurrency > 1) {
      state.concurrency = Math.max(1, Math.floor(state.concurrency / 2));
      state.cleanAcknowledgements = 0;
      state.lastCongestionAt = Date.now();
    } else {
      state.cleanAcknowledgements += 1;
      if (
        state.cleanAcknowledgements >= CLEAN_ACKS_TO_GROW &&
        state.concurrency < state.ceiling
      ) {
        state.concurrency += 1;
        state.cleanAcknowledgements = 0;
      }
    }
    const limit = Math.max(1, Math.min(state.concurrency, Math.floor(ceiling)));
    this.drainSlotQueue(direction);
    return limit;
  }

  recordCongestion(
    direction: TelegramTransferDirection,
    ceiling: number,
    cooldownMs = 0,
  ): number {
    const state = this.state(direction, 1, ceiling);
    state.concurrency = Math.max(1, Math.floor(state.concurrency / 2));
    state.cleanAcknowledgements = 0;
    state.lastCongestionAt = Date.now();
    state.cooldownUntil = Math.max(state.cooldownUntil, Date.now() + Math.max(0, cooldownMs));
    const limit = Math.max(1, Math.min(state.concurrency, Math.floor(ceiling)));
    this.drainSlotQueue(direction);
    return limit;
  }

  /**
   * Acquire a shared request slot. All concurrent files of the same direction
   * share the adaptive limit, so parallel transfers cannot each open a full
   * independent window and collectively flood the same Telegram connection.
   * The returned release function is idempotent.
   */
  acquire(
    direction: TelegramTransferDirection,
    signal?: AbortSignal,
  ): Promise<() => void> {
    return new Promise((resolve, reject) => {
      if (signal?.aborted) {
        reject(new DOMException("Transfer aborted", "AbortError"));
        return;
      }
      const waiter: SlotWaiter = { resolve, reject, signal };
      if (signal) {
        waiter.onAbort = () => {
          const queue = this.slotQueues.get(direction) ?? [];
          const index = queue.indexOf(waiter);
          if (index >= 0) queue.splice(index, 1);
          reject(new DOMException("Transfer aborted", "AbortError"));
          this.drainSlotQueue(direction);
        };
        signal.addEventListener("abort", waiter.onAbort, { once: true });
      }
      const queue = this.slotQueues.get(direction) ?? [];
      queue.push(waiter);
      this.slotQueues.set(direction, queue);
      this.drainSlotQueue(direction);
    });
  }

  private drainSlotQueue(direction: TelegramTransferDirection): void {
    const queue = this.slotQueues.get(direction);
    if (!queue?.length) return;
    const state = this.states.get(direction);
    const cooldownRemaining = (state?.cooldownUntil ?? 0) - Date.now();
    if (cooldownRemaining > 0) {
      // A server-directed FLOOD_WAIT is a shared per-direction pause. Do not
      // let other files consume queued slots while one request is rate-limited.
      if (!this.cooldownTimers.has(direction)) {
        const timer = setTimeout(() => {
          this.cooldownTimers.delete(direction);
          this.drainSlotQueue(direction);
        }, cooldownRemaining);
        this.cooldownTimers.set(direction, timer);
      }
      return;
    }
    const pendingTimer = this.cooldownTimers.get(direction);
    if (pendingTimer) {
      clearTimeout(pendingTimer);
      this.cooldownTimers.delete(direction);
    }
    const limit = Math.max(1, state?.concurrency ?? 1);
    let active = this.activeSlots.get(direction) ?? 0;

    while (active < limit && queue.length > 0) {
      const waiter = queue.shift()!;
      if (waiter.signal?.aborted) {
        waiter.signal.removeEventListener("abort", waiter.onAbort!);
        waiter.reject(new DOMException("Transfer aborted", "AbortError"));
        continue;
      }
      if (waiter.signal && waiter.onAbort) {
        waiter.signal.removeEventListener("abort", waiter.onAbort);
      }
      active += 1;
      let released = false;
      waiter.resolve(() => {
        if (released) return;
        released = true;
        this.activeSlots.set(direction, Math.max(0, (this.activeSlots.get(direction) ?? 1) - 1));
        this.drainSlotQueue(direction);
      });
    }
    this.activeSlots.set(direction, active);
    if (queue.length === 0) this.slotQueues.delete(direction);
  }

  snapshot(direction: TelegramTransferDirection): TelegramTransferSnapshot | null {
    const state = this.states.get(direction);
    return state ? { ...state } : null;
  }

  reset(direction?: TelegramTransferDirection): void {
    if (direction) {
      this.states.delete(direction);
      this.activeSlots.delete(direction);
      const timer = this.cooldownTimers.get(direction);
      if (timer) clearTimeout(timer);
      this.cooldownTimers.delete(direction);
      const queue = this.slotQueues.get(direction) ?? [];
      this.slotQueues.delete(direction);
      for (const waiter of queue) {
        if (waiter.signal && waiter.onAbort) {
          waiter.signal.removeEventListener("abort", waiter.onAbort);
        }
        waiter.reject(new Error("Telegram network tuner reset"));
      }
    } else {
      this.states.clear();
      this.activeSlots.clear();
      for (const timer of this.cooldownTimers.values()) clearTimeout(timer);
      this.cooldownTimers.clear();
      for (const [key, queue] of this.slotQueues) {
        for (const waiter of queue) {
          if (waiter.signal && waiter.onAbort) {
            waiter.signal.removeEventListener("abort", waiter.onAbort);
          }
          waiter.reject(new Error("Telegram network tuner reset"));
        }
        this.slotQueues.delete(key);
      }
    }
  }
}

export const telegramNetworkTuner = new TelegramNetworkTuner();
