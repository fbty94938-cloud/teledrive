export type TelegramTransferDirection = "upload" | "download";
export type TelegramRequestPriority = "interactive" | "background";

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

export interface TelegramNetworkDiagnostics {
  activeRequests: number;
  activeBulkRequests: number;
  activeBackgroundRequests: number;
  queuedInteractive: number;
  queuedTransfers: number;
  queuedForegroundTransfers: number;
  queuedBackgroundTransfers: number;
  queuedBackground: number;
  upload: TelegramTransferSnapshot | null;
  download: TelegramTransferSnapshot | null;
}

const CLEAN_ACKS_TO_GROW = 8;
const EWMA_ALPHA = 0.2;
const MIN_LATENCY_SPIKE_MS = 500;
const LATENCY_SPIKE_RATIO = 2.5;

// One MTProto request budget shared by uploads, downloads and metadata.
// Six slots are available to bulk transfers; two stay available for UI work.
export const TELEGRAM_MAX_IN_FLIGHT_REQUESTS = 8;
export const TELEGRAM_MAX_BULK_REQUESTS = 6;
export const TELEGRAM_MAX_BACKGROUND_REQUESTS = 4;
const MAX_INTERACTIVE_BURST = 3;
const DEFAULT_TRANSFER_CONCURRENCY = 4;
const DEFAULT_TRANSFER_CEILING = 6;

type QueueClass = "interactive" | "foreground-transfer" | "background-transfer" | "background";
export type TelegramTransferPriority = "foreground" | "background";
type SlotWaiter = {
  queueClass: QueueClass;
  direction?: TelegramTransferDirection;
  resolve: (release: () => void) => void;
  reject: (error: Error) => void;
  signal?: AbortSignal;
  onAbort?: () => void;
};

/**
 * One fair scheduler for every Telegram operation. Upload and download share
 * the same bulk budget; interactive index/folder/file metadata can always use
 * the reserved slots. Background sync yields to both interactive RPCs and
 * active transfers. Transfer concurrency is independently tuned with AIMD.
 */
export class TelegramNetworkTuner {
  private readonly states = new Map<TelegramTransferDirection, TelegramTransferSnapshot>();
  private readonly activeSlots = new Map<TelegramTransferDirection, number>();
  private readonly foregroundTransferQueues = new Map<TelegramTransferDirection, SlotWaiter[]>();
  private readonly backgroundTransferQueues = new Map<TelegramTransferDirection, SlotWaiter[]>();
  private readonly cooldownTimers = new Map<TelegramTransferDirection, ReturnType<typeof setTimeout>>();
  private readonly interactiveQueue: SlotWaiter[] = [];
  private readonly backgroundQueue: SlotWaiter[] = [];
  private activeRequests = 0;
  private activeBulkRequests = 0;
  private activeBackgroundRequests = 0;
  private interactiveGrantsSinceBulk = 0;
  private nextTransferDirection: TelegramTransferDirection = "upload";
  private draining = false;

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
    this.drainSlotQueue();
    return limit;
  }

  recordSuccess(
    direction: TelegramTransferDirection,
    bytes: number,
    durationMs: number,
    ceiling: number,
  ): number {
    const state = this.state(direction, DEFAULT_TRANSFER_CONCURRENCY, ceiling);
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
    this.drainSlotQueue();
    return limit;
  }

  recordCongestion(
    direction: TelegramTransferDirection,
    ceiling: number,
    cooldownMs = 0,
  ): number {
    const state = this.state(direction, DEFAULT_TRANSFER_CONCURRENCY, ceiling);
    state.concurrency = Math.max(1, Math.floor(state.concurrency / 2));
    state.cleanAcknowledgements = 0;
    state.lastCongestionAt = Date.now();
    state.cooldownUntil = Math.max(state.cooldownUntil, Date.now() + Math.max(0, cooldownMs));
    if (state.cooldownUntil > Date.now()) {
      this.scheduleCooldownWake(direction, state.cooldownUntil);
    }
    const limit = Math.max(1, Math.min(state.concurrency, Math.floor(ceiling)));
    this.drainSlotQueue();
    return limit;
  }

  acquire(
    direction: TelegramTransferDirection,
    signal?: AbortSignal,
    priority: TelegramTransferPriority = "foreground",
  ): Promise<() => void> {
    this.state(direction, DEFAULT_TRANSFER_CONCURRENCY, DEFAULT_TRANSFER_CEILING);
    return this.enqueue({
      queueClass: priority === "background" ? "background-transfer" : "foreground-transfer",
      direction,
    }, signal);
  }

  acquireInteractive(signal?: AbortSignal): Promise<() => void> {
    return this.enqueue({ queueClass: "interactive" }, signal);
  }

  acquireBackground(signal?: AbortSignal): Promise<() => void> {
    return this.enqueue({ queueClass: "background" }, signal);
  }

  private enqueue(
    waiter: Pick<SlotWaiter, "queueClass" | "direction">,
    signal?: AbortSignal,
  ): Promise<() => void> {
    return new Promise((resolve, reject) => {
      if (signal?.aborted) {
        reject(new DOMException("Transfer aborted", "AbortError"));
        return;
      }
      const full: SlotWaiter = { ...waiter, resolve, reject, signal };
      if (signal) {
        full.onAbort = () => {
          this.removeWaiter(full);
          reject(new DOMException("Transfer aborted", "AbortError"));
          this.drainSlotQueue();
        };
        signal.addEventListener("abort", full.onAbort, { once: true });
      }
      this.queueFor(full).push(full);
      this.drainSlotQueue();
    });
  }

  private queueFor(waiter: SlotWaiter): SlotWaiter[] {
    if (waiter.queueClass === "interactive") return this.interactiveQueue;
    if (waiter.queueClass === "background") return this.backgroundQueue;
    const queues = waiter.queueClass === "foreground-transfer"
      ? this.foregroundTransferQueues
      : this.backgroundTransferQueues;
    const queue = queues.get(waiter.direction!) ?? [];
    queues.set(waiter.direction!, queue);
    return queue;
  }

  private removeWaiter(waiter: SlotWaiter): void {
    const queue = this.queueFor(waiter);
    const index = queue.indexOf(waiter);
    if (index >= 0) queue.splice(index, 1);
    if (waiter.signal && waiter.onAbort) {
      waiter.signal.removeEventListener("abort", waiter.onAbort);
    }
  }

  private canGrantTransfer(
    direction: TelegramTransferDirection,
    priority: TelegramTransferPriority,
  ): boolean {
    if (
      this.activeRequests >= TELEGRAM_MAX_IN_FLIGHT_REQUESTS ||
      this.activeBulkRequests >= TELEGRAM_MAX_BULK_REQUESTS
    ) return false;
    if (
      priority === "background" &&
      this.activeBackgroundRequests >= TELEGRAM_MAX_BACKGROUND_REQUESTS
    ) return false;
    const state = this.state(direction, DEFAULT_TRANSFER_CONCURRENCY, DEFAULT_TRANSFER_CEILING);
    if (state.cooldownUntil > Date.now()) {
      this.scheduleCooldownWake(direction, state.cooldownUntil);
      return false;
    }
    return (this.activeSlots.get(direction) ?? 0) < state.concurrency;
  }

  private takeEligible(
    queue: SlotWaiter[],
    canGrant: (waiter: SlotWaiter) => boolean,
  ): SlotWaiter | null {
    for (let i = 0; i < queue.length; i++) {
      const waiter = queue[i];
      if (waiter.signal?.aborted) {
        queue.splice(i, 1);
        i--;
        if (waiter.signal && waiter.onAbort) {
          waiter.signal.removeEventListener("abort", waiter.onAbort);
        }
        waiter.reject(new DOMException("Transfer aborted", "AbortError"));
        continue;
      }
      if (canGrant(waiter)) {
        queue.splice(i, 1);
        return waiter;
      }
    }
    return null;
  }

  private takeEligibleTransfer(priority: TelegramTransferPriority): SlotWaiter | null {
    const queues = priority === "foreground"
      ? this.foregroundTransferQueues
      : this.backgroundTransferQueues;
    const first = this.nextTransferDirection;
    const second: TelegramTransferDirection = first === "upload" ? "download" : "upload";
    for (const direction of [first, second]) {
      const queue = queues.get(direction);
      if (!queue?.length) continue;
      const waiter = this.takeEligible(queue, () => this.canGrantTransfer(direction, priority));
      if (waiter) {
        this.nextTransferDirection = direction === "upload" ? "download" : "upload";
        if (queue.length === 0) queues.delete(direction);
        return waiter;
      }
    }
    return null;
  }

  private grant(waiter: SlotWaiter): void {
    this.activeRequests += 1;
    const isInteractive = waiter.queueClass === "interactive";
    const isBackground =
      waiter.queueClass === "background" ||
      waiter.queueClass === "background-transfer";
    if (!isInteractive) this.activeBulkRequests += 1;
    if (isBackground) this.activeBackgroundRequests += 1;
    if (waiter.direction) {
      this.activeSlots.set(waiter.direction, (this.activeSlots.get(waiter.direction) ?? 0) + 1);
    }

    let released = false;
    waiter.resolve(() => {
      if (released) return;
      released = true;
      this.activeRequests = Math.max(0, this.activeRequests - 1);
      if (!isInteractive) {
        this.activeBulkRequests = Math.max(0, this.activeBulkRequests - 1);
      }
      if (isBackground) {
        this.activeBackgroundRequests = Math.max(0, this.activeBackgroundRequests - 1);
      }
      if (waiter.direction) {
        this.activeSlots.set(
          waiter.direction,
          Math.max(0, (this.activeSlots.get(waiter.direction) ?? 1) - 1),
        );
      }
      this.drainSlotQueue();
    });
  }

  private drainSlotQueue(): void {
    if (this.draining) return;
    this.draining = true;
    try {
      while (this.activeRequests < TELEGRAM_MAX_IN_FLIGHT_REQUESTS) {
        const hasInteractive = this.interactiveQueue.length > 0;
        const hasForegroundTransfer =
          (this.foregroundTransferQueues.get("upload")?.length ?? 0) > 0 ||
          (this.foregroundTransferQueues.get("download")?.length ?? 0) > 0;
        const hasBackgroundTransfer =
          (this.backgroundTransferQueues.get("upload")?.length ?? 0) > 0 ||
          (this.backgroundTransferQueues.get("download")?.length ?? 0) > 0;
        const hasEligibleForegroundTransfer =
          this.canGrantTransfer("upload", "foreground") ||
          this.canGrantTransfer("download", "foreground");
        const hasEligibleBackgroundTransfer =
          this.canGrantTransfer("upload", "background") ||
          this.canGrantTransfer("download", "background");
        const hasBackground =
          this.backgroundQueue.length > 0 &&
          this.activeBulkRequests < TELEGRAM_MAX_BULK_REQUESTS;

        let next: SlotWaiter | null = null;
        if (
          hasInteractive &&
          (
            this.interactiveGrantsSinceBulk < MAX_INTERACTIVE_BURST ||
            (
              !hasEligibleForegroundTransfer &&
              !hasEligibleBackgroundTransfer &&
              !hasBackgroundTransfer &&
              !hasBackground
            )
          )
        ) {
          next = this.takeEligible(this.interactiveQueue, () => true);
          if (next) this.interactiveGrantsSinceBulk += 1;
        }
        if (!next && hasForegroundTransfer && hasEligibleForegroundTransfer) {
          next = this.takeEligibleTransfer("foreground");
          if (next) this.interactiveGrantsSinceBulk = 0;
        }
        if (!next && hasBackgroundTransfer && hasEligibleBackgroundTransfer) {
          next = this.takeEligibleTransfer("background");
          if (next) this.interactiveGrantsSinceBulk = 0;
        }
        if (!next && hasBackground) {
          next = this.takeEligible(this.backgroundQueue, () =>
            this.activeRequests < TELEGRAM_MAX_IN_FLIGHT_REQUESTS &&
            this.activeBulkRequests < TELEGRAM_MAX_BULK_REQUESTS &&
            this.activeBackgroundRequests < TELEGRAM_MAX_BACKGROUND_REQUESTS
          );
          if (next) this.interactiveGrantsSinceBulk = 0;
        }
        if (!next && hasInteractive) {
          next = this.takeEligible(this.interactiveQueue, () => true);
          if (next) this.interactiveGrantsSinceBulk += 1;
        }
        if (!next) break;
        this.grant(next);
      }
    } finally {
      this.draining = false;
    }
  }

  private scheduleCooldownWake(
    direction: TelegramTransferDirection,
    cooldownUntil: number,
  ): void {
    const existing = this.cooldownTimers.get(direction);
    if (existing) clearTimeout(existing);
    const maxTimerDelay = 2_147_000_000;
    const scheduleNext = () => {
      const remaining = cooldownUntil - Date.now();
      if (remaining > 0) {
        const timer = setTimeout(scheduleNext, Math.min(remaining, maxTimerDelay));
        this.cooldownTimers.set(direction, timer);
        return;
      }
      this.cooldownTimers.delete(direction);
      const state = this.states.get(direction);
      if (state && state.cooldownUntil <= Date.now()) state.cooldownUntil = 0;
      this.drainSlotQueue();
    };
    const timer = setTimeout(scheduleNext, Math.min(
      Math.max(0, cooldownUntil - Date.now()),
      maxTimerDelay,
    ));
    this.cooldownTimers.set(direction, timer);
  }

  snapshot(direction: TelegramTransferDirection): TelegramTransferSnapshot | null {
    const state = this.states.get(direction);
    return state ? { ...state } : null;
  }

  diagnostics(): TelegramNetworkDiagnostics {
    return {
      activeRequests: this.activeRequests,
      activeBulkRequests: this.activeBulkRequests,
      activeBackgroundRequests: this.activeBackgroundRequests,
      queuedInteractive: this.interactiveQueue.length,
      queuedTransfers:
        (this.foregroundTransferQueues.get("upload")?.length ?? 0) +
        (this.foregroundTransferQueues.get("download")?.length ?? 0) +
        (this.backgroundTransferQueues.get("upload")?.length ?? 0) +
        (this.backgroundTransferQueues.get("download")?.length ?? 0),
      queuedForegroundTransfers:
        (this.foregroundTransferQueues.get("upload")?.length ?? 0) +
        (this.foregroundTransferQueues.get("download")?.length ?? 0),
      queuedBackgroundTransfers:
        (this.backgroundTransferQueues.get("upload")?.length ?? 0) +
        (this.backgroundTransferQueues.get("download")?.length ?? 0),
      queuedBackground:
        this.backgroundQueue.length +
        (this.backgroundTransferQueues.get("upload")?.length ?? 0) +
        (this.backgroundTransferQueues.get("download")?.length ?? 0),
      upload: this.snapshot("upload"),
      download: this.snapshot("download"),
    };
  }

  reset(direction?: TelegramTransferDirection): void {
    const directions = direction ? [direction] : (["upload", "download"] as const);
    for (const current of directions) {
      this.states.delete(current);
      const timer = this.cooldownTimers.get(current);
      if (timer) clearTimeout(timer);
      this.cooldownTimers.delete(current);
    }
    if (!direction) {
      for (const queue of [
        this.interactiveQueue,
        this.backgroundQueue,
        ...this.foregroundTransferQueues.values(),
        ...this.backgroundTransferQueues.values(),
      ]) {
        for (const waiter of queue.splice(0)) {
          if (waiter.signal && waiter.onAbort) waiter.signal.removeEventListener("abort", waiter.onAbort);
          waiter.reject(new Error("Telegram network tuner reset"));
        }
      }
      this.foregroundTransferQueues.clear();
      this.backgroundTransferQueues.clear();
      return;
    }
    for (const queues of [this.foregroundTransferQueues, this.backgroundTransferQueues]) {
      const queue = queues.get(direction) ?? [];
      queues.delete(direction);
      for (const waiter of queue) {
        if (waiter.signal && waiter.onAbort) waiter.signal.removeEventListener("abort", waiter.onAbort);
        waiter.reject(new Error("Telegram network tuner reset"));
      }
    }
    this.drainSlotQueue();
  }
}

export const telegramNetworkTuner = new TelegramNetworkTuner();

export async function observeTelegramRequestLatency(durationMs: number): Promise<boolean> {
  if (!Number.isFinite(durationMs) || durationMs < 900) return false;

  // Wait for this request's release handler to run. Never replace the shared
  // Telegram client while other scheduled operations are still in flight.
  await Promise.resolve();
  if (telegramNetworkTuner.diagnostics().activeRequests > 0) return false;

  try {
    const { maybeOptimizeActiveTransport } = await import("./client");
    return await maybeOptimizeActiveTransport(durationMs);
  } catch {
    // Route optimization is opportunistic; never fail an RPC because a probe
    // could not run.
    return false;
  }
}

export async function withTelegramRequestPriority<T>(
  priority: TelegramRequestPriority,
  operation: () => Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  const release = priority === "interactive"
    ? await telegramNetworkTuner.acquireInteractive(signal)
    : await telegramNetworkTuner.acquireBackground(signal);
  const startedAt = Date.now();
  let completed = false;
  let durationMs = 0;
  try {
    const result = await operation();
    completed = true;
    durationMs = Date.now() - startedAt;
    return result;
  } finally {
    release();
    if (completed) void observeTelegramRequestLatency(durationMs);
  }
}

/** Account for legacy GramJS downloadMedia calls in the shared bulk budget. */
export async function withTelegramTransferSlot<T>(
  direction: TelegramTransferDirection,
  operation: () => Promise<T>,
  signal?: AbortSignal,
  priority: TelegramTransferPriority = "foreground",
): Promise<T> {
  const release = await telegramNetworkTuner.acquire(direction, signal, priority);
  const startedAt = Date.now();
  let completed = false;
  let durationMs = 0;
  try {
    const result = await operation();
    completed = true;
    durationMs = Date.now() - startedAt;
    return result;
  } finally {
    release();
    if (completed) void observeTelegramRequestLatency(durationMs);
  }
}
