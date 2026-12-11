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

interface DirectionState extends TelegramTransferSnapshot {}

const CLEAN_ACKS_TO_GROW = 8;
const EWMA_ALPHA = 0.2;
const MIN_LATENCY_SPIKE_MS = 500;
const LATENCY_SPIKE_RATIO = 2.5;

/**
 * Shared adaptive controller for Telegram upload and download RPCs.
 * Additive increase after clean acknowledgements, multiplicative decrease
 * on network/rate-limit signals, and early congestion detection from RTT.
 */
export class TelegramNetworkTuner {
  private readonly states = new Map<TelegramTransferDirection, TelegramTransferSnapshot>();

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
    return Math.max(1, Math.min(state.concurrency, Math.floor(ceiling)));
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
    return Math.max(1, Math.min(state.concurrency, Math.floor(ceiling)));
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
    return Math.max(1, Math.min(state.concurrency, Math.floor(ceiling)));
  }

  snapshot(direction: TelegramTransferDirection): TelegramTransferSnapshot | null {
    const state = this.states.get(direction);
    return state ? { ...state } : null;
  }

  reset(direction?: TelegramTransferDirection): void {
    if (direction) this.states.delete(direction);
    else this.states.clear();
  }
}

export const telegramNetworkTuner = new TelegramNetworkTuner();
