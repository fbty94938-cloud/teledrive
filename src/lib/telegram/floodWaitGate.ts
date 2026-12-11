import { canonicalChannelId, channelKeyVariants } from "./peerId";

const SHARED_PREFIX = "teledrive_telegram_flood_until:";
const LEGACY_PREFIXES = [
  "teledrive_index_flood_until:",
  "teledrive_backup_flood_until:",
];
const DEADLINE_SAFETY_MS = 750;
const MAX_TIMER_DELAY_MS = 2_147_000_000;
const inMemoryDeadlines = new Map<string, number>();

function storageKeys(prefix: string, channelId: string): string[] {
  return channelKeyVariants(channelId).map((key) => prefix + key);
}

function readDeadline(key: string): number {
  try {
    if (typeof localStorage === "undefined") return 0;
    const value = Number(localStorage.getItem(key));
    return Number.isSafeInteger(value) && value > 0 ? value : 0;
  } catch {
    return 0;
  }
}

function writeDeadline(channelId: string, deadline: number): void {
  if (typeof localStorage === "undefined") return;
  const keys = new Set([
    SHARED_PREFIX + canonicalChannelId(channelId),
    ...LEGACY_PREFIXES.flatMap((prefix) => storageKeys(prefix, channelId)),
  ]);
  for (const key of keys) {
    try {
      const existing = readDeadline(key);
      if (deadline > existing) localStorage.setItem(key, String(deadline));
    } catch {
      // The in-memory deadline still protects this process.
    }
  }
}

function removeExpiredKeys(channelId: string): void {
  if (typeof localStorage === "undefined") return;
  const keys = [
    SHARED_PREFIX + canonicalChannelId(channelId),
    ...LEGACY_PREFIXES.flatMap((prefix) => storageKeys(prefix, channelId)),
  ];
  for (const key of keys) {
    try {
      const value = readDeadline(key);
      if (value > 0 && value <= Date.now()) localStorage.removeItem(key);
    } catch {
      // Cleanup is best effort.
    }
  }
}

/** Read and migrate the longest known per-channel FloodWait deadline. */
export function getTelegramFloodWaitUntil(channelId: string): number {
  const canonical = canonicalChannelId(channelId);
  let deadline = inMemoryDeadlines.get(canonical) ?? 0;
  const keys = [
    SHARED_PREFIX + canonical,
    ...LEGACY_PREFIXES.flatMap((prefix) => storageKeys(prefix, channelId)),
  ];
  for (const key of keys) deadline = Math.max(deadline, readDeadline(key));

  if (deadline <= Date.now()) {
    inMemoryDeadlines.delete(canonical);
    removeExpiredKeys(channelId);
    return 0;
  }

  inMemoryDeadlines.set(canonical, deadline);
  // Keep legacy keys current for downgrade compatibility while migrating
  // active deadlines into one shared source of truth.
  writeDeadline(canonical, deadline);
  return deadline;
}

/** Extend, never shorten, a channel's server-mandated pause. */
export function recordTelegramFloodWait(channelId: string, seconds: number): number {
  if (!Number.isFinite(seconds) || seconds <= 0) {
    return getTelegramFloodWaitUntil(channelId);
  }
  const requested = Date.now() + Math.ceil(seconds) * 1000 + DEADLINE_SAFETY_MS;
  if (!Number.isSafeInteger(requested) || requested <= Date.now()) {
    return getTelegramFloodWaitUntil(channelId);
  }
  const deadline = Math.max(getTelegramFloodWaitUntil(channelId), requested);
  inMemoryDeadlines.set(canonicalChannelId(channelId), deadline);
  writeDeadline(channelId, deadline);
  return deadline;
}

export function isTelegramFloodWaitActive(channelId: string): boolean {
  return getTelegramFloodWaitUntil(channelId) > Date.now();
}

function sleepUntilDeadline(delayMs: number, signal?: AbortSignal): Promise<boolean> {
  if (signal?.aborted) return Promise.resolve(false);
  if (delayMs <= 0) return Promise.resolve(true);

  return new Promise((resolve) => {
    let timer: ReturnType<typeof setTimeout> | null = null;
    const startedAt = Date.now();
    const cleanup = () => {
      if (timer) clearTimeout(timer);
      timer = null;
      signal?.removeEventListener("abort", onAbort);
    };
    const onAbort = () => {
      cleanup();
      resolve(false);
    };
    const tick = () => {
      const remaining = delayMs - (Date.now() - startedAt);
      if (remaining <= 0) {
        cleanup();
        resolve(true);
      } else {
        timer = setTimeout(tick, Math.min(remaining, MAX_TIMER_DELAY_MS));
      }
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    timer = setTimeout(tick, Math.min(delayMs, MAX_TIMER_DELAY_MS));
  });
}

/**
 * Wait without owning a Telegram request slot. Re-read storage after waking,
 * because another worker may extend the deadline while this caller is asleep.
 */
export async function waitForTelegramFloodWait(
  channelId: string,
  signal?: AbortSignal,
): Promise<boolean> {
  while (!signal?.aborted) {
    const deadline = getTelegramFloodWaitUntil(channelId);
    const remaining = deadline - Date.now();
    if (remaining <= 0) return true;
    if (!(await sleepUntilDeadline(remaining, signal))) return false;
  }
  return false;
}

/** Test seam: clear only process memory, never the user's persisted cooldown. */
export function resetTelegramFloodWaitMemoryForTests(channelId?: string): void {
  if (channelId) inMemoryDeadlines.delete(canonicalChannelId(channelId));
  else inMemoryDeadlines.clear();
}
