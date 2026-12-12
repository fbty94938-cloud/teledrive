import { canonicalChannelId, channelKeyVariants } from "./peerId";

export type TelegramFloodWaitScope = "shared" | "catalog" | "transfer";

const SHARED_PREFIX = "teledrive_telegram_flood_until:";
const CATALOG_PREFIX = "teledrive_telegram_flood_until:catalog:";
const TRANSFER_PREFIX = "teledrive_telegram_flood_until:transfer:";
const LEGACY_CATALOG_PREFIX = "teledrive_index_flood_until:";
const LEGACY_TRANSFER_PREFIX = "teledrive_backup_flood_until:";
const DEADLINE_SAFETY_MS = 750;
const MAX_TIMER_DELAY_MS = 2_147_000_000;
const inMemoryDeadlines = new Map<string, number>();

function memoryKey(channelId: string, scope: TelegramFloodWaitScope): string {
  return `${canonicalChannelId(channelId)}:\0${scope}`;
}

function sharedKeys(channelId: string): string[] {
  return [SHARED_PREFIX + canonicalChannelId(channelId)];
}

function scopedKeys(channelId: string, scope: Exclude<TelegramFloodWaitScope, "shared">): string[] {
  if (scope === "catalog") {
    return [
      CATALOG_PREFIX + canonicalChannelId(channelId),
      ...channelKeyVariants(channelId).map((key) => LEGACY_CATALOG_PREFIX + key),
    ];
  }
  return [
    TRANSFER_PREFIX + canonicalChannelId(channelId),
    ...channelKeyVariants(channelId).map((key) => LEGACY_TRANSFER_PREFIX + key),
  ];
}

function keysForScope(channelId: string, scope: TelegramFloodWaitScope): string[] {
  if (scope === "shared") return sharedKeys(channelId);
  return [...sharedKeys(channelId), ...scopedKeys(channelId, scope)];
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

function writeDeadline(channelId: string, deadline: number, scope: TelegramFloodWaitScope): void {
  if (typeof localStorage === "undefined") return;
  const keys = scope === "shared"
    ? [
        ...sharedKeys(channelId),
        ...scopedKeys(channelId, "catalog"),
        ...scopedKeys(channelId, "transfer"),
      ]
    : scopedKeys(channelId, scope);
  for (const key of new Set(keys)) {
    try {
      const existing = readDeadline(key);
      if (deadline > existing) localStorage.setItem(key, String(deadline));
    } catch {
      // The in-memory deadline still protects this process.
    }
  }
}

function removeExpiredKeys(channelId: string, scope: TelegramFloodWaitScope): void {
  if (typeof localStorage === "undefined") return;
  for (const key of keysForScope(channelId, scope)) {
    try {
      const value = readDeadline(key);
      if (value > 0 && value <= Date.now()) localStorage.removeItem(key);
    } catch {
      // Cleanup is best effort.
    }
  }
}

/**
 * Classify only clearly identified RPC families. Unknown methods remain
 * account/channel-wide so an uncertain FloodWait is never bypassed.
 */
export function classifyTelegramFloodWaitScope(cause: unknown): TelegramFloodWaitScope {
  if (!cause) return "shared";
  const value = cause as {
    message?: unknown;
    errorMessage?: unknown;
    error?: { message?: unknown; errorMessage?: unknown };
    code?: unknown;
    name?: unknown;
    constructor?: { name?: unknown };
  };
  const text = [
    typeof cause === "string" ? cause : "",
    value.message,
    value.errorMessage,
    value.error?.message,
    value.error?.errorMessage,
    value.code,
    value.name,
    value.constructor?.name,
  ].filter((part): part is string => typeof part === "string").join(" | ");

  if (/\bmessages\.(?:SendMessage|EditMessage)\b/i.test(text)) {
    return "catalog";
  }
  if (
    /\b(?:upload\.)?(?:SaveFilePart|SaveBigFilePart)\b/i.test(text) ||
    /\bmessages\.SendMedia\b/i.test(text)
  ) {
    return "transfer";
  }
  return "shared";
}

/** Read the shared deadline plus the requested operation lane's deadline. */
export function getTelegramFloodWaitUntil(
  channelId: string,
  scope: TelegramFloodWaitScope = "shared",
): number {
  const canonical = canonicalChannelId(channelId);
  const sharedMemory = inMemoryDeadlines.get(memoryKey(canonical, "shared")) ?? 0;
  let sharedPersisted = 0;
  for (const key of sharedKeys(canonical)) {
    sharedPersisted = Math.max(sharedPersisted, readDeadline(key));
  }
  const sharedDeadline = Math.max(sharedMemory, sharedPersisted);

  let laneDeadline = 0;
  if (scope !== "shared") {
    laneDeadline = inMemoryDeadlines.get(memoryKey(canonical, scope)) ?? 0;
    for (const key of scopedKeys(canonical, scope)) {
      laneDeadline = Math.max(laneDeadline, readDeadline(key));
    }
  }

  const now = Date.now();
  if (sharedDeadline <= now) {
    inMemoryDeadlines.delete(memoryKey(canonical, "shared"));
  }
  if (scope !== "shared" && laneDeadline <= now) {
    inMemoryDeadlines.delete(memoryKey(canonical, scope));
  }
  if (sharedDeadline <= now && laneDeadline <= now) {
    removeExpiredKeys(canonical, scope);
    return 0;
  }
  return Math.max(sharedDeadline, laneDeadline);
}

/** Extend, never shorten, the deadline for the RPC family Telegram identified. */
export function recordTelegramFloodWait(
  channelId: string,
  seconds: number,
  cause?: unknown,
): number {
  if (!Number.isFinite(seconds) || seconds <= 0) {
    return getTelegramFloodWaitUntil(channelId);
  }
  const requested = Date.now() + Math.ceil(seconds) * 1000 + DEADLINE_SAFETY_MS;
  if (!Number.isSafeInteger(requested) || requested <= Date.now()) {
    return getTelegramFloodWaitUntil(channelId);
  }

  const scope = classifyTelegramFloodWaitScope(cause);
  const key = memoryKey(channelId, scope);
  const deadline = Math.max(getTelegramFloodWaitUntil(channelId, scope), requested);
  inMemoryDeadlines.set(key, deadline);
  writeDeadline(channelId, deadline, scope);
  return deadline;
}

export function isTelegramFloodWaitActive(
  channelId: string,
  scope: TelegramFloodWaitScope = "shared",
): boolean {
  return getTelegramFloodWaitUntil(channelId, scope) > Date.now();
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

/** Wait without owning a Telegram request slot. Re-read storage after waking. */
export async function waitForTelegramFloodWait(
  channelId: string,
  signal?: AbortSignal,
  scope: TelegramFloodWaitScope = "shared",
): Promise<boolean> {
  while (!signal?.aborted) {
    const deadline = getTelegramFloodWaitUntil(channelId, scope);
    const remaining = deadline - Date.now();
    if (remaining <= 0) return true;
    if (!(await sleepUntilDeadline(remaining, signal))) return false;
  }
  return false;
}

/** Test seam: clear process memory, never the user's persisted cooldown. */
export function resetTelegramFloodWaitMemoryForTests(channelId?: string): void {
  if (channelId) {
    const canonical = canonicalChannelId(channelId);
    for (const scope of ["shared", "catalog", "transfer"] as const) {
      inMemoryDeadlines.delete(memoryKey(canonical, scope));
    }
  } else {
    inMemoryDeadlines.clear();
  }
}
