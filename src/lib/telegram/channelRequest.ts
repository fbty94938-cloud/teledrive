import bigInt from "big-integer";
import { canonicalChannelId } from "./peerId";
import { parseFloodWaitSeconds } from "./rateLimit";
import {
  isTelegramFloodWaitActive,
  recordTelegramFloodWait,
  waitForTelegramFloodWait,
  type TelegramFloodWaitScope,
} from "./floodWaitGate";
import {
  withTelegramRequestPriority,
  withTelegramTransferSlot,
} from "./networkTuning";

export type TelegramChannelPriority = "interactive" | "background";

/**
 * A channel-scoped RPC permit shared by catalog, bootstrap, sync, cleanup and
 * backup paths. Wait before taking a scheduler slot, then recheck synchronously
 * after the slot is granted so a deadline recorded while queued cannot slip in.
 *
 * A newly observed FloodWait is persisted before it is rethrown to the caller.
 * Callers retain their existing retry policy; the next attempt must pass this
 * gate and therefore cannot retry early.
 */
export async function withTelegramChannelRequest<T>(
  channelId: string,
  priority: TelegramChannelPriority,
  operation: () => Promise<T>,
  signal?: AbortSignal,
  floodWaitScope: TelegramFloodWaitScope = "shared",
): Promise<T> {
  while (!signal?.aborted) {
    const ready = await waitForTelegramFloodWait(channelId, signal, floodWaitScope);
    if (!ready) break;

    let deferred = false;
    try {
      const result = await withTelegramRequestPriority(priority, () => {
        if (isTelegramFloodWaitActive(channelId, floodWaitScope)) {
          deferred = true;
          return Promise.resolve(undefined as T);
        }
        return operation();
      }, signal);
      if (!deferred) return result;
    } catch (error) {
      const floodSeconds = parseFloodWaitSeconds(error);
      if (floodSeconds !== null) {
        recordTelegramFloodWait(channelId, floodSeconds, error);
      }
      throw error;
    }
  }

  throw new DOMException("Telegram request cancelled", "AbortError");
}


/** Deterministic positive 63-bit Telegram random_id for idempotent sends. */
export function stableTelegramRandomId(
  channelId: string,
  payload: string,
): ReturnType<typeof bigInt> {
  const input = `${canonicalChannelId(channelId)}\\0${payload}`;
  let high = 0x811c9dc5;
  let low = 0x9e3779b9;
  for (let i = 0; i < input.length; i++) {
    const code = input.charCodeAt(i);
    high = Math.imul(high ^ code, 0x01000193) >>> 0;
    low = Math.imul(low ^ code, 0x85ebca6b) >>> 0;
  }
  const highHex = (high & 0x7fffffff).toString(16).padStart(8, "0");
  const lowHex = low.toString(16).padStart(8, "0");
  const id = bigInt(highHex + lowHex, 16);
  return id.isZero() ? bigInt.one : id;
}

/**
 * Channel-aware transfer permit. Wait without holding a scheduler slot,
 * recheck after it is acquired, and persist a FLOOD_WAIT before propagating it.
 */
export async function withTelegramChannelTransfer<T>(
  channelId: string,
  direction: "upload" | "download",
  operation: () => Promise<T>,
  signal?: AbortSignal,
  priority: "foreground" | "background" = "foreground",
): Promise<T> {
  while (!signal?.aborted) {
    const ready = await waitForTelegramFloodWait(channelId, signal, "transfer");
    if (!ready) break;
    let deferred = false;
    try {
      const result = await withTelegramTransferSlot(direction, async () => {
        if (isTelegramFloodWaitActive(channelId, "transfer")) {
          deferred = true;
          return undefined as T;
        }
        try {
          return await operation();
        } catch (error) {
          const seconds = parseFloodWaitSeconds(error);
          if (seconds !== null) recordTelegramFloodWait(channelId, seconds, error);
          throw error;
        }
      }, signal, priority);
      if (!deferred) return result;
    } catch (error) {
      const seconds = parseFloodWaitSeconds(error);
      if (seconds !== null) recordTelegramFloodWait(channelId, seconds, error);
      throw error;
    }
  }
  throw new DOMException("Telegram transfer cancelled", "AbortError");
}
