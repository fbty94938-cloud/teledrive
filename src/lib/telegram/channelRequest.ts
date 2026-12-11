import { parseFloodWaitSeconds } from "./rateLimit";
import {
  isTelegramFloodWaitActive,
  recordTelegramFloodWait,
  waitForTelegramFloodWait,
} from "./floodWaitGate";
import {
  withTelegramRequestPriority,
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
): Promise<T> {
  while (!signal?.aborted) {
    const ready = await waitForTelegramFloodWait(channelId, signal);
    if (!ready) break;

    let deferred = false;
    try {
      const result = await withTelegramRequestPriority(priority, () => {
        if (isTelegramFloodWaitActive(channelId)) {
          deferred = true;
          return Promise.resolve(undefined as T);
        }
        return operation();
      }, signal);
      if (!deferred) return result;
    } catch (error) {
      const floodSeconds = parseFloodWaitSeconds(error);
      if (floodSeconds !== null) {
        recordTelegramFloodWait(channelId, floodSeconds);
      }
      throw error;
    }
  }

  throw new DOMException("Telegram request cancelled", "AbortError");
}
