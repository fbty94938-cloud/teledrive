import type { TelegramClient } from "telegram";
import { getReadyClient } from "./client";
import { isTransientError } from "./rateLimit";
import { getLastRestoreNetworkError, restoreSession } from "./restoreSession";

const NOT_INITIALIZED = /TelegramClient not initialized\. Call initClient first\./i;
const RECOVERY_BACKOFF_BASE_MS = 1_000;
const RECOVERY_BACKOFF_MAX_MS = 30_000;

let restoreInFlight: Promise<TelegramClient> | null = null;
let restoreAttempt = 0;
let retryAfter = 0;

export class TelegramTransportUnavailableError extends Error {
  readonly code = "TELEGRAM_TRANSPORT_UNAVAILABLE";
  readonly cause?: unknown;

  constructor(message: string, cause?: unknown) {
    super(message);
    this.name = "TelegramTransportUnavailableError";
    this.cause = cause;
  }
}

export class TelegramSessionUnavailableError extends Error {
  readonly code = "TELEGRAM_SESSION_UNAVAILABLE";

  constructor() {
    super("No authorized Telegram session is available. Transport recovery did not delete or modify any saved session.");
    this.name = "TelegramSessionUnavailableError";
  }
}

/**
 * Return a ready Telegram client. When transport recovery leaves no in-memory
 * GramJS client, restore the persisted session. Concurrent callers share one
 * restore attempt; failed network restores are backoff-gated to prevent a
 * thundering herd of repeated 15-second connection attempts.
 */
export async function getReadyTelegramClient(): Promise<TelegramClient> {
  try {
    return await getReadyClient();
  } catch (initialError) {
    const message =
      initialError instanceof Error ? initialError.message : String(initialError);
    if (!NOT_INITIALIZED.test(message) && !isTransientError(initialError)) {
      throw initialError;
    }
    if (restoreInFlight) return restoreInFlight;

    const recovery = (async () => {
      const remaining = retryAfter - Date.now();
      if (remaining > 0) {
        throw new TelegramTransportUnavailableError(
          `Telegram transport recovery is cooling down for another ${Math.ceil(remaining / 1000)}s.`,
          initialError,
        );
      }

      let restored = false;
      let restoreThrown: unknown = null;
      try {
        restored = await restoreSession();
      } catch (error) {
        restoreThrown = error;
      }

      if (restored) {
        restoreAttempt = 0;
        retryAfter = 0;
        try {
          const client = await getReadyClient();
          if (!client.connected) {
            throw new Error("Telegram session restored but the client is not connected.");
          }
          return client;
        } catch (error) {
          if (!isTransientError(error)) throw error;
          restoreThrown = error;
        }
      }

      const networkError = restoreThrown ?? getLastRestoreNetworkError();
      if (networkError) {
        restoreAttempt += 1;
        const delay = Math.min(
          RECOVERY_BACKOFF_MAX_MS,
          RECOVERY_BACKOFF_BASE_MS * 2 ** Math.min(restoreAttempt - 1, 10),
        );
        retryAfter = Date.now() + delay;
        throw new TelegramTransportUnavailableError(
          `Telegram network transport is unavailable; the saved session is preserved. Another recovery attempt is allowed in ${Math.ceil(delay / 1000)}s.`,
          networkError,
        );
      }

      throw new TelegramSessionUnavailableError();
    })();

    restoreInFlight = recovery;
    try {
      return await recovery;
    } finally {
      if (restoreInFlight === recovery) restoreInFlight = null;
    }
  }
}

/** Test-only reset for module-scoped recovery serialization/backoff. */
export function resetReadyClientRecoveryForTests(): void {
  restoreInFlight = null;
  restoreAttempt = 0;
  retryAfter = 0;
}
