import { logger } from "@/lib/logger";
import { reconnectAfterTransportError } from "./client";
/**
 * Telegram rate-limit (FLOOD_WAIT_X) and transient-error helpers.
 *
 * Used by uploader, downloader, and the IndexQueue so that FLOOD_WAIT
 * handling is consistent across every Telegram call site.
 *
 * Telegram returns FLOOD_WAIT_X in two flavors:
 *   - As an RPC error: err.message === "A wait of X seconds is required (caused by ...)"
 *   - As an explicit error class name like FLOOD_WAIT_30
 *   - Sometimes embedded in `err.seconds` (GramJS error object)
 *
 * Telegram's requested duration is authoritative. Never shorten it locally:
 * retries that occur before the server deadline create another FLOOD_WAIT
 * response and can trap the application in a repeated cooldown cycle.
 *
 * Waiting happens asynchronously in background retry queues, so a long
 * server deadline does not freeze the UI.
 */

/**
 * Collect every useful error field. GramJS errors can expose a generic
 * `message` while putting the actionable RPC text in `errorMessage` or
 * `error.errorMessage`. Looking at only the first truthy field can turn a
 * retryable network/FLOOD_WAIT into a permanent file failure.
 */
function telegramErrorText(err: any): string {
  if (typeof err === "string") return err;
  if (!err) return "";

  const parts = [
    err.message,
    err.errorMessage,
    err.error?.errorMessage,
    err.error?.message,
    err.code,
    err.errorCode,
    err.name,
    err.constructor?.name,
  ].filter((part): part is string => typeof part === "string" && part.length > 0);

  return [...new Set(parts)].join(" | ");
}

/**
 * Returns the FLOOD_WAIT delay (in seconds) Telegram is asking for, or null
 * if this error is not a FLOOD_WAIT.
 */
export function parseFloodWaitSeconds(err: any): number | null {
  if (!err) return null;

  // GramJS may place the authoritative number on either the outer or nested error.
  for (const seconds of [err.seconds, err.error?.seconds]) {
    if (typeof seconds === "number" && Number.isFinite(seconds) && seconds > 0) {
      return Math.ceil(seconds);
    }
  }

  const msg = telegramErrorText(err);
  // "A wait of X seconds is required"
  const m1 = /A wait of (\d+) seconds? is required/i.exec(msg);
  if (m1) return Math.max(1, parseInt(m1[1], 10));

  // "FLOOD_WAIT_30" or "FLOOD_WAIT (30)"
  const m2 = /FLOOD_WAIT[_ ]+(\d+)/i.exec(msg);
  if (m2) return Math.max(1, parseInt(m2[1], 10));

  return null;
}

/**
 * Legacy helper name retained for callers. This now only normalizes the
 * parsed value; it deliberately does not cap Telegram's server-mandated wait.
 */
export function clampFloodWait(seconds: number): number {
  if (!Number.isFinite(seconds) || seconds <= 0) return 1;
  return Math.ceil(seconds);
}

const TRANSIENT_PATTERNS: RegExp[] = [
  /timeout/i,
  /timed out/i,
  /network/i,
  /fetch/i,
  /socket/i,
  /disconnect(ed)?/i,
  /reset/i,
  /econnreset/i,
  /etimedout/i,
  /enotfound/i,
  /econnrefused/i,
  /handshake/i,
  /abort/i,
  /temporar(y|ily)/i,
  /sharing violation/i,
  /used by another process/i,
  /resource busy/i,
  /try again/i,
  /429/,
  /flood/i,
  /too many/i,
];

/**
 * Returns true if the error is transient (network / rate-limit / timeout)
 * and worth retrying. Returns false for hard errors that should bubble up
 * (auth lost, channel missing, deserialization, etc.).
 */
export function isTransientError(err: any): boolean {
  if (err?.code === "TELEGRAM_TRANSPORT_UNAVAILABLE") return true;
  if (parseFloodWaitSeconds(err) != null) return true;
  const msg = telegramErrorText(err);
  return TRANSIENT_PATTERNS.some((p) => p.test(msg));
}

const HARD_PATTERNS: RegExp[] = [
  /AUTH_KEY_UNREGISTERED/i,
  /SESSION_REVOKED/i,
  /USER_DEACTIVATED/i,
  /CHANNEL_PRIVATE/i,
  /CHAT_WRITE_FORBIDDEN/i,
  /PEER_ID_INVALID/i,
  /INPUT_PEER_INVALID/i,
  /MSG_ID_INVALID/i,
  /MESSAGE_DELETE_FORBIDDEN/i,
  /MESSAGE_EDIT_FORBIDDEN/i,
  /FILE_PARTS_INVALID/i,
  /FILE_ID_INVALID/i,
  /JSON/i, // JSON parse errors in our own code
];

export function isHardError(err: any): boolean {
  if (err?.code === "TELEGRAM_SESSION_UNAVAILABLE") return true;
  // Cancellation is a terminal control-flow signal, never a retryable network fault.
  if (err?.name === "AbortError" || err?.code === "ABORT_ERR") return true;
  const msg = telegramErrorText(err);
  return HARD_PATTERNS.some((p) => p.test(msg));
}

/**
 * Compute the backoff delay for a transient retry.
 *
 * FLOOD_WAIT errors use the time Telegram told us to wait (clamped).
 * Other transient errors use exponential backoff with jitter, capped at 8s.
 */
export function computeRetryDelay(attempt: number, err: any): number {
  const flood = parseFloodWaitSeconds(err);
  if (flood != null) {
    return clampFloodWait(flood) * 1000 + Math.floor(Math.random() * 250);
  }
  const base = Math.min(8000, 500 * Math.pow(2, attempt));
  return base + Math.floor(Math.random() * 250);
}

/**
 * Callback signature for retry events. Fired once per attempt that
 * will be retried (i.e. not on the final attempt or on success). Used
 * by the uploader to surface "Retrying 3/5 (FLOOD_WAIT 30s)" to the
 * progress store, so the BackupProgressOverlay can show the user the
 * upload is making progress instead of looking stuck.
 */
export type TelegramRetryEvent = {
  /** 1-indexed attempt number that just failed. */
  attempt: number;
  /** Total attempts allowed. */
  maxAttempts: number;
  /** Milliseconds we are about to wait before the next attempt. */
  waitMs: number;
  /** Telegram's FLOOD_WAIT, if this retry was triggered by one. */
  floodSeconds: number | null;
  /** The error that just failed. */
  error: any;
};

function createAbortError(): DOMException {
  return new DOMException("Telegram request aborted", "AbortError");
}

const MAX_TIMEOUT_DELAY_MS = 2_147_000_000;

function waitForRetry(delayMs: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(createAbortError());
  const deadline = Date.now() + Math.max(0, delayMs);
  return new Promise((resolve, reject) => {
    let timer: ReturnType<typeof setTimeout> | null = null;
    let settled = false;

    const cleanup = () => {
      if (timer) clearTimeout(timer);
      timer = null;
      signal?.removeEventListener("abort", onAbort);
    };
    const finish = () => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve();
    };
    const onAbort = () => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(createAbortError());
    };
    const scheduleNext = () => {
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        finish();
        return;
      }
      timer = setTimeout(scheduleNext, Math.min(remaining, MAX_TIMEOUT_DELAY_MS));
    };

    signal?.addEventListener("abort", onAbort, { once: true });
    scheduleNext();
  });
}

/**
 * Run `fn` with Telegram-aware retry semantics.
 *
 * - Transient errors (FLOOD_WAIT, timeout, network) → wait the right amount, retry.
 * - Hard errors → throw immediately.
 *
 * @param fn           The async operation to run.
 * @param label        Used in thrown error messages so we know which call failed.
 * @param maxAttempts  Cap on total attempts. Defaults to 5.
 * @param onRetry      Optional callback fired once per transient error.
 * @param signal       Optional cancellation signal for the active retry cycle.
 */
export async function withTelegramRetry<T>(
  fn: () => Promise<T>,
  label: string,
  maxAttempts: number = 5,
  onRetry?: (event: TelegramRetryEvent) => void,
  signal?: AbortSignal,
): Promise<T> {
  let lastErr: any = null;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    if (signal?.aborted) throw createAbortError();
    try {
      return await fn();
    } catch (err: any) {
      if (signal?.aborted) throw createAbortError();
      lastErr = err;
      if (isHardError(err)) {
        // Bubble up hard errors immediately; no point retrying.
        throw err;
      }
      if (!isTransientError(err)) {
        // Unknown/programmer/protocol errors are not evidence of a broken
        // transport. Retrying them only delays the caller and can repeat
        // non-idempotent work without improving the chance of success.
        throw err;
      }
      if (attempt >= maxAttempts) {
        throw new Error(
          `[${label}] Failed after ${maxAttempts} attempts: ${telegramErrorText(err) || String(err)}`
        );
      }
      const delay = computeRetryDelay(attempt, err);
      // eslint-disable-next-line no-console
      logger.warn(
        `[${label}] transient error (attempt ${attempt}/${maxAttempts}); waiting ${Math.round(delay / 100) / 10}s →`,
        err?.message ?? err
      );
      onRetry?.({
        attempt,
        maxAttempts,
        waitMs: delay,
        floodSeconds: parseFloodWaitSeconds(err),
        error: err,
      });
      if (signal?.aborted) throw createAbortError();
      if (
        err?.code !== "TELEGRAM_TRANSPORT_UNAVAILABLE" &&
        /disconnect|socket|network|fetch|timeout|reset/i.test(telegramErrorText(err))
      ) {
        try {
          await reconnectAfterTransportError();
        } catch {
          logger.warn("[TelegramRetry] Forced transport rebuild failed; the next retry will try again.");
        }
      }
      await waitForRetry(delay, signal);
    }
  }
  // Unreachable but keeps the TS compiler happy.
  throw lastErr;
}
