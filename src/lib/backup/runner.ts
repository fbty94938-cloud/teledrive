/**
 * Device backup runner — the orchestrator that does the actual work.
 *
 * Pipeline (driven by `runBackup({triggeredBy})`):
 *   1. Acquire the module-level Promise-chain mutex (Tier 1 — T3.1). Auto-
 *      tick + manual click serialize; the second caller waits.
 *   2. Read the user's source-folder config from the licenseStore.
 *   3. Walk each source folder via the Rust `read_dir_recursive` command.
 *   4. Diff the fresh walk against the local manifest (mtime + size).
 *      If the manifest was corrupt, refuse to upload (Tier 1 — T3.2).
 *   5. Upload changed/new files through a bounded two-file worker pool. Each
 *      successful transfer commits through a serialized manifest/index writer:
 *        a. Persist the manifest (so a crash mid-run doesn't lose progress).
 *        b. Build a TeleFile and write it to the fileStore (Tier 1 — T1.1).
 *        c. enqueueSave the optimistic files array through the shared
 *           IndexQueue (same coalescing/serialization as regular uploads).
 *   6. Post the audit row to the backend at `/api/backup/log` with the
 *      run summary (filesUploaded / filesSkipped / filesFailed / status).
 *
 * Why this isn't a single Tauri command
 * -------------------------------------
 * The work is mostly JS-side because it touches existing pieces:
 * uploadFileToTelegram, fileStore, the index-queue, logEvent. Putting it
 * in Rust would mean re-implementing all of those. Keeping it JS-side is
 * the right level for now.
 *
 * Concurrency / cancellation
 * --------------------------
 * Two layers:
 *   - The Promise-chain mutex (T3.1) serializes concurrent `runBackup`
 *     invocations so they cannot race on file uploads.
 *   - The AbortSignal exposed via `useBackupRunner` stops new upload parts
 *     from being scheduled, drains requests already accepted by Telegram,
 *     persists resumable checkpoints, then exits without starting another file.
 */

import { invoke } from "@tauri-apps/api/core";
import { logger } from "@/lib/logger";
import {
  isHashedUploadResult,
  uploadFileToTelegram,
} from "../telegram/uploader";
import { useFileStore } from "@/stores/fileStore";
import { useLicenseStore } from "@/stores/licenseStore";
import { useAuthStore } from "@/stores/authStore";
import { useBackupProgressStore } from "@/stores/backupProgressStore";
import { getReadyClient } from "../telegram/client";
import { restoreSession } from "../telegram/restoreSession";
import { telegramNetworkTuner } from "../telegram/networkTuning";
import { getSecret, VAULT_KEY_CHANNEL_ID, channelIdKey } from "../secure/vault";
import { logEvent } from "../events";
import {
  appendManifestEntry,
  backupPathKey,
  diffAgainstManifest,
  emptyManifest,
  ensureManifest,
  findManifestEntry,
  guessMimeFromName,
  isManifestCorrupt,
  KEEP_VERSIONS,
  saveManifest,
  updateEntryStats,
  type BackupManifestV2,
  type ManifestEntryV2,
  type ManifestVersion,
  type BackupRunSummary,
} from "./manifest";
import { sanitizeFolderSegment, walkSourceFolders, type WalkResult } from "./walker";
import { isWslNetworkPath } from "./sourceFolders";
import { detectOS, getDeviceName } from "../secure/deviceInfo";
import { acquireWakeLock, releaseWakeLock } from "@/lib/runtime/wakeLock";
import { logVaultState } from "@/lib/runtime/bridge";
import { isHardError, isTransientError, parseFloodWaitSeconds } from "../telegram/rateLimit";
import { isIndexReady, waitForIndexReady } from "../telegram/indexReadiness";
import { folderIdForPath, reconstructMissingFolders } from "../storage/metadataStore";
import { isChannelQueueRateLimited } from "../storage/indexQueue";
import { flushBackupIndexSave, queueBackupIndexSave } from "./indexSave";
import { deleteMessages } from "./telegramOps";
import { isWebRuntime } from "../runtime/bridge";
import { getPlatform, isMobilePlatform } from "@/lib/platform";
import { hasAndroidBackupStoragePermission } from "./androidStorage";
import type { TeleFile } from "../types";
import { buildUploadCheckpointKey, clearUploadRecoveryState } from "../upload/uploadCheckpoints";
import {
  AdaptiveBackupPacer,
  BACKUP_BATCH_SIZE,
  BACKUP_FILE_CONCURRENCY,
} from "./pacing";
import i18n from "@/i18n";

/**
 * Backup retries use a longer, capped exponential backoff than individual
 * MTProto part retries. Once uploadFileToTelegram has exhausted its short
 * per-RPC retries, the runner keeps the same file/checkpoint queued and waits
 * for connectivity instead of marking it failed and skipping the rest.
 */
const BACKUP_RETRY_BASE_MS = 1_000;
const BACKUP_RETRY_MAX_MS = 300_000;

/**
 * Any Telegram upload RPC can receive FLOOD_WAIT, not just the catalog writer.
 * Persist the longest observed per-channel deadline so all workers (including
 * workers already processing a different file) stop issuing more upload RPCs.
 */
const BACKUP_FLOOD_WAIT_KEY_PREFIX = "teledrive_backup_flood_until:";
const backupFloodWaitDeadlines = new Map<string, number>();

/** Reset the module-scoped deadline cache between isolated runner tests. */
export function resetBackupFloodWaitStateForTests(): void {
  backupFloodWaitDeadlines.clear();
}

function backupFloodWaitStorageKey(channelId: string): string {
  return BACKUP_FLOOD_WAIT_KEY_PREFIX + channelId;
}

function getBackupFloodWaitUntil(channelId: string): number {
  let deadline = backupFloodWaitDeadlines.get(channelId) ?? 0;
  try {
    if (typeof localStorage !== "undefined") {
      const stored = Number(localStorage.getItem(backupFloodWaitStorageKey(channelId)));
      if (Number.isFinite(stored) && stored > deadline) deadline = stored;
    }
  } catch {
    // In-memory gating still protects the active process if storage is unavailable.
  }

  if (deadline <= Date.now()) {
    backupFloodWaitDeadlines.delete(channelId);
    try {
      localStorage.removeItem(backupFloodWaitStorageKey(channelId));
    } catch {
      // Expired storage cleanup is best-effort.
    }
    return 0;
  }

  backupFloodWaitDeadlines.set(channelId, deadline);
  return deadline;
}

function isBackupTelegramPaused(channelId: string): boolean {
  return isChannelQueueRateLimited(channelId) ||
    getBackupFloodWaitUntil(channelId) > Date.now();
}

/** Wait without owning a Telegram scheduler slot until persisted cooldowns clear. */
async function waitForBackupTelegramCooldown(
  channelId: string,
  signal?: AbortSignal,
): Promise<boolean> {
  while (!signal?.aborted && isBackupTelegramPaused(channelId)) {
    await interruptibleSleep(250, signal, true);
  }
  return !signal?.aborted;
}

/**
 * Schedule an early backup metadata lookup only after both cooldown sources
 * clear. Recheck after acquiring the global background slot so a newly
 * started FloodWait cannot race the queued request.
 */
async function withBackupTelegramRequest<T>(
  channelId: string,
  signal: AbortSignal | undefined,
  operation: () => Promise<T>,
): Promise<T> {
  while (true) {
    if (!(await waitForBackupTelegramCooldown(channelId, signal))) {
      throw new DOMException("Backup cancelled", "AbortError");
    }
    const release = await telegramNetworkTuner.acquireBackground(signal);
    if (signal?.aborted) {
      release();
      throw new DOMException("Backup cancelled", "AbortError");
    }
    if (isBackupTelegramPaused(channelId)) {
      release();
      continue;
    }
    try {
      return await operation();
    } finally {
      release();
    }
  }
}

function recordBackupFloodWait(channelId: string, seconds: number): number {
  if (!Number.isFinite(seconds) || seconds <= 0) return getBackupFloodWaitUntil(channelId);
  // Add a small safety margin: never schedule another upload at the exact edge
  // of Telegram's server deadline, where clock skew can trigger another wait.
  const requestedUntil = Date.now() + Math.ceil(seconds) * 1_000 + 500;
  const deadline = Math.max(getBackupFloodWaitUntil(channelId), requestedUntil);
  backupFloodWaitDeadlines.set(channelId, deadline);
  try {
    localStorage.setItem(backupFloodWaitStorageKey(channelId), String(deadline));
  } catch {
    // The active process still shares the deadline through the module map.
  }
  return deadline;
}

/**
 * Authentication and channel-permission failures invalidate the entire run.
 * Telegram file/part errors are scoped to the current item: record that item
 * as failed and continue attempting the remaining files.
 */
function isBackupWideFatalError(err: unknown): boolean {
  const value = err as {
    message?: unknown;
    errorMessage?: unknown;
    error?: { errorMessage?: unknown; message?: unknown };
  } | null;
  const messages = [
    value?.message,
    value?.errorMessage,
    value?.error?.errorMessage,
    value?.error?.message,
  ].filter((part): part is string => typeof part === "string" && part.length > 0);
  const message = messages.join(" | ") || String(err ?? "");
  return /AUTH_KEY_UNREGISTERED|AUTH_KEY_INVALID|AUTH_KEY_DUPLICATED|SESSION_REVOKED|USER_DEACTIVATED|CHANNEL_PRIVATE|CHANNEL_INVALID|CHAT_WRITE_FORBIDDEN|CHAT_ADMIN_REQUIRED|PEER_ID_INVALID|INPUT_PEER_INVALID|USER_BANNED_IN_CHANNEL/i.test(message);
}

function describeUploadError(err: unknown): string {
  const value = err as {
    message?: unknown;
    errorMessage?: unknown;
    error?: { errorMessage?: unknown; message?: unknown };
  } | null;
  const messages = [
    value?.message,
    value?.errorMessage,
    value?.error?.errorMessage,
    value?.error?.message,
  ].filter((part): part is string => typeof part === "string" && part.length > 0);
  return messages[0] ?? String(err ?? "Unknown upload error");
}

/**
 * Telegram captions are optional metadata, not the source of truth for
 * folder placement. Deep folder paths stay intact in the durable backup
 * manifest and drive index even when their caption is too long for Telegram.
 */

/**
 * Files above this size are never read locally just to compare a hash.
 * A touch on a 2 GiB+ file uploads on mtime/size change instead. Callers
 * can override this with `RunBackupOptions.hashSizeCapBytes`.
 */
export const DEFAULT_HASH_SIZE_CAP_BYTES = 2 * 1024 * 1024 * 1024;

async function hashLocalFile(absPath: string): Promise<string> {
  return invoke<string>("hash_file", { path: absPath });
}

/** Stable 64-bit marker for reconciling an ambiguous Telegram send acknowledgement. */
function buildBackupUploadId(params: {
  channelId: string;
  folderPath: string;
  fileName: string;
  absPath: string;
  size: number;
  mtimeMs: number;
}): string {
  const source = [
    params.channelId,
    params.folderPath,
    params.fileName,
    backupPathKey(params.absPath),
    params.size,
    Math.trunc(params.mtimeMs),
  ].join("\u0000");
  let first = 0x811c9dc5;
  let second = 0x9e3779b9;
  for (let i = 0; i < source.length; i++) {
    const code = source.charCodeAt(i);
    first = Math.imul(first ^ code, 0x01000193);
    second = Math.imul(second ^ (code + i), 0x85ebca6b);
  }
  return `tdb${(first >>> 0).toString(36)}${(second >>> 0).toString(36)}`;
}

/**
 * Sleep that can be cancelled by an AbortSignal. Used by the
 * per-batch breather so a user-initiated cancel doesn't wait up
 * to adaptive breather for the breather to finish.
 */
function interruptibleSleep(
  ms: number,
  signal?: AbortSignal,
  wakeOnOnline = false,
): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve();
    const deadline = Date.now() + Math.max(0, ms);
    const maxTimerDelay = 2_147_000_000;
    let timer: ReturnType<typeof setTimeout> | null = null;
    let settled = false;
    const finish = () => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      timer = null;
      signal?.removeEventListener("abort", finish);
      if (wakeOnOnline && typeof window !== "undefined") {
        window.removeEventListener("online", finish);
      }
      resolve();
    };
    const scheduleNext = () => {
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        finish();
        return;
      }
      timer = setTimeout(scheduleNext, Math.min(remaining, maxTimerDelay));
    };
    signal?.addEventListener("abort", finish, { once: true });
    if (wakeOnOnline && typeof window !== "undefined") {
      window.addEventListener("online", finish, { once: true });
    }
    scheduleNext();
  });
}

function backupRetryDelay(attempt: number): number {
  const exponent = Math.min(20, Math.max(0, attempt - 1));
  const base = Math.min(BACKUP_RETRY_MAX_MS, BACKUP_RETRY_BASE_MS * 2 ** exponent);
  const jitter = Math.floor(Math.random() * Math.min(15_000, Math.max(250, base * 0.2)));
  return base + jitter;
}

/**
 * The backup should survive the network being offline before it starts.
 * Keep waiting with capped backoff; an "online" event wakes the wait early.
 * Hard authentication/channel failures still stop immediately.
 */
async function waitForBackupConnection(signal?: AbortSignal): Promise<boolean> {
  let attempt = 0;
  while (!signal?.aborted) {
    try {
      let client: Awaited<ReturnType<typeof getReadyClient>>;
      try {
        client = await getReadyClient();
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        // The app can render from its saved-account snapshot before the
        // background startup restore has installed the in-memory GramJS
        // client. getReadyClient() waits for an initialization already underway;
        // if no client exists at all, rehydrate the saved session once here.
        if (!/TelegramClient not initialized\. Call initClient first\./i.test(message)) {
          throw err;
        }
        logger.warn(
          "[backup.runner] Telegram client is not initialized; restoring the saved account session before backup.",
        );
        const restored = await restoreSession();
        if (!restored) {
          throw new Error(
            "Telegram's saved session could not be restored. Reconnect your Telegram account, then try the backup again.",
          );
        }
        client = await getReadyClient();
      }
      if (client.connected) {
        useBackupProgressStore.getState().setWaitingUntil(null);
        return true;
      }
      throw new Error("Telegram connection is not yet available");
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      const retryable =
        isTransientError(err) ||
        /telegram connection is not yet available/i.test(message);
      if (isHardError(err) || !retryable) throw err;

      attempt += 1;
      const floodSeconds = parseFloodWaitSeconds(err);
      const waitMs =
        floodSeconds !== null
          ? (floodSeconds + 2) * 1000
          : backupRetryDelay(attempt);
      const until = Date.now() + waitMs;
      useBackupProgressStore.getState().setWaitingUntil(until);
      await interruptibleSleep(waitMs, signal, true);
      useBackupProgressStore.getState().setWaitingUntil(null);
    }
  }
  return false;
}



/**
 * Lightweight extension → MIME lookup. Imported from `./manifest` (the
 * canonical home — same map backs the cold-start manifest-merge path in
 * bootstrap, so live uploads and reconciled entries always agree).
 */

/**
 * Module-level Promise-chain mutex (Tier 1 — T3.1).
 *
 * Serializes `runBackup` calls so concurrent invocations (e.g. auto-tick
 * firing while the user clicked "Run now") don't double-upload the same
 * files. Same shape as `metadataStore.ts` Mutex; kept inline to avoid a
 * cross-module import. The second caller WAITS in the queue rather than
 * being dropped — better than silently dropping a manual run.
 */
class BackupMutex {
  private promise: Promise<void> = Promise.resolve();

  async acquire(): Promise<() => void> {
    let release: () => void;
    const nextPromise = new Promise<void>((resolve) => {
      release = resolve;
    });
    const currentPromise = this.promise;
    this.promise = currentPromise.then(() => nextPromise);
    await currentPromise;
    return release!;
  }
}

const backupMutex = new BackupMutex();

/** What triggered this run. */
export type BackupTrigger = "manual" | "auto";

/** Result of one backup run. */
export interface BackupRunResult {
  triggeredBy: BackupTrigger;
  /** Folder structure root used (e.g. "/TeleDrive Backups/MacBook Pro"). */
  deviceRoot: string;
  /** Total files considered (walked from disk). */
  totalFound: number;
  /** Files actually uploaded this run. */
  filesUploaded: number;
  /** Files skipped because unchanged since last backup. */
  filesSkipped: number;
  /** Files that failed to upload. */
  filesFailed: number;
  /** Local files deleted from disk after backup (auto-delete option). */
  filesDeleted: number;
  /** Source folders that didn't exist on disk anymore. */
  missingFolders: string[];
  /** Audit-row id, if backend POST succeeded. */
  auditJobId: string | null;
  /** Aggregate status. */
  status: BackupRunSummary["status"];
  /** First error message, if any. */
  error: string | null;
  /** Wall-clock duration in ms. */
  durationMs: number;
  /** Unix-ms timestamp when the run finished. */
  finishedAt: number;
}

/** Options for one run. */
export interface RunBackupOptions {
  triggeredBy: BackupTrigger;
  /** Allow the caller to abort the run (e.g. user clicked Cancel). */
  signal?: AbortSignal;
  /** Notified after each successful file upload. */
  onProgress?: (info: { uploaded: number; total: number; currentFile: string }) => void;
  /** Skip local hashing above this size. Defaults to 2 GiB. */
  hashSizeCapBytes?: number;
  changedPaths?: ReadonlySet<string>;
}

/**
 * Resolve the Telegram channel id from the local vault (the same path
 * uploadManager uses). Mirrors that helper inline to avoid a circular
 * import — both modules are loaded on app boot.
 */
async function resolveChannelId(): Promise<string | null> {
  try {
    const phoneNumber = useAuthStore.getState().phoneNumber;
    if (phoneNumber) {
      return await getSecret(channelIdKey(phoneNumber));
    }
    return await getSecret(VAULT_KEY_CHANNEL_ID);
  } catch {
    return null;
  }
}

/**
 * Compute the per-device folder namespace.
 *   /TeleDrive Backups/<sanitized-device-name>/
 *
 * Sanitization (sanitizeFolderSegment) strips Windows-illegal characters
 * and trims to 64 chars. Falls back to "device" if the result is empty
 * (defensive — should never happen given getDeviceName's behavior).
 */
export function buildDeviceFolder(): string {
  const os = detectOS();
  const name = getDeviceName();
  const segment = sanitizeFolderSegment(`${name} (${os})`);
  return `/TeleDrive Backups/${segment}`;
}

/**
 * Run a backup. Wraps the inner body in a module-level Promise-chain mutex
 * (Tier 1 — T3.1) so concurrent callers serialize. Auto-tick + manual click
 * cannot race; the second caller waits in the queue rather than being dropped.
 *
 * After each successful upload (Tier 1 — T1.1), the runner writes the new
 * TeleFile to the in-memory file store AND routes an `enqueueSave` through
 * the shared IndexQueue — exactly the optimistic-merge pattern
 * uploadManager.ts:216-272 uses for regular uploads. Files appear in the
 * file browser IMMEDIATELY (no cold-start dance), and concurrent index
 * writes (backup + user rename) coalesce via the queue's pending slot.
 *
 * If the manifest was corrupt on the last `loadManifest` (sentinel set),
 * the runner short-circuits with `status: "failed"` instead of doing a
 * full re-upload that the dedup helpers can't reason about.
 */
export async function runBackup(opts: RunBackupOptions): Promise<BackupRunResult> {
  const release = await backupMutex.acquire();
  await acquireWakeLock();
  try {
    return await runBackupInner(opts);
  } finally {
    await releaseWakeLock();
    release();
  }
}

async function runBackupInner(opts: RunBackupOptions): Promise<BackupRunResult> {
  const startedAt = Date.now();
  const folders = useLicenseStore.getState().backupFolders ?? { paths: [], excludes: [] };

  const baseResult: BackupRunResult = {
    triggeredBy: opts.triggeredBy,
    deviceRoot: buildDeviceFolder(),
    totalFound: 0,
    filesUploaded: 0,
    filesSkipped: 0,
    filesFailed: 0,
    filesDeleted: 0,
    missingFolders: [],
    auditJobId: null,
    status: "failed",
    error: null,
    durationMs: 0,
    finishedAt: 0,
  };

  if (!folders.paths || folders.paths.length === 0) {
    return {
      ...baseResult,
      error: i18n.t("messages:backup.errors.noFolders"),
      status: "failed",
      durationMs: Date.now() - startedAt,
      finishedAt: Date.now(),
    };
  }

  if (getPlatform() === "android" && !hasAndroidBackupStoragePermission()) {
    return {
      ...baseResult,
      missingFolders: [...folders.paths],
      error: i18n.t("messages:backup.errors.androidStoragePermission"),
      status: "failed",
      durationMs: Date.now() - startedAt,
      finishedAt: Date.now(),
    };
  }

  const rootDisplayBasename = buildRootDisplayNames(folders.paths);
  const channelId = await resolveChannelId();
  if (!channelId) {
    return {
      ...baseResult,
      error: i18n.t("messages:backup.errors.channelNotReady"),
      status: "failed",
      durationMs: Date.now() - startedAt,
      finishedAt: Date.now(),
    };
  }

  // Rehydrate the persisted catalog/upload cooldown before any Telegram
  // bootstrap, manifest-verification, or upload request is allowed to start.
  if (!(await waitForBackupTelegramCooldown(channelId, opts.signal))) {
    return {
      ...baseResult,
      status: "cancelled",
      error: i18n.t("messages:backup.errors.cancelled"),
      durationMs: Date.now() - startedAt,
      finishedAt: Date.now(),
    };
  }

  try {
    const connected = await waitForBackupConnection(opts.signal);
    if (!connected) {
      return {
        ...baseResult,
        status: "cancelled",
        error: i18n.t("messages:backup.errors.cancelled"),
        durationMs: Date.now() - startedAt,
        finishedAt: Date.now(),
      };
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    return {
      ...baseResult,
      error: i18n.t("messages:backup.errors.clientUnreachable", { message: msg }),
      status: "failed",
      durationMs: Date.now() - startedAt,
      finishedAt: Date.now(),
    };
  }

  useBackupProgressStore.getState().setWalking();
  const walk = await walkSourceFolders(folders, { signal: opts.signal });
  void logVaultState(`BACKUP_WALK_DONE files=${walk.files.length} complete=${walk.complete}`);
  if (opts.signal?.aborted || walk.cancelled) {
    return {
      ...baseResult,
      totalFound: walk.files.length,
      status: "cancelled",
      error: i18n.t("messages:backup.errors.cancelled"),
      durationMs: Date.now() - startedAt,
      finishedAt: Date.now(),
    };
  }

  useBackupProgressStore.getState().setPhase("comparing");
  const missingFolders = [
    ...new Set(
      walk.roots
        .filter(
          (r) =>
            r.status === "missing" ||
            r.status === "unreadable" ||
            r.status === "truncated",
        )
        .map((r) => r.path),
    ),
  ];
  const walkHealthy =
    walk.complete &&
    !walk.roots.some(
      (r) =>
        r.status === "missing" ||
        r.status === "unreadable" ||
        r.status === "truncated",
    );

  const verifyMessageIds = async (ids: number[]): Promise<Set<number>> => {
    const messages = await withBackupTelegramRequest(
      channelId,
      opts.signal,
      async () => {
        const client = await getReadyClient();
        return client.getMessages(channelId, { ids });
      },
    );
    const live = new Set<number>();
    for (const message of messages ?? []) {
      const id = Number((message as { id?: unknown })?.id);
      if (Number.isFinite(id) && id > 0) live.add(id);
    }
    return live;
  };

  let manifest: BackupManifestV2;
  let manifestRetryAttempt = 0;
  while (true) {
    try {
      manifest = await ensureManifest(channelId, verifyMessageIds);
      break;
    } catch (err) {
      if (opts.signal?.aborted || (err as any)?.name === "AbortError") {
        return {
          ...baseResult,
          totalFound: walk.files.length,
          missingFolders,
          status: "cancelled",
          error: i18n.t("messages:backup.errors.cancelled"),
          durationMs: Date.now() - startedAt,
          finishedAt: Date.now(),
        };
      }

      const floodSeconds = parseFloodWaitSeconds(err);
      if (floodSeconds !== null) {
        const until = recordBackupFloodWait(channelId, floodSeconds);
        logger.warn(
          `[backup.runner] Telegram asked to wait ${floodSeconds}s while verifying the backup manifest; retrying after ${new Date(until).toISOString()}`,
        );
        useBackupProgressStore.getState().setWaitingUntil(until);
        await interruptibleSleep(until - Date.now(), opts.signal);
        useBackupProgressStore.getState().setWaitingUntil(null);
        if (opts.signal?.aborted) {
          return {
            ...baseResult,
            totalFound: walk.files.length,
            missingFolders,
            status: "cancelled",
            error: i18n.t("messages:backup.errors.cancelled"),
            durationMs: Date.now() - startedAt,
            finishedAt: Date.now(),
          };
        }
        continue;
      }

      if (isTransientError(err)) {
        manifestRetryAttempt++;
        const waitMs = backupRetryDelay(manifestRetryAttempt);
        const until = Date.now() + waitMs;
        logger.warn(
          `[backup.runner] manifest verification unavailable; retrying in ${Math.ceil(waitMs / 1000)}s`,
          err,
        );
        useBackupProgressStore.getState().setWaitingUntil(until);
        await interruptibleSleep(waitMs, opts.signal, true);
        useBackupProgressStore.getState().setWaitingUntil(null);
        if (opts.signal?.aborted) {
          return {
            ...baseResult,
            totalFound: walk.files.length,
            missingFolders,
            status: "cancelled",
            error: i18n.t("messages:backup.errors.cancelled"),
            durationMs: Date.now() - startedAt,
            finishedAt: Date.now(),
          };
        }
        continue;
      }

      const message = err instanceof Error ? err.message : String(err);
      return {
        ...baseResult,
        totalFound: walk.files.length,
        missingFolders,
        error: `Backup paused because its existing manifest could not be verified: ${message}`,
        status: "failed",
        durationMs: Date.now() - startedAt,
        finishedAt: Date.now(),
      };
    }
  }
  if (isManifestCorrupt(channelId)) {
    return {
      ...baseResult,
      totalFound: walk.files.length,
      missingFolders,
      error: i18n.t("messages:backup.errors.manifestCorrupt"),
      status: "failed",
      durationMs: Date.now() - startedAt,
      finishedAt: Date.now(),
    };
  }
  if (!manifest.deviceName) {
    manifest = {
      ...manifest,
      deviceName: getDeviceName(),
      deviceOs: detectOS(),
    };
  }
  // Keep uploading under the folder this manifest already uses, so renaming
  // the computer does not split the backup into two device folders.
  const deviceRoot = resolveDeviceRoot(manifest);
  if (manifest.deviceRoot !== deviceRoot) manifest = { ...manifest, deviceRoot };

  // Record an active-run marker before the first upload. If the app, process,
  // or PC stops unexpectedly, startup catch-up can resume from the durable
  // manifest and the per-file upload checkpoints instead of waiting a full
  // schedule interval.
  const activeRunId =
    `backup-${startedAt.toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
  manifest = {
    ...manifest,
    activeRunId,
    lastAttemptAt: startedAt,
  };
  try {
    manifest.generation = await saveManifest(channelId, manifest);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    logger.error("[backup.runner] could not persist active-run marker; refusing to upload:", err);
    return {
      ...baseResult,
      totalFound: walk.files.length,
      missingFolders,
      error: `Backup paused because its restart marker could not be saved: ${message}`,
      status: "failed",
      durationMs: Date.now() - startedAt,
      finishedAt: Date.now(),
    };
  }

  const hashSizeCap = opts.hashSizeCapBytes ?? DEFAULT_HASH_SIZE_CAP_BYTES;
  const diff = diffAgainstManifest(manifest, walk.files, opts.changedPaths);
  const moveCandidates = new Map<string, typeof diff.missing>();
  if (walkHealthy) {
    for (const item of diff.missing) {
      if (!item.entry.hash || !pickSourceRoot(item.absPath, folders.paths)) continue;
      const key = moveCandidateKey(item.absPath, item.entry.size);
      const matches = moveCandidates.get(key) ?? [];
      matches.push(item);
      moveCandidates.set(key, matches);
    }
  }
  const moves: { from: string; to: string; entry: ManifestEntryV2; file: TeleFile }[] = [];
  const movedPaths = new Set<string>();
  const remoteByMessage = new Map(
    useFileStore.getState().files
      .filter((file) => file.channelId === channelId && !file.trashed && !file.archived)
      .map((file) => [file.messageId, file]),
  );
  let filesUploaded = 0;
  let filesSkipped = diff.unchanged.length;
  let filesFailed = 0;
  let firstError: string | null =
    !walkHealthy && walk.files.length === 0 ? describeWalkFailure(walk) : null;
  let indexPaused = false;
  // Per-source-file attempts remain independent across concurrent workers;
  // the uploader owns the resumable per-part checkpoint for each source path.
  const uploadRetryAttempts = new Map<string, number>();
  const backupPacer = new AdaptiveBackupPacer();

  const indexReady = await waitForIndexReady(8000);
  if (!indexReady) {
    indexPaused = true;
    firstError ??= i18n.t("messages:indexLoad.changesPaused");
  }

  // Publish verified moves and new directories before starting transfers.
  // A large new file must not hold up a catalog-only operation.
  const movedDestinations = new Set<string>();
  if (indexReady && moveCandidates.size) {
    const possibleMoves = diff.toUpload.filter((file) =>
      !findManifestEntry(manifest, file.absPath) && file.size <= hashSizeCap &&
      moveCandidates.has(moveCandidateKey(file.absPath, file.size)));
    for (const [i, file] of possibleMoves.entries()) {
      if (opts.signal?.aborted || !isIndexReady()) break;
      const candidates = moveCandidates.get(moveCandidateKey(file.absPath, file.size))!;
      const available = candidates.filter(({ absPath, entry }) =>
        !movedPaths.has(absPath) && remoteByMessage.has(entry.messageId));
      if (!available.length) continue;
      useBackupProgressStore.getState().setPhase("comparing", i, possibleMoves.length);
      try {
        const hash = await hashLocalFile(file.absPath);
        const matches = available.filter(({ entry }) => entry.hash === hash);
        const match = bestMoveMatch(file.absPath, matches);
        if (!match) continue;
        const target = computeUploadTarget(file, folders.paths, rootDisplayBasename, deviceRoot);
        const remote = remoteByMessage.get(match.entry.messageId)!;
        movedPaths.add(match.absPath);
        movedDestinations.add(file.absPath);
        moves.push({
          from: match.absPath,
          to: file.absPath,
          entry: { ...updateEntryStats(match.entry, file), folderPath: target.folderPath },
          file: { ...remote, name: target.fileName, folderPath: target.folderPath },
        });
        filesSkipped++;
      } catch (err) {
        logger.warn("[backup.runner] Could not verify a moved file:", err);
      }
    }
  }

  let catalogChanged = false;
  if (walkHealthy && !opts.signal?.aborted && isIndexReady() && walk.directories?.length) {
    const stored = useFileStore.getState().files;
    // Drop provisional nested folders left by older scans. The catalog
    // rebuilds folders that contain backed-up files from those file paths.
    const existing = stored.filter((file) => {
      if (file.channelId !== channelId || file.mime !== "inode/directory" || file.messageId !== 0) return true;
      const path = `${file.folderPath}/${file.name}`;
      return !path.startsWith(deviceRoot + "/") ||
        path.slice(deviceRoot.length + 1).split("/").length <= 2 ||
        file.id !== folderIdForPath(path);
    });
    const folderPaths = new Set(existing.filter((file) => file.channelId === channelId &&
      !file.trashed && (file.mime === "inode/directory" || file.mime === "application/x-directory"))
      .map((file) => `${file.folderPath}/${file.name}`));
    const added: TeleFile[] = [];
    for (const dir of walk.directories) {
      try {
        // Publish the root's immediate children promptly. Deeper paths are
        // reconstructed from their moved or uploaded files. Eagerly writing
        // the entire disk tree can flood Telegram before any file is sent.
        const source = pickSourceRoot(dir.absPath, folders.paths);
        if (!source || stripPrefix(dir.absPath, source).replace(/^\/+/g, "").includes("/")) {
          continue;
        }
        const target = computeUploadTarget(
          { ...dir, size: 0, mtimeMs: 0 }, folders.paths, rootDisplayBasename, deviceRoot,
        );
        const path = `${target.folderPath}/${target.fileName}`;
        if (folderPaths.has(path)) continue;
        folderPaths.add(path);
        added.push({
          id: folderIdForPath(path), name: target.fileName, size: 0, mime: "inode/directory",
          folderPath: target.folderPath, channelId, messageId: 0, uploadedAt: Date.now(),
        });
      } catch (error) {
        logger.warn("[backup.runner] Could not represent a local folder:", error);
      }
    }
    if (added.length || existing.length !== stored.length) {
      const { healedFiles } = reconstructMissingFolders([...existing, ...added], channelId);
      const previousIds = new Set(stored.map((file) => file.id));
      if (healedFiles.length !== stored.length || healedFiles.some((file) => !previousIds.has(file.id))) {
        useFileStore.getState().setFiles(healedFiles);
        queueBackupIndexSave(channelId, healedFiles);
        catalogChanged = true;
      }
    }
  }
  if (moves.length && !opts.signal?.aborted && !isIndexReady()) {
    filesSkipped -= moves.length;
    indexPaused = true;
    firstError ??= i18n.t("messages:indexLoad.changesPaused");
  } else if (moves.length && !opts.signal?.aborted) {
    const existing = useFileStore.getState().files;
    const replacements = new Map(moves.map(({ file }) => [file.id, file]));
    const formerAncestors = new Set<string>();
    for (const { from } of moves) {
      let path = manifest.entries[from].folderPath;
      while (path.startsWith(deviceRoot + "/")) {
        formerAncestors.add(path);
        path = path.slice(0, path.lastIndexOf("/"));
      }
    }
    const updated = existing.map((file) => replacements.get(file.id) ?? file);
    const pruned = updated.filter((file) => {
      const path = `${file.folderPath}/${file.name}`;
      return file.channelId !== channelId || !formerAncestors.has(path) ||
        file.mime !== "inode/directory" || file.messageId !== 0 ||
        file.id !== folderIdForPath(path);
    });
    const { healedFiles } = reconstructMissingFolders(pruned, channelId);
    useFileStore.getState().setFiles(healedFiles);
    queueBackupIndexSave(channelId, healedFiles);
    catalogChanged = true;
  }
  if (catalogChanged) {
    useBackupProgressStore.getState().setPhase("saving");
    const saved = await flushBackupIndexSave(channelId);
    if (saved.ok) {
      for (const move of moves) {
        delete manifest.entries[move.from];
        manifest.entries[move.to] = move.entry;
      }
      if (moves.length) {
        manifest.generation = await saveManifest(channelId, manifest);
      }
    } else {
      indexPaused = true;
      filesSkipped -= moves.length;
      filesFailed += moves.length;
      firstError ??= saved.error ?? i18n.t("messages:indexLoad.changesPaused");
    }
  }

  const uploadFiles = diff.toUpload.filter((file) => !movedDestinations.has(file.absPath));
  const totalToUpload = uploadFiles.length;

  // Telegram uploads can complete out of order, but backup manifest and
  // drive-index commits must remain single-writer and durable.
  let manifestCommitTail: Promise<void> = Promise.resolve();
  const commitManifestSerially = async <T>(operation: () => Promise<T>): Promise<T> => {
    const previous = manifestCommitTail;
    let release!: () => void;
    manifestCommitTail = new Promise<void>((resolve) => { release = resolve; });
    await previous;
    try {
      return await operation();
    } finally {
      release();
    }
  };

  let nextFileIndex = 0;
  let stopSchedulingFiles = false;
  let fatalRunError = false;

  // Recheck at the actual file-send boundary as well as before workers claim
  // work. A worker may spend time hashing/comparing a file while another
  // worker's catalog commit enters FLOOD_WAIT.
  const waitForCatalogQueue = async (): Promise<boolean> => {
    while (
      isBackupTelegramPaused(channelId) &&
      !opts.signal?.aborted &&
      !stopSchedulingFiles
    ) {
      await interruptibleSleep(250, opts.signal, true);
    }
    return !opts.signal?.aborted && !stopSchedulingFiles;
  };

  // Gate every MTProto part/finalize request from files that were already
  // running when either the catalog or an upload part received FLOOD_WAIT.
  const waitForCatalogTelegramRequest = async (): Promise<void> => {
    while (isBackupTelegramPaused(channelId) && !opts.signal?.aborted) {
      await interruptibleSleep(250, opts.signal, true);
    }
    if (opts.signal?.aborted) {
      throw new DOMException("Upload aborted", "AbortError");
    }
  };

  const processBackupFile = async (
    file: (typeof walk.files)[number],
    index: number,
  ): Promise<void> => {
    useBackupProgressStore.getState().setPhase("comparing", index, totalToUpload);
    let target: { fileName: string; folderPath: string };
    try {
      target = computeUploadTarget(file, folders.paths, rootDisplayBasename, deviceRoot);
    } catch (err) {
      filesFailed++;
      firstError ??= err instanceof Error ? err.message : String(err);
      return;
    }

    const priorMatch = findManifestEntry(manifest, file.absPath);
    const prior = priorMatch?.entry ?? null;

    if (prior?.hash && file.size <= hashSizeCap) {
      try {
        const localHash = await hashLocalFile(file.absPath);
        if (localHash === prior.hash) {
          const touched = updateEntryStats(prior, { mtimeMs: file.mtimeMs, size: file.size });
          await commitManifestSerially(async () => {
            await appendManifestEntry(channelId, manifest.generation, file.absPath, touched);
            const nextEntries = { ...manifest.entries };
            if (priorMatch && priorMatch.absPath !== file.absPath) delete nextEntries[priorMatch.absPath];
            nextEntries[file.absPath] = touched;
            manifest = { ...manifest, entries: nextEntries };
          });
          filesSkipped++;
          opts.onProgress?.({ uploaded: filesUploaded + filesSkipped + filesFailed, total: totalToUpload, currentFile: target.fileName });
          return;
        }
      } catch (err) {
        logger.warn(`[backup.runner] hash comparison failed for ${target.fileName}; uploading:`, err);
      }
    }

    if (!prior) {
      try {
        const adopted = await adoptExistingUpload(channelId, target.folderPath, target.fileName, file, hashSizeCap);
        if (adopted) {
          await commitManifestSerially(async () => {
            await appendManifestEntry(channelId, manifest.generation, file.absPath, adopted);
            manifest = { ...manifest, entries: { ...manifest.entries, [file.absPath]: adopted } };
          });
          filesSkipped++;
          opts.onProgress?.({ uploaded: filesUploaded + filesSkipped, total: totalToUpload, currentFile: target.fileName });
          return;
        }
      } catch (err) {
        filesFailed++;
        firstError ??= err instanceof Error ? err.message : String(err);
        logger.warn(`[backup.runner] could not adopt existing upload for ${target.fileName}:`, err);
        return;
      }
    }

    if (file.size === 0) {
      filesSkipped++;
      return;
    }

    const hashUpload = file.size <= hashSizeCap;
    const checkpointKey = buildUploadCheckpointKey({
      channelId,
      folderPath: target.folderPath,
      name: target.fileName,
      size: file.size,
      sourceKey: `backup:${file.absPath}:${file.mtimeMs}`,
    });
    const backupUploadId = buildBackupUploadId({
      channelId,
      folderPath: target.folderPath,
      fileName: target.fileName,
      absPath: file.absPath,
      size: file.size,
      mtimeMs: file.mtimeMs,
    });

    while (!opts.signal?.aborted) {
      if (!(await waitForCatalogQueue())) return;
      try {
        opts.onProgress?.({ uploaded: filesUploaded + filesSkipped, total: totalToUpload, currentFile: target.fileName });
        const upload = await uploadFileToTelegram(
          channelId,
          target.fileName,
          file.size,
          file.absPath,
          target.folderPath,
          (sent, total) => useBackupProgressStore.getState().setTransfer(sent, total),
          (e) => {
            if (e.floodSeconds !== null) {
              recordBackupFloodWait(channelId, e.floodSeconds);
            }
            backupPacer.noteFloodWait(e.floodSeconds);
            useBackupProgressStore.getState().setRetry({
              attempt: e.attempt,
              maxAttempts: e.maxAttempts,
              waitMs: e.waitMs,
              floodSeconds: e.floodSeconds,
            });
          },
          hashUpload,
          undefined,
          {
            checkpointKey,
            backupUploadId,
            retainCheckpoint: true,
            signal: opts.signal,
            waitForTelegramUploadPermit: waitForCatalogTelegramRequest,
            isTelegramUploadPermitted: () => !isBackupTelegramPaused(channelId),
          },
        );
        const wrapped = isHashedUploadResult(upload) ? upload : null;
        const message = wrapped ? wrapped.message : upload;
        const contentHash = wrapped?.hash ?? null;
        const segments = wrapped?.segments;
        const messageId = Number((message as { id?: unknown })?.id);
        if (!Number.isFinite(messageId) || messageId <= 0) {
          throw new Error(`upload returned no usable message id: ${JSON.stringify(message).slice(0, 120)}`);
        }

        const { versions, previousMessageIds } = retireVersions(prior ?? undefined, messageId);
        const entry: ManifestEntryV2 = {
          mtimeMs: file.mtimeMs,
          size: file.size,
          messageId,
          folderPath: target.folderPath,
          uploadedAt: new Date().toISOString(),
          ...(contentHash ? { hash: contentHash } : {}),
          ...(segments ? { segments } : {}),
          ...(previousMessageIds.length > 0 ? { previousMessageIds } : {}),
          ...(versions.length > 0 ? { versions } : {}),
        };

        await commitManifestSerially(async () => {
          await appendManifestEntry(channelId, manifest.generation, file.absPath, entry);
          const nextEntries = { ...manifest.entries };
          if (priorMatch && priorMatch.absPath !== file.absPath) delete nextEntries[priorMatch.absPath];
          nextEntries[file.absPath] = entry;
          manifest = { ...manifest, lastAttemptAt: Date.now(), entries: nextEntries };
          clearUploadRecoveryState(checkpointKey);

          const newTeleFile: TeleFile = {
            id: `backup_${messageId}`,
            name: target.fileName,
            size: file.size,
            mime: guessMimeFromName(target.fileName),
            folderPath: target.folderPath,
            messageId,
            channelId,
            uploadedAt: Date.now(),
            ...(contentHash ? { hash: contentHash } : {}),
            ...(segments ? { segments } : {}),
            starred: false,
            trashed: false,
          };
          const replacedIds = new Set([...previousMessageIds, ...versions.map((v) => v.messageId)]);
          const existingFiles = useFileStore.getState().files;
          const kept = existingFiles.filter(
            (f) =>
              !replacedIds.has(Number(f.messageId)) &&
              f.id !== newTeleFile.id &&
              !(f.messageId === messageId && f.channelId === channelId),
          );
          const { healedFiles } = reconstructMissingFolders([...kept, newTeleFile], channelId);
          useFileStore.getState().setFiles(healedFiles);
          queueBackupIndexSave(channelId, healedFiles);
        });

        filesUploaded++;
        backupPacer.noteSuccessfulFile();
        uploadRetryAttempts.delete(file.absPath);
        opts.onProgress?.({ uploaded: filesUploaded + filesSkipped, total: totalToUpload, currentFile: target.fileName });

        const remaining = filesUploaded + filesSkipped < totalToUpload;
        if (remaining && filesUploaded > 0 && filesUploaded % BACKUP_BATCH_SIZE === 0) {
          await interruptibleSleep(backupPacer.delayAfterBatch(), opts.signal);
        }
        return;
      } catch (err) {
        if (opts.signal?.aborted) return;
        const floodSeconds = parseFloodWaitSeconds(err);
        if (isHardError(err)) {
          filesFailed++;
          const message = describeUploadError(err);
          firstError ??= `${target.fileName}: ${message}`;
          if (isBackupWideFatalError(err)) {
            fatalRunError = true;
            stopSchedulingFiles = true;
            logger.error(`[backup.runner] account/channel-level upload failure for ${target.fileName}; stopping new file uploads:`, err);
          } else {
            clearUploadRecoveryState(checkpointKey);
            logger.warn(`[backup.runner] terminal file-specific upload failure for ${target.fileName}; continuing with other files:`, err);
          }
          opts.onProgress?.({ uploaded: filesUploaded + filesSkipped, total: totalToUpload, currentFile: target.fileName });
          return;
        }

        if (floodSeconds !== null) {
          backupPacer.noteFloodWait(floodSeconds);
          // Also publish this deadline to every sibling worker. The uploader's
          // onRetry callback normally records FloodWaits, but its last exhausted
          // retry does not call onRetry before throwing; this catch is the
          // authoritative fallback for that path.
          const until = recordBackupFloodWait(channelId, floodSeconds);
          logger.warn(`[backup.runner] Telegram asked to wait ${floodSeconds}s; pausing all backup traffic until ${new Date(until).toISOString()}`);
          useBackupProgressStore.getState().setWaitingUntil(until);
          await interruptibleSleep(until - Date.now(), opts.signal);
          useBackupProgressStore.getState().setWaitingUntil(null);
          if (opts.signal?.aborted) return;
          continue;
        }

        if (isTransientError(err)) {
          const attempt = (uploadRetryAttempts.get(file.absPath) ?? 0) + 1;
          uploadRetryAttempts.set(file.absPath, attempt);
          const waitMs = backupRetryDelay(attempt);
          const until = Date.now() + waitMs;
          const message = err instanceof Error ? err.message : String(err);
          logger.warn(`[backup.runner] transient upload failure for ${target.fileName}; retry ${attempt} in ${Math.ceil(waitMs / 1000)}s:`, message);
          useBackupProgressStore.getState().setWaitingUntil(until);
          opts.onProgress?.({ uploaded: filesUploaded + filesSkipped, total: totalToUpload, currentFile: target.fileName });
          await interruptibleSleep(waitMs, opts.signal, true);
          useBackupProgressStore.getState().setWaitingUntil(null);
          if (opts.signal?.aborted) return;
          continue;
        }

        filesFailed++;
        const message = err instanceof Error ? err.message : String(err);
        firstError ??= `${target.fileName}: ${message}`;
        logger.warn(`[backup.runner] failed to upload ${target.fileName}:`, message);
        opts.onProgress?.({ uploaded: filesUploaded + filesSkipped, total: totalToUpload, currentFile: target.fileName });
        return;
      }
    }
  };

  const backupFileWorker = async (): Promise<void> => {
    while (!opts.signal?.aborted && !stopSchedulingFiles) {
      if (!isIndexReady()) {
        indexPaused = true;
        stopSchedulingFiles = true;
        firstError ??= i18n.t("messages:indexLoad.changesPaused");
        return;
      }

      // The catalog writer and file uploader share Telegram's account/channel
      // send limits. If the catalog writer receives FLOOD_WAIT, do not keep
      // starting more document sends during that server-mandated cooldown.
      // Let the serialized index queue retry its latest coalesced snapshot;
      // once it commits and clears its retry state, file workers resume.
      if (!(await waitForCatalogQueue())) return;

      const index = nextFileIndex++;
      if (index >= totalToUpload) return;
      await processBackupFile(uploadFiles[index], index);
    }
  };

  const workerCount = indexReady && !indexPaused
    ? Math.min(BACKUP_FILE_CONCURRENCY, totalToUpload)
    : 0;
  await Promise.all(Array.from({ length: workerCount }, () => backupFileWorker()));

  // Already-started workers settle and journal successful uploads before we
  // account for the files that a channel-wide fatal error prevented starting.
  if (fatalRunError) filesFailed += Math.max(0, totalToUpload - nextFileIndex);

  const cancelled = Boolean(opts.signal?.aborted);
  if (!cancelled) useBackupProgressStore.getState().setPhase("saving");
  let status: BackupRunResult["status"];
  if (cancelled) status = "cancelled";
  else if (filesUploaded > 0 && filesFailed > 0) status = "partial";
  else if (filesFailed > 0 || indexPaused) status = "failed";
  else if (!walkHealthy) status = walk.files.length === 0 ? "failed" : "partial";
  else status = "success";

  if (walkHealthy && !cancelled) {
    const seen = new Set(walk.files.map((f) => backupPathKey(f.absPath)));
    for (const [absPath, entry] of Object.entries(manifest.entries)) {
      const missing = !seen.has(backupPathKey(absPath));
      if (entry.sourceMissing !== missing) {
        manifest.entries[absPath] = { ...entry, sourceMissing: missing };
      }
    }
  }

  const finishedAt = Date.now();
  const flush = await flushBackupIndexSave(channelId);
  if (!flush.ok && status !== "cancelled") {
    status = filesUploaded > 0 ? "partial" : "failed";
    firstError ??= flush.error ?? i18n.t("messages:indexLoad.changesPaused");
  }
  const lastSuccessAt =
    flush.ok && !indexPaused && (status === "success" || status === "partial")
      ? finishedAt
      : manifest.lastSuccessAt;
  manifest = {
    ...manifest,
    activeRunId: null,
    lastAttemptAt: finishedAt,
    lastSuccessAt,
    lastResult: {
      status,
      uploaded: filesUploaded,
      skipped: filesSkipped,
      failed: filesFailed,
      missingRoots: missingFolders,
    },
  };
  try {
    manifest.generation = await saveManifest(channelId, manifest);
  } catch (err) {
    logger.warn("[backup.runner] manifest save failed:", err);
  }

  if (flush.ok && status !== "cancelled") {
    await sweepGarbage(channelId, manifest);
  }

  // Only once the index (the drive's file list) is safely saved to Telegram.
  let filesDeleted = 0;
  if (
    flush.ok &&
    !cancelled &&
    !indexPaused &&
    !folders.paths.some(isWslNetworkPath) &&
    useLicenseStore.getState().autoDeleteAfterBackup &&
    !isWebRuntime() &&
    !isMobilePlatform()
  ) {
    filesDeleted = await deleteBackedUpFiles(
      channelId,
      folders.paths,
      walk.files,
      manifest,
      verifyMessageIds,
    );
  }

  if (lastSuccessAt) {
    useFileStore.getState().setLastBackupAt(lastSuccessAt);
  }

  try {
    logEvent({
      type: status === "failed" ? "backup.failed" : "backup.completed",
      payload: {
        uploaded: filesUploaded,
        skipped: filesSkipped,
        failed: filesFailed,
        cancelled: status === "cancelled",
      },
    });
  } catch {
    // logEvent is fire-and-forget.
  }

  return {
    triggeredBy: opts.triggeredBy,
    deviceRoot,
    totalFound: walk.files.length,
    filesUploaded,
    filesSkipped,
    filesFailed,
    filesDeleted,
    missingFolders,
    auditJobId: null,
    status,
    error: firstError,
    durationMs: Date.now() - startedAt,
    finishedAt: Date.now(),
  };
}

function describeWalkFailure(walk: WalkResult): string | null {
  const firstErr = walk.errors[0];
  const errCode = (firstErr?.code ?? "").toLowerCase();
  if (
    errCode === "permission_denied" ||
    errCode.includes("permission") ||
    errCode.includes("restricted")
  ) {
    return getPlatform() === "android"
      ? i18n.t("messages:backup.errors.androidStoragePermission")
      : i18n.t("messages:backup.errors.permissionDenied", {
          path: firstErr?.path ?? "",
        });
  }
  const badRoot = walk.roots.find(
    (r) =>
      r.status === "missing" ||
      r.status === "unreadable" ||
      r.status === "truncated",
  );
  if (badRoot) {
    return i18n.t("messages:backup.errors.folderUnavailable", {
      path: badRoot.path,
    });
  }
  return null;
}

function moveCandidateKey(path: string, size: number): string {
  const name = backupPathKey(path).split("/").pop();
  return `${size}:${name}`;
}

function bestMoveMatch<T extends { absPath: string }>(path: string, candidates: T[]): T | undefined {
  const segments = backupPathKey(path).split("/").reverse();
  let best: T | undefined;
  let bestScore = 0;
  for (const candidate of candidates) {
    const source = backupPathKey(candidate.absPath).split("/").reverse();
    let score = 0;
    while (score < source.length && source[score] === segments[score]) score++;
    if (score > bestScore) {
      bestScore = score;
      best = candidate;
    } else if (score === bestScore) {
      best = undefined;
    }
  }
  return best;
}

function computeUploadTarget(
  file: { absPath: string; relPath: string; size: number; mtimeMs: number },
  roots: string[],
  displayNames: Map<string, string>,
  deviceRoot: string,
): { fileName: string; folderPath: string } {
  const sourceRoot = pickSourceRoot(file.absPath, roots);
  if (!sourceRoot) {
    throw new Error(
      `walker produced a file outside every configured source folder ` +
        `(${file.relPath}); refusing to flatten it under the device root.`,
    );
  }
  const relUnderSource = stripPrefix(file.absPath, sourceRoot);
  const sourceBasename = displayNames.get(sourceRoot) ?? "";
  const relClean = relUnderSource.replace(/^\/+/, "");
  const relSegments = relClean.split("/").filter(Boolean);
  const fileName =
    relSegments.pop() ?? file.absPath.split(/[\\/]/).pop() ?? file.absPath;
  const channelFolderSegments = [sourceBasename, ...relSegments].filter(Boolean);
  const folderPath =
    channelFolderSegments.length > 0
      ? `${deviceRoot}/${channelFolderSegments.join("/")}`
      : deviceRoot;
  return { fileName, folderPath };
}

/**
 * Link a local file to a copy that is already in the channel instead of
 * uploading it again. This keeps a lost or rebuilt manifest (new install,
 * corrupt file) from duplicating the whole backup.
 *
 * A candidate must sit at the same location with the same name and size.
 * When it carries a content hash, the local file must hash the same; without
 * one, it must have been uploaded after the local file was last modified.
 */
async function adoptExistingUpload(
  channelId: string,
  folderPath: string,
  fileName: string,
  file: { absPath: string; size: number; mtimeMs: number },
  hashSizeCap: number,
): Promise<ManifestEntryV2 | null> {
  const candidates = useFileStore
    .getState()
    .files.filter(
      (f) =>
        f.channelId === channelId &&
        f.folderPath === folderPath &&
        f.name === fileName &&
        f.size === file.size &&
        !f.trashed &&
        typeof f.messageId === "number" &&
        f.messageId > 0,
    )
    .sort((a, b) => b.uploadedAt - a.uploadedAt);
  if (candidates.length === 0) return null;

  let localHash: string | null = null;
  if (candidates.some((c) => c.hash) && file.size <= hashSizeCap) {
    try {
      localHash = await hashLocalFile(file.absPath);
    } catch (err) {
      logger.warn(`[backup.runner] could not hash ${fileName} for re-linking:`, err);
    }
  }
  const match = candidates.find((c) =>
    c.hash && localHash ? c.hash === localHash : c.uploadedAt >= file.mtimeMs,
  );
  if (!match) return null;
  return {
    mtimeMs: file.mtimeMs,
    size: file.size,
    messageId: match.messageId,
    folderPath,
    uploadedAt: new Date(match.uploadedAt).toISOString(),
    ...(match.hash ? { hash: match.hash } : {}),
    ...(match.segments ? { segments: match.segments } : {}),
  };
}

/**
 * "Delete from disk after backup": remove local files whose current content
 * is safely in Telegram. A file qualifies only when
 *   - its manifest entry matches its size and modification time (the copy in
 *     Telegram is this exact content, not an older version),
 *   - that copy is in the drive's file list, and
 *   - Telegram confirms the message still exists, checked right now.
 * The native side re-checks each path is inside a backup folder and still
 * unchanged before deleting it. Any verification error deletes nothing.
 */
async function deleteBackedUpFiles(
  channelId: string,
  roots: string[],
  files: { absPath: string; size: number; mtimeMs: number }[],
  manifest: BackupManifestV2,
  verifyMessageIds: (ids: number[]) => Promise<Set<number>>,
): Promise<number> {
  const indexed = new Map(
    useFileStore
      .getState()
      .files.filter((f) => f.channelId === channelId && !f.trashed)
      .map((f) => [Number(f.messageId), f]),
  );
  const candidates = files.filter((f) => {
    const entry = findManifestEntry(manifest, f.absPath)?.entry;
    return (
      entry &&
      f.size > 0 &&
      entry.messageId > 0 &&
      entry.size === f.size &&
      entry.mtimeMs === f.mtimeMs &&
      indexed.has(entry.messageId)
    );
  });
  if (candidates.length === 0) return 0;

  const messageIdsFor = (entry: ManifestEntryV2) => [
    entry.messageId,
    ...(entry.segments ?? indexed.get(entry.messageId)?.segments ?? []).map((part) => part.messageId),
  ];
  const live = new Set<number>();
  try {
    const ids = [...new Set(candidates.flatMap((f) => {
      const entry = findManifestEntry(manifest, f.absPath)?.entry;
      return entry ? messageIdsFor(entry) : [];
    }))];
    for (let i = 0; i < ids.length; i += 100) {
      for (const id of await verifyMessageIds(ids.slice(i, i + 100))) live.add(id);
    }
  } catch (err) {
    logger.warn("[backup.runner] could not confirm copies in Telegram; nothing deleted:", err);
    return 0;
  }
  const confirmed = candidates.filter((f) => {
    const entry = findManifestEntry(manifest, f.absPath)?.entry;
    return Boolean(entry && messageIdsFor(entry).every((id) => live.has(id)));
  });
  if (confirmed.length === 0) return 0;

  try {
    const result = await invoke<{
      deleted: string[];
      skipped: { path: string; reason: string }[];
    }>("delete_backed_up_files", {
      roots,
      files: confirmed.map((f) => ({ path: f.absPath, size: f.size, mtimeMs: f.mtimeMs })),
    });
    if (result.skipped.length > 0) {
      logger.warn(
        `[backup.runner] kept ${result.skipped.length} local file(s):`,
        result.skipped.slice(0, 5),
      );
    }
    logger.info(`[backup.runner] deleted ${result.deleted.length} backed-up file(s) from disk`);
    return result.deleted.length;
  } catch (err) {
    logger.warn("[backup.runner] deleting backed-up files failed:", err);
    return 0;
  }
}

/**
 * Turn the previous upload into a kept version. Versions beyond
 * KEEP_VERSIONS move to `previousMessageIds`, which the sweep deletes.
 */
export function retireVersions(
  prior: ManifestEntryV2 | undefined,
  newMessageId: number,
): { versions: ManifestVersion[]; previousMessageIds: number[] } {
  if (!prior) return { versions: [], previousMessageIds: [] };
  const all: ManifestVersion[] = [
    {
      messageId: prior.messageId,
      size: prior.size,
      uploadedAt: prior.uploadedAt,
      ...(prior.hash ? { hash: prior.hash } : {}),
      ...(prior.segments ? { segments: prior.segments } : {}),
    },
    ...(prior.versions ?? []),
  ].filter(
    (v, index, list) =>
      v.messageId !== newMessageId &&
      list.findIndex((other) => other.messageId === v.messageId) === index,
  );
  const versions = all.slice(0, KEEP_VERSIONS);
  const kept = new Set(versions.map((v) => v.messageId));
  const previousMessageIds = [
    ...all.slice(KEEP_VERSIONS).flatMap((v) => [v.messageId, ...(v.segments ?? []).map((part) => part.messageId)]),
    ...(prior.previousMessageIds ?? []),
  ].filter(
    (id, index, list) =>
      id !== newMessageId && !kept.has(id) && list.indexOf(id) === index,
  );
  return { versions, previousMessageIds };
}

/**
 * The device folder this manifest uploads into. Older manifests did not
 * record it; their entries already show which folder they used.
 */
export function resolveDeviceRoot(manifest: BackupManifestV2): string {
  if (manifest.deviceRoot) return manifest.deviceRoot;
  for (const entry of Object.values(manifest.entries)) {
    const match = /^(\/TeleDrive Backups\/[^/]+)/.exec(entry.folderPath ?? "");
    if (match) return match[1];
  }
  return buildDeviceFolder();
}

async function sweepGarbage(
  channelId: string,
  manifest: BackupManifestV2,
): Promise<void> {
  const ids = new Set<number>();
  for (const entry of Object.values(manifest.entries)) {
    for (const id of entry.previousMessageIds ?? []) ids.add(id);
  }
  for (const item of manifest.garbage) ids.add(item.messageId);
  if (ids.size === 0) return;

  const referenced = new Set(
    useFileStore
      .getState()
      .files.map((f) => Number(f.messageId))
      .filter((id) => Number.isFinite(id)),
  );
  const deletable = [...ids].filter((id) => !referenced.has(id));
  if (deletable.length > 0) {
    try {
      await deleteMessages(channelId, deletable);
    } catch (err) {
      logger.warn(
        `[backup.runner] old-message cleanup failed (${deletable.length} ids):`,
        err,
      );
      return;
    }
  }

  for (const entry of Object.values(manifest.entries)) {
    if (entry.previousMessageIds) delete entry.previousMessageIds;
  }
  manifest.garbage = [];
  try {
    manifest.generation = await saveManifest(channelId, manifest);
  } catch (err) {
    logger.warn("[backup.runner] manifest save after cleanup failed:", err);
  }
}

/** Find which source-root this absPath belongs to. */
function pickSourceRoot(absPath: string, roots: string[]): string | null {
  const normalized = absPath.replace(/\\/g, "/");
  let best: string | null = null;
  for (const r of roots) {
    const rn = r.replace(/\\/g, "/").replace(/\/$/, "");
    if (normalized === rn || normalized.startsWith(rn + "/")) {
      if (!best || rn.length > best.length) best = rn; // longest match wins
    }
  }
  return best;
}

/**
 * Compute the per-source-root display basename used to build the
 * channel-side folder tree under `/TeleDrive Backups/<device>/<display>/`.
 *
 * Defaults to the basename of the root (the user's chosen source folder),
 * matching the existing "mirror the source's own folder name" convention
 * (see the comment at runBackupInner's per-file folderPath computation).
 *
 * When two configured roots share a basename, the SECOND occurrence (and
 * beyond) is prefixed with the parent directory's basename, e.g.:
 *
 *   /Users/me/Documents       → "Documents"
 *   /Volumes/ext/Documents    → "ext-Documents"
 *
 * The map is keyed on the normalized absolute path, so re-running with
 * the same config produces the same display name (idempotent — no drift
 * between backup runs).
 */
function buildRootDisplayNames(roots: string[]): Map<string, string> {
  const map = new Map<string, string>();
  const seenBasenames = new Map<string, number>();
  for (const r of roots) {
    const rn = r.replace(/\\/g, "/").replace(/\/$/, "");
    const parts = rn.split("/").filter(Boolean);
    const base = parts[parts.length - 1] ?? "";
    const display = sanitizeFolderSegment(base);
    // Two-collision prefix: parent basename + "-" + base. Edge case:
    // the root is "/" or has no parent (rare — user can't actually pick
    // that), so we fall back to "root" as the parent label.
    const parent = parts.length >= 2 ? parts[parts.length - 2] : "root";
    const seen = seenBasenames.get(display) ?? 0;
    seenBasenames.set(display, seen + 1);
    if (seen === 0) {
      map.set(rn, display);
    } else {
      map.set(rn, sanitizeFolderSegment(`${parent}-${base}`));
    }
  }
  return map;
}

/** Strip a directory prefix, return the remainder with leading slash. */
function stripPrefix(absPath: string, prefix: string): string {
  const a = absPath.replace(/\\/g, "/");
  const p = prefix.replace(/\\/g, "/").replace(/\/$/, "");
  if (a === p) return "";
  return a.startsWith(p + "/") ? a.slice(p.length) : a;
}

// Re-export for the React hook.
export { emptyManifest };
export type { BackupManifestV2 as BackupManifest };
