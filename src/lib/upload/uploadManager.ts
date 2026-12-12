import { invoke } from "@tauri-apps/api/core";
import { logger } from "@/lib/logger";
import { toast } from "sonner";
import i18n from "@/i18n";

import { useAuthStore } from "../../stores/authStore";
import { useFileStore } from "../../stores/fileStore";
import { isIndexReady } from "../telegram/indexReadiness";
import { useSupportStore } from "../../stores/supportStore";
import { logEvent } from "../events";
import { channelIdKey, getSecret, VAULT_KEY_CHANNEL_ID } from "../secure/vault";
import { enqueueSave } from "../storage/indexQueue";
import {
  findFoldersByPath,
  folderIdForPath,
  loadIndex,
  reconstructMissingFolders,
} from "../storage/metadataStore";
import { normalizeFolderFullPath, normalizeFolderPath } from "../utils";
import { getClient } from "../telegram/client";
import {
  isHashedUploadResult,
  uploadFileToTelegram,
} from "../telegram/uploader";
import { TeleFile, UploadItem } from "../types";
import {
  joinVirtualFolderPath,
  resolveRelativeUploadFolder,
} from "./droppedFiles";
import {
  generateUploadThumbnail,
  seedThumbnailCache,
} from "../files/thumbnails";
import { buildUploadCheckpointKey } from "./uploadCheckpoints";
import {
  cloneTelegramFileMessages,
  computeUploadSourceSha256,
  findUploadDuplicateMatch,
  hasUploadDuplicateSizeCandidate,
  MANUAL_UPLOAD_HASH_CAP_BYTES,
} from "./dedupeCheck";

// ---------------------------------------------------------------------------
// MIME type inference from file extension
// Used when the OS/browser does not provide a MIME type (e.g. Tauri native pick)
// ---------------------------------------------------------------------------
const EXTENSION_MIME_MAP: Record<string, string> = {
  // Images
  jpg: "image/jpeg", jpeg: "image/jpeg", png: "image/png", gif: "image/gif",
  bmp: "image/bmp", webp: "image/webp", svg: "image/svg+xml", tiff: "image/tiff",
  tif: "image/tiff", heic: "image/heic", heif: "image/heif", ico: "image/x-icon",
  psd: "image/vnd.adobe.photoshop", ai: "application/postscript",

  // Videos
  mp4: "video/mp4", mkv: "video/x-matroska", avi: "video/x-msvideo",
  mov: "video/quicktime", wmv: "video/x-ms-wmv", flv: "video/x-flv",
  webm: "video/webm", m4v: "video/x-m4v", "3gp": "video/3gpp",
  mpeg: "video/mpeg", mpg: "video/mpeg",

  // Audio
  mp3: "audio/mpeg", wav: "audio/wav", ogg: "audio/ogg", m4a: "audio/mp4",
  flac: "audio/flac", aac: "audio/aac", wma: "audio/x-ms-wma", opus: "audio/opus",
  amr: "audio/amr",

  // Documents
  pdf: "application/pdf",
  doc: "application/msword",
  docx: "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
  xls: "application/vnd.ms-excel",
  xlsx: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
  ppt: "application/vnd.ms-powerpoint",
  pptx: "application/vnd.openxmlformats-officedocument.presentationml.presentation",
  odt: "application/vnd.oasis.opendocument.text",
  ods: "application/vnd.oasis.opendocument.spreadsheet",
  odp: "application/vnd.oasis.opendocument.presentation",
  epub: "application/epub+zip",
  pages: "application/vnd.apple.pages",
  numbers: "application/vnd.apple.numbers",
  key: "application/vnd.apple.keynote",
  txt: "text/plain",
  md: "text/markdown",
  csv: "text/csv",
  rtf: "application/rtf",

  // Code / Text
  html: "text/html", htm: "text/html", css: "text/css",
  js: "text/javascript", ts: "text/typescript", jsx: "text/javascript",
  tsx: "text/typescript", json: "application/json", xml: "application/xml",
  yaml: "text/yaml", yml: "text/yaml",
  py: "text/x-python", go: "text/x-go", rs: "text/x-rust",
  c: "text/x-c", cpp: "text/x-c++", h: "text/x-c", cs: "text/x-csharp",
  java: "text/x-java-source", rb: "text/x-ruby", sh: "application/x-sh",
  bat: "application/x-bat", ps1: "application/x-powershell",
  sql: "application/sql", ini: "text/plain", conf: "text/plain",

  // Archives
  zip: "application/zip", rar: "application/vnd.rar",
  "7z": "application/x-7z-compressed", tar: "application/x-tar",
  gz: "application/gzip", bz2: "application/x-bzip2",
  xz: "application/x-xz", iso: "application/x-iso9660-image",
  dmg: "application/x-apple-diskimage",
};

function getMimeFromExtension(fileName: string): string {
  const ext = fileName.split(".").pop()?.toLowerCase() ?? "";
  return EXTENSION_MIME_MAP[ext] ?? "application/octet-stream";
}

let uploadCommitChain = Promise.resolve();
let indexSaveDebounceTimer: ReturnType<typeof setTimeout> | null = null;
let activeSavingChannelId: string | null = null;
let winfspRecoveryPromise: Promise<number> | null = null;
const winfspStagesBeingEdited = new Set<string>();

/**
 * Atomically reserve a durable T: stage against queue starts while Explorer
 * has it open. JavaScript handlers run synchronously until their first await,
 * so marking the stage here closes the candidate-selection race.
 */
export function beginWinFspStageEdit(stageId: string): void {
  const queueId = `winfsp-${stageId}`;
  const queued = useFileStore.getState().uploadQueue.find((item) => item.id === queueId);
  if (queued?.status === "uploading") {
    throw new Error("This T: file is already uploading. Wait for write-back to finish before editing it.");
  }
  winfspStagesBeingEdited.add(stageId);
  if (queued && queued.status !== "done") {
    useFileStore.getState().removeFromQueue(queueId);
  }
}

export function endWinFspStageEdit(stageId: string): void {
  winfspStagesBeingEdited.delete(stageId);
}

/**
 * Coalesces/debounces index saves to Telegram during active uploads.
 * If 100 files are uploading, we don't spam Telegram with 100 individual index saves.
 * Instead, we debounce saves while uploads are actively churning, and guarantee
 * a final immediate flush when the queue completes.
 */
export function scheduleUploadIndexSave(channelId: string, immediate = false): void {
  activeSavingChannelId = channelId;
  if (indexSaveDebounceTimer) {
    clearTimeout(indexSaveDebounceTimer);
    indexSaveDebounceTimer = null;
  }

  const runSave = () => {
    indexSaveDebounceTimer = null;
    const targetChannel = activeSavingChannelId || channelId;
    const currentFiles = useFileStore.getState().files;
    if (targetChannel && currentFiles.length > 0) {
      void enqueueSave(targetChannel, currentFiles).catch((err) => {
        logger.warn("[uploadManager] Coalesced index save error:", err);
      });
    }
  };

  const { uploadQueue } = useFileStore.getState();
  const hasMoreUploads = uploadQueue.some((i) => i.status === "uploading" || i.status === "pending");

  if (immediate || !hasMoreUploads) {
    runSave();
  } else {
    indexSaveDebounceTimer = setTimeout(runSave, 1500);
  }
}

/**
 * Serializes the in-memory store commit across parallel uploads.
 * Prevents race conditions where concurrent uploads finish around the same millisecond
 * and overwrite each other's optimistic state array.
 */
async function commitUploadedFileToStore(
  channelId: string,
  newFile: TeleFile,
  replaceExisting = false,
): Promise<TeleFile[]> {
  return new Promise<TeleFile[]>((resolve, reject) => {
    uploadCommitChain = uploadCommitChain
      .catch(() => {})
      .then(async () => {
        try {
          // The bytes are already on Telegram. If the index is not ready we
          // still keep the new entry visible locally; persistence happens once
          // discovery is ready (pending snapshot + healing save cover it).
          let existingFiles = useFileStore.getState().files;
          if (existingFiles.length === 0 && isIndexReady()) {
            try {
              existingFiles = await loadIndex(channelId);
            } catch (err) {
              logger.warn("[uploadManager] Direct loadIndex fallback error:", err);
            }
          }

          // Build optimistic state, replacing the exact virtual path for T:
          // write-back jobs while retaining normal duplicate-by-id/message semantics.
          const targetPath = normalizeFolderFullPath(newFile.folderPath, newFile.name)
            .normalize("NFC")
            .toLocaleLowerCase("en-US");
          const baseFiles = existingFiles.filter((f) => {
            if (
              f.id === newFile.id ||
              (f.messageId && newFile.messageId && Number(f.messageId) === Number(newFile.messageId))
            ) return false;
            if (!replaceExisting) return true;
            const existingPath = normalizeFolderFullPath(f.folderPath, f.name)
              .normalize("NFC")
              .toLocaleLowerCase("en-US");
            return existingPath !== targetPath;
          });
          const rawFiles = [...baseFiles, newFile];

          // Reconstruct parent virtual folders dynamically for any user folder path so they exist in the file tree
          const { healedFiles } = reconstructMissingFolders(rawFiles, channelId);

          useFileStore.getState().setFiles(healedFiles);

          // Schedule debounced / coalesced index persistence to Telegram.
          // `enqueueSave` rejects while the index is not ready; the catch in
          // `runSave` logs it and the healing save after discovery persists it.
          scheduleUploadIndexSave(channelId);

          resolve(healedFiles);
        } catch (err) {
          reject(err);
        }
      });
  });
}

export const SMALL_UPLOAD_BATCH_MAX_BYTES = 2 * 1024 * 1024;
export const MAX_CONCURRENT_SMALL_UPLOADS = 4;
export const MAX_CONCURRENT_LARGE_UPLOADS = 2;

/** Stable, fair ordering: T: write-back jobs first, then ordinary queue order. */
export function prioritizePendingUploads(
  items: UploadItem[],
  nowMs = Date.now(),
): UploadItem[] {
  return items
    .map((item, index) => ({ item, index }))
    .filter(({ item }) =>
      item.status === "pending" &&
      (!item.nextAttemptAt || item.nextAttemptAt <= nowMs)
    )
    .sort((a, b) => {
      const priority = Number(b.item.priority === "foreground") - Number(a.item.priority === "foreground");
      return priority || a.index - b.index;
    })
    .map(({ item }) => item);
}

/** Milliseconds until the next deferred retry, or null when none is scheduled. */
export function nextDeferredUploadRetryMs(
  items: UploadItem[],
  nowMs = Date.now(),
): number | null {
  const next = items
    .filter((item) => item.status === "pending" && (item.nextAttemptAt ?? 0) > nowMs)
    .reduce((value, item) => Math.min(value, item.nextAttemptAt!), Number.POSITIVE_INFINITY);
  return Number.isFinite(next) ? Math.max(250, next - nowMs) : null;
}

let isProcessing = false;
let queueRetryTimer: ReturnType<typeof setTimeout> | null = null;
let queueRetryAtMs = 0;
let floodBackoffUntilMs = 0;

/**
 * Resolves the safe active upload slot ceiling based on item sizes and recent
 * Telegram rate-limit backoff: small-file batches (< 2 MiB) can overlap 4 RPC
 * pipelines, whereas large multi-part files stay capped at 2 to avoid FLOOD_WAIT.
 */
export function resolveMaxConcurrentUploads(
  uploadingItems: Pick<UploadItem, "size">[],
  pendingItems: Pick<UploadItem, "size">[],
  backoffUntilMs: number,
  nowMs = Date.now()
): number {
  if (nowMs < backoffUntilMs) {
    return MAX_CONCURRENT_LARGE_UPLOADS;
  }
  const hasLargeActive = uploadingItems.some(
    (item) => (item.size || 0) >= SMALL_UPLOAD_BATCH_MAX_BYTES
  );
  if (hasLargeActive) {
    return MAX_CONCURRENT_LARGE_UPLOADS;
  }
  const nextPending = pendingItems[0];
  if (nextPending && (nextPending.size || 0) >= SMALL_UPLOAD_BATCH_MAX_BYTES) {
    return MAX_CONCURRENT_LARGE_UPLOADS;
  }
  return MAX_CONCURRENT_SMALL_UPLOADS;
}

function scheduleQueueRetry(delayMs = 5000): void {
  const targetAt = Date.now() + Math.max(0, delayMs);
  if (queueRetryTimer && queueRetryAtMs <= targetAt) return;
  if (queueRetryTimer) clearTimeout(queueRetryTimer);
  queueRetryAtMs = targetAt;
  queueRetryTimer = setTimeout(() => {
    queueRetryTimer = null;
    queueRetryAtMs = 0;
    if (!useAuthStore.getState().isAuthenticated) return;
    void processQueue();
  }, Math.max(0, targetAt - Date.now()));
}

// T: stages are bound to the channel that created them. Re-evaluate parked
// items when the user switches accounts instead of routing them to the new one.
useAuthStore.subscribe((state, previous) => {
  if (state.isAuthenticated && state.phoneNumber !== previous.phoneNumber) {
    scheduleQueueRetry(0);
  }
});

/**
 * Triggers the upload queue processor.
 * Starts up to 3 concurrent uploads from 'pending' status.
 */
export async function processQueue(): Promise<void> {
  // If already executing this function, do not overlap
  if (isProcessing) return;
  isProcessing = true;

  try {
    const { uploadQueue, updateQueueItem, bootstrapComplete } =
      useFileStore.getState();

    const allPendingItems = uploadQueue.filter((item) => item.status === "pending");
    const pendingItems = prioritizePendingUploads(allPendingItems);
    const deferredRetryMs = nextDeferredUploadRetryMs(allPendingItems);
    const uploadingItems = uploadQueue.filter((item) => item.status === "uploading");

    // Never start uploads onto an unknown index. Items stay `pending`; the
    // bootstrap retry loop calls processQueue() as soon as discovery is ready.
    if (pendingItems.length > 0 && (!isIndexReady() || !bootstrapComplete)) {
      isProcessing = false;
      return;
    }

    await invoke("log_vault_state", {
      state: `PROCESS_QUEUE: pending=${allPendingItems.length} ready=${pendingItems.length} uploading=${uploadingItems.length} total=${uploadQueue.length}`
    }).catch(() => {});

    // If nothing is uploading or pending, ensure any pending index save is flushed immediately!
    if (uploadingItems.length === 0 && allPendingItems.length === 0 && activeSavingChannelId) {
      scheduleUploadIndexSave(activeSavingChannelId, true);
    }

    const maxConcurrentUploads = resolveMaxConcurrentUploads(
      uploadingItems,
      pendingItems,
      floodBackoffUntilMs
    );
    if (uploadingItems.length >= maxConcurrentUploads || pendingItems.length === 0) {
      isProcessing = false;
      if (pendingItems.length > 0) {
        scheduleQueueRetry(3000);
      } else if (deferredRetryMs !== null) {
        scheduleQueueRetry(deferredRetryMs);
      }
      return;
    }

    await invoke("log_vault_state", { state: "PROCESS_QUEUE: Fetching channelId from vault..." }).catch(() => {});
    let channelId: string | null = null;
    try {
      const { phoneNumber } = useAuthStore.getState();
      if (phoneNumber) {
        channelId = await getSecret(channelIdKey(phoneNumber));
      }
      if (!channelId) {
        channelId = await getSecret(VAULT_KEY_CHANNEL_ID);
      }
      await invoke("log_vault_state", { state: `PROCESS_QUEUE: Fetched channelId = ${channelId}` }).catch(() => {});
    } catch (err: any) {
      await invoke("log_vault_state", {
        state: `PROCESS_QUEUE_VAULT_ERR: ${err?.message || JSON.stringify(err)}`
      }).catch(() => {});
      isProcessing = false;
      scheduleQueueRetry();
      return;
    }

    if (!channelId) {
      toast.error(i18n.t("messages:upload.channelNotConfigured"));
      await invoke("log_vault_state", { state: "PROCESS_QUEUE: channelId is empty/null" }).catch(() => {});
      isProcessing = false;
      return;
    }

    const activeChannelId: string = channelId;

    // Durable T: write-back jobs are pinned to the Telegram channel selected
    // when their stage was created. Do not replay them into a different account
    // after an account switch; leave them pending until their channel is active.
    const channelPendingItems = pendingItems.filter(
      (item) =>
        (!item.telegramChannelId || item.telegramChannelId === activeChannelId) &&
        (!item.winfspStageId || !winfspStagesBeingEdited.has(item.winfspStageId)),
    );

    // Determine how many parallel uploads we can start (max 2 concurrent)
    const openSlots = maxConcurrentUploads - uploadingItems.length;
    const rawCandidates = channelPendingItems.slice(0, openSlots);
    const itemsToStart: typeof pendingItems = [];
    for (const candidate of rawCandidates) {
      if (
        (candidate.size || 0) >= SMALL_UPLOAD_BATCH_MAX_BYTES &&
        uploadingItems.length + itemsToStart.length >= MAX_CONCURRENT_LARGE_UPLOADS
      ) {
        break;
      }
      itemsToStart.push(candidate);
    }

    await invoke("log_vault_state", {
      state: `PROCESS_QUEUE: Starting ${itemsToStart.length} uploads (channel eligible ${channelPendingItems.length})`
    }).catch(() => {});

    if (itemsToStart.length === 0) {
      isProcessing = false;
      return;
    }

    // Recheck edit locks after the awaited diagnostic write. An Explorer open
    // may have reserved a T: stage while this queue pass was suspended.
    const latestQueue = useFileStore.getState().uploadQueue;
    const safeItemsToStart = itemsToStart.flatMap((candidate) => {
      const current = latestQueue.find((item) => item.id === candidate.id);
      if (!current || current.status !== "pending") return [];
      if (current.winfspStageId && winfspStagesBeingEdited.has(current.winfspStageId)) return [];
      if (current.telegramChannelId && current.telegramChannelId !== activeChannelId) return [];
      // Start with the latest item value, not a stale candidate captured before
      // the awaited logger or an Explorer edit/replace operation.
      return [current];
    });
    if (safeItemsToStart.length === 0) {
      isProcessing = false;
      return;
    }

    // Immediately set status to uploading to prevent double processing in concurrent processQueue calls
    for (const item of safeItemsToStart) {
      updateQueueItem(item.id, { status: "uploading", progress: 0 });
    }

    isProcessing = false; // Allow other calls to trigger if needed

    // Start each upload process asynchronously
    for (const item of safeItemsToStart) {
      // Run the upload task
      void (async () => {
        try {
          let fileSource: string | File;

          if (item.file && typeof item.file === "object" && "path" in item.file && item.file.path) {
            fileSource = item.file.path;
          } else if (item.file instanceof File) {
            fileSource = item.file;
          } else if (item.file && "data" in item.file && item.file.data) {
            // Convert byte array to HTML File object
            fileSource = new File([item.file.data as BlobPart], item.name, { type: (item.file as any).type });
          } else {
            throw new Error("No valid file reference or path found.");
          }

          const destinationFolder = normalizeFolderPath(item.folderPath);

          // Telegram does not accept zero-byte media. Preserve an empty T:
          // file as metadata-only so Explorer can create and read it correctly.
          if (item.winfspStageId && item.size === 0) {
            const emptyFile: TeleFile = {
              id: item.id,
              name: item.name,
              size: 0,
              mime: getMimeFromExtension(item.name),
              folderPath: destinationFolder,
              messageId: 0,
              channelId: activeChannelId,
              uploadedAt: Date.now(),
              starred: false,
              trashed: false,
            };
            await commitUploadedFileToStore(activeChannelId, emptyFile, true);
            await enqueueSave(activeChannelId, useFileStore.getState().files);
            await invoke("complete_winfsp_staged_write", {
              stageId: item.winfspStageId,
            });
            updateQueueItem(item.id, {
              status: "done",
              progress: 100,
              nextAttemptAt: undefined,
              error: undefined,
            });
            await invoke("log_vault_state", {
              state: `WINFSP_WRITEBACK_OK stage=${item.winfspStageId} bytes=0`,
            }).catch(() => {});
            return;
          }

          // Ensure Telegram client is connected before starting the upload
          const client = getClient();
          if (!client.connected) {
            await invoke("log_vault_state", {
              state: `UPLOAD_RECONNECT: Client disconnected for item "${item.name}". Reconnecting...`
            }).catch(() => {});
            await client.connect();
          }

          // --- Phase 1: Upload file bytes to Telegram ---
          // Throttle progress updates to ~120ms intervals to avoid
          // flooding the React render cycle on every 512KB chunk.
          // A rolling 3-second window gives a stable speed readout.
          const PROGRESS_THROTTLE_MS = 120;
          const SPEED_WINDOW_MS = 3000;

          let lastDispatchAt = 0;
          // Ring buffer: [timestampMs, bytesAtThatPoint]
          const speedSamples: Array<[number, number]> = [];

          // Resolve MIME early so thumbnail generation knows whether this is a
          // renderable image or browser-playable video.
          const rawMime =
            item.file instanceof File
              ? item.file.type
              : (item.file as any)?.type ?? "";
          const mimeType = rawMime && rawMime !== "application/octet-stream"
            ? rawMime
            : getMimeFromExtension(item.name);

          // Upload new files directly (account vault keys sync via metadata
          // for seamless backward decryption of legacy E2EE files without
          // disabling thumbnails or Telegram media streaming on new uploads).
          const shouldEncrypt = false;
          const encryptionKey: CryptoKey | null = null;
          const encryptionSaltB64: string | null = null;

          // Only pay a pre-upload disk read when an active drive file actually
          // shares the exact byte size & encryption state; otherwise stream SHA-256
          // in a single pass during upload (0ms pre-flight overhead).
          const candidateFiles = useFileStore.getState().files;
          const preHash = hasUploadDuplicateSizeCandidate(
            candidateFiles,
            item.size,
            shouldEncrypt
          )
            ? await computeUploadSourceSha256(fileSource, item.size)
            : null;
          let message: any = null;
          let resolvedHash: string | null = preHash;
          let uploadedSegments = undefined;
          let uploadedEnc = undefined;
          let clonedZeroByte = false;

          if (preHash) {
            const match = findUploadDuplicateMatch(
              useFileStore.getState().files,
              destinationFolder,
              item.name,
              item.size,
              preHash,
              shouldEncrypt
            );

            if (match?.kind === "exact_in_folder") {
              // For a T: write-back stage, the remote bytes already exist.
              // Flush the current catalog before deleting its durable local copy.
              if (item.winfspStageId) {
                await enqueueSave(activeChannelId, useFileStore.getState().files);
                await invoke("complete_winfsp_staged_write", {
                  stageId: item.winfspStageId,
                });
              }
              updateQueueItem(item.id, { status: "done", progress: 100, nextAttemptAt: undefined });
              toast.info(
                i18n.t("messages:upload.duplicateSkipped", {
                  name: item.name,
                  defaultValue: `"${item.name}" already exists in this folder with identical content.`,
                })
              );
              return;
            }

            if (match?.kind === "cloneable") {
              try {
                const cloned = await cloneTelegramFileMessages(
                  activeChannelId,
                  match.existing,
                  destinationFolder,
                  item.name
                );
                message = cloned.message;
                uploadedSegments = cloned.segments;
                uploadedEnc = shouldEncrypt && match.existing.enc
                  ? { ...match.existing.enc }
                  : undefined;
                clonedZeroByte = true;
              } catch (cloneErr) {
                logger.warn(
                  `[uploadManager] Clone failed for ${item.name}, falling back to upload:`,
                  cloneErr
                );
              }
            }
          }

          // Do not upload plaintext image/video thumbnails when E2EE mode is active,
          // and cap thumbnail generation at 3s so backgrounded WebView media decode never stalls upload start.
          const thumbBytes =
            !shouldEncrypt && !clonedZeroByte && fileSource instanceof File
              ? await Promise.race([
                  generateUploadThumbnail(fileSource, item.name, mimeType).catch(() => null),
                  new Promise<null>((resolve) => setTimeout(() => resolve(null), 3000)),
                ])
              : null;

          if (!clonedZeroByte) {
            const sourceKey =
              fileSource instanceof File
                ? fileSource.lastModified
                : typeof fileSource === "string"
                ? fileSource
                : "";
            const checkpointKey = buildUploadCheckpointKey({
              channelId: activeChannelId,
              folderPath: destinationFolder,
              name: item.name,
              size: item.size,
              sourceKey,
            });
            const wantHashInUpload =
              !preHash && (Boolean(item.winfspStageId) || item.size <= MANUAL_UPLOAD_HASH_CAP_BYTES);

            const uploadResult = await uploadFileToTelegram(
              activeChannelId,
              item.name,
              item.size,
              fileSource,
              destinationFolder,
              (uploaded, total) => {
                const now = Date.now();

                // Record sample
                speedSamples.push([now, uploaded]);
                // Prune samples older than the rolling window
                const cutoff = now - SPEED_WINDOW_MS;
                while (speedSamples.length > 1 && speedSamples[0][0] < cutoff) {
                  speedSamples.shift();
                }

                // Compute rolling speed (bytes/s)
                let speed: number | undefined;
                let eta: number | undefined;
                if (speedSamples.length >= 2) {
                  const oldest = speedSamples[0];
                  const dt = (now - oldest[0]) / 1000; // seconds
                  if (dt > 0) {
                    speed = (uploaded - oldest[1]) / dt;
                    const remaining = total - uploaded;
                    eta = speed > 0 ? Math.round(remaining / speed) : undefined;
                  }
                }

                // Throttle state dispatch
                if (now - lastDispatchAt >= PROGRESS_THROTTLE_MS || uploaded >= total) {
                  lastDispatchAt = now;
                  const pct = Math.round((uploaded / total) * 100);
                  updateQueueItem(item.id, {
                    progress: Math.min(pct, 95),
                    uploadedBytes: uploaded,
                    speed,
                    eta,
                    error: undefined,
                  });
                }
              },
              (retryEvent) => {
                if (retryEvent.floodSeconds) {
                  floodBackoffUntilMs = Math.max(
                    floodBackoffUntilMs,
                    Date.now() + Math.max(retryEvent.waitMs, 30_000)
                  );
                }
                const sec = retryEvent.floodSeconds ?? Math.ceil(retryEvent.waitMs / 1000);
                updateQueueItem(item.id, {
                  error: retryEvent.floodSeconds
                    ? `Telegram rate limit: pausing for ${sec}s...`
                    : `Network retry ${retryEvent.attempt}/${retryEvent.maxAttempts} in ${sec}s...`,
                });
              },
              wantHashInUpload,
              thumbBytes,
              {
                checkpointKey,
                allowMultiSegment: true,
                encryptionKey,
                encryptionSaltB64,
                anonymizedFileName: shouldEncrypt ? `${item.id}.tde` : undefined,
              }
            );

            if (isHashedUploadResult(uploadResult)) {
              message = uploadResult.message;
              resolvedHash = resolvedHash || uploadResult.hash;
              uploadedSegments = uploadResult.segments;
              uploadedEnc = uploadResult.enc;
            } else {
              message = uploadResult;
            }
          }

          if (thumbBytes && thumbBytes.length > 0 && message?.id) {
            void seedThumbnailCache(activeChannelId, Number(message.id), thumbBytes).catch(() => {});
          }

          const newFile: TeleFile = {
            id: item.id,
            name: item.name,
            size: item.size,
            mime: mimeType,
            folderPath: destinationFolder,
            messageId: message.id,
            channelId: activeChannelId,
            uploadedAt: Date.now(),
            ...(resolvedHash ? { hash: resolvedHash } : {}),
            ...(uploadedSegments ? { segments: uploadedSegments } : {}),
            ...(uploadedEnc ? { enc: uploadedEnc } : {}),
            starred: false,
            trashed: false,
          };

          // --- Phase 2: Save metadata to store and schedule coalesced index persistence ---
          // The bytes are already on Telegram at this point. Never leave the
          // queue item stuck in "uploading" if the local metadata commit fails;
          // a retry would upload the same bytes again.
          let optimisticFiles: TeleFile[] = [];
          try {
            optimisticFiles = await commitUploadedFileToStore(
              activeChannelId,
              newFile,
              item.replaceExisting === true,
            );
          } catch (indexErr: any) {
            logger.error(`Store commit error for ${item.name}:`, indexErr);
            await invoke("log_vault_state", {
              state: `UPLOAD_STORE_COMMIT_ERR name=${item.name} err=${indexErr?.message ?? indexErr}`,
            }).catch(() => {});
            const current = useFileStore.getState().files;
            const visible = current.some((f) => Number(f.messageId) === Number(message.id));
            if (!visible) {
              try {
                const { healedFiles } = reconstructMissingFolders(
                  [...current, newFile],
                  activeChannelId,
                );
                useFileStore.getState().setFiles(healedFiles);
                scheduleUploadIndexSave(activeChannelId, true);
                optimisticFiles = healedFiles;
              } catch (fallbackErr) {
                logger.error(`Store fallback error for ${item.name}:`, fallbackErr);
              }
            } else {
              optimisticFiles = current;
            }
          }

          if (item.winfspStageId) {
            // The staged file is the durable local copy. Do not remove it until
            // the remote catalog transaction has acknowledged this exact file.
            await enqueueSave(activeChannelId, useFileStore.getState().files);
            await invoke("complete_winfsp_staged_write", {
              stageId: item.winfspStageId,
            });
          }

          updateQueueItem(item.id, {
            status: "done",
            progress: 100,
            nextAttemptAt: undefined,
            error: undefined,
          });
          useSupportStore.getState().incrementUploadCount();
          toast.success(i18n.t("messages:upload.success", { name: item.name }));

          await invoke("log_vault_state", {
            state: `UPLOAD_INDEX_OK name=${item.name} files=${optimisticFiles.length}`,
          }).catch(() => {});
          logEvent({
            type: "file.uploaded",
            payload: { name: item.name, size: Number(newFile.size) || 0 },
          });
        } catch (err: any) {
          logger.error(`Upload error for ${item.name}:`, err);
          await invoke("log_vault_state", {
            state: `UPLOAD_ERR: ${item.name} size=${item.size} err=${err?.message || JSON.stringify(err)}\nStack: ${err?.stack || "no_stack"}`
          }).catch(() => {});
          if (item.winfspStageId) {
            const retryCount = (item.retryCount ?? 0) + 1;
            const delayMs = Math.min(5 * 60_000, 1_000 * (2 ** Math.min(retryCount - 1, 8)));
            updateQueueItem(item.id, {
              status: "pending",
              retryCount,
              nextAttemptAt: Date.now() + delayMs,
              error: `Write-back retained locally; retry ${retryCount} in ${Math.ceil(delayMs / 1000)}s: ${err.message || "upload/index unavailable"}`,
            });
            scheduleQueueRetry(delayMs);
            await invoke("log_vault_state", {
              state: `WINFSP_WRITEBACK_RETRY stage=${item.winfspStageId} attempt=${retryCount} delayMs=${delayMs} reason=${err?.message ?? err}`,
            }).catch(() => {});
          } else {
            updateQueueItem(item.id, {
              status: "error",
              error: err.message || i18n.t("messages:upload.failedFallback"),
            });
            toast.error(i18n.t("messages:upload.failed", { name: item.name, message: err.message || i18n.t("messages:common.unknownError") }));
          }
        } finally {
          // Re-trigger processQueue to pull the next pending items
          void processQueue();
        }
      })();
    }
  } catch (error) {
    logger.error("Failed inside processQueue:", error);
    isProcessing = false;
  } finally {
    // Safety net: always release the lock even if we missed a path
    isProcessing = false;
  }
}

// ─── Index saving ──────────────────────────────────────────────────────────
// Index writes from uploads now go through the shared IndexQueue (see
// enqueueSave above). That queue coalesces concurrent uploads and interleaves
// them with user-driven actions (rename, star, move, etc.) into a single
// Telegram edit, so we no longer maintain a separate pendingIndexFiles /
// flushIndexQueue / scheduleIndexFlush pipeline here.

/**
 * Resets a failed upload item back to `pending` and kicks the queue.
 * Keeps the original File/path reference so no re-picking is required.
 */
export function retryUploadItem(itemId: string): boolean {
  const { uploadQueue, updateQueueItem } = useFileStore.getState();
  const item = uploadQueue.find((entry) => entry.id === itemId);
  if (!item || item.status !== "error") return false;

  updateQueueItem(itemId, {
    status: "pending",
    progress: 0,
    error: undefined,
    speed: undefined,
    eta: undefined,
    uploadedBytes: 0,
  });
  setTimeout(() => {
    void processQueue();
  }, 50);
  return true;
}

/**
 * Resets all failed upload items in the active batch back to `pending` and restarts the queue.
 */
export function retryAllFailedUploads(): number {
  let retried = 0;
  useFileStore.setState((state) => {
    const nextQueue = state.uploadQueue.map((item) => {
      if (item.status !== "error") return item;
      retried++;
      return {
        ...item,
        status: "pending" as const,
        progress: 0,
        error: undefined,
        speed: undefined,
        eta: undefined,
        uploadedBytes: 0,
      };
    });
    return retried > 0 ? { uploadQueue: nextQueue } : state;
  });
  if (retried > 0) {
    setTimeout(() => {
      void processQueue();
    }, 50);
  }
  return retried;
}

export interface NativeCollectedUploadFile {
  abs_path: string;
  name: string;
  size: number;
  relative_path?: string | null;
}

export interface NativeCollectedUploadResult {
  files: NativeCollectedUploadFile[];
  empty_folder_paths: string[];
  skipped_errors: Array<{ path: string; code: string }>;
  truncated: boolean;
}

/**
 * Walks native OS files/folders via Rust (`collect_upload_paths`), creates empty
 * dropped subfolders, and queues all discovered files for streaming upload.
 */
export async function enqueueNativePathsForUpload(
  paths: string[],
  baseFolderOverride?: string
): Promise<void> {
  if (!paths || paths.length === 0) return;

  let scanToastId: string | number | undefined;
  const scanToastTimer = setTimeout(() => {
    scanToastId = toast.loading(
      i18n.t("messages:upload.scanningFolders", {
        defaultValue: "Scanning dropped folders…",
      })
    );
  }, 450);

  let collected: NativeCollectedUploadResult;
  try {
    collected = await invoke<NativeCollectedUploadResult>("collect_upload_paths", {
      paths,
    });
  } catch (err) {
    clearTimeout(scanToastTimer);
    if (scanToastId !== undefined) toast.dismiss(scanToastId);
    logger.error("[uploadManager] Native path scan failed:", err);
    toast.error(
      i18n.t("messages:upload.scanFailed", {
        defaultValue: "Could not read dropped files or folders.",
      })
    );
    return;
  }

  clearTimeout(scanToastTimer);
  if (scanToastId !== undefined) toast.dismiss(scanToastId);

  if (collected.empty_folder_paths.length > 0) {
    await ensureDroppedEmptyFolders(
      collected.empty_folder_paths,
      baseFolderOverride
    ).catch((err) => {
      logger.warn("[uploadManager] Failed to create empty folders:", err);
    });
  }

  if (collected.files.length > 0) {
    const entries: UploadQueueEntry[] = collected.files.map((f) => ({
      name: f.name,
      size: f.size,
      path: f.abs_path,
      type: getMimeFromExtension(f.name),
      relativePath: f.relative_path ?? undefined,
    }));
    addFilesToUploadQueue(entries, baseFolderOverride);
  } else if (collected.empty_folder_paths.length === 0) {
    toast.info(
      i18n.t("messages:upload.nothingToUpload", {
        defaultValue: "No uploadable files or folders found.",
      })
    );
  }

  if (collected.skipped_errors.length > 0) {
    toast.warning(
      i18n.t("messages:upload.skippedUnreadable", {
        count: collected.skipped_errors.length,
        defaultValue: `Skipped ${collected.skipped_errors.length} unreadable item(s).`,
      })
    );
  }

  if (collected.truncated) {
    toast.warning(
      i18n.t("messages:upload.folderTruncated", {
        defaultValue: "Large folder tree reached the maximum scan limit; some entries were skipped.",
      })
    );
  }
}

export interface WinFspStagedWriteInput {
  stageId: string;
  relativePath: string;
  localPath: string;
  size: number;
  updatedAt?: number;
  channelId?: string;
  remotePath?: string;
  renameReplaceIfExists?: boolean;
  readyForUpload?: boolean;
}

type WinFspStageRenameReconciler = (write: WinFspStagedWriteInput) => Promise<void>;
let winfspStageRenameReconciler: WinFspStageRenameReconciler | null = null;

/** Register the frontend catalog reconciler without coupling the upload queue to WinFsp UI code. */
export function registerWinFspStageRenameReconciler(
  reconciler: WinFspStageRenameReconciler,
): () => void {
  winfspStageRenameReconciler = reconciler;
  return () => {
    if (winfspStageRenameReconciler === reconciler) winfspStageRenameReconciler = null;
  };
}

function validateWinFspRelativePath(relativePath: string): string {
  const normalized = relativePath.replace(/\\/g, "/").replace(/^\/+/, "");
  const parts = normalized.split("/").filter(Boolean);
  if (
    parts.length === 0 ||
    parts.some((part) =>
      part === "." ||
      part === ".." ||
      part.includes(":") ||
      /[\u0000-\u001f]/.test(part)
    )
  ) {
    throw new Error("T: write-back path is not a safe relative path.");
  }
  return parts.join("/");
}

/** Enqueue a durable T: write-back record through the same uploader as Drive and Device Backup. */
export function enqueueWinFspStagedWrite(write: WinFspStagedWriteInput): void {
  if (!/^[A-Za-z0-9_-]{1,100}$/.test(write.stageId)) {
    throw new Error("T: write-back staging identifier is invalid.");
  }
  const relativePath = validateWinFspRelativePath(write.relativePath);
  if (!write.localPath || !Number.isFinite(write.size) || write.size < 0) {
    throw new Error("T: write-back staging metadata is invalid.");
  }
  if (!write.channelId) {
    throw new Error("T: staged write is not bound to a Telegram storage channel.");
  }
  if (write.readyForUpload === false) {
    throw new Error("T: existing remote file is not fully materialized in local staging yet.");
  }
  if (write.remotePath && write.remotePath !== write.relativePath) {
    throw new Error("T: remote rename must be reconciled before uploading the staged file.");
  }

  const parts = relativePath.split("/");
  const name = parts.pop()!;
  const folderPath = normalizeFolderPath(parts.length ? `/${parts.join("/")}` : "/");
  const id = `winfsp-${write.stageId}`;
  endWinFspStageEdit(write.stageId);
  const file = {
    name,
    size: Math.floor(write.size),
    path: write.localPath,
    type: getMimeFromExtension(name),
  };
  const { uploadQueue, addManyToQueue, updateQueueItem } = useFileStore.getState();
  const existing = uploadQueue.find((item) => item.id === id);

  if (existing?.status === "uploading") {
    // Repeated close notifications for the same handle are coalesced.
    return;
  }
  if (existing) {
    updateQueueItem(id, {
      name,
      size: Math.floor(write.size),
      file,
      folderPath,
      status: "pending",
      progress: 0,
      error: undefined,
      nextAttemptAt: undefined,
      priority: "foreground",
      replaceExisting: true,
      winfspStageId: write.stageId,
      telegramChannelId: write.channelId,
    });
  } else {
    addManyToQueue([{
      id,
      name,
      size: Math.floor(write.size),
      progress: 0,
      status: "pending",
      file,
      folderPath,
      priority: "foreground",
      replaceExisting: true,
      winfspStageId: write.stageId,
      telegramChannelId: write.channelId,
    }]);
  }

  void invoke("log_vault_state", {
    state: `WINFSP_WRITEBACK_QUEUED stage=${write.stageId} path=${relativePath} bytes=${Math.floor(write.size)}`,
  }).catch(() => {});
  scheduleQueueRetry(25);
}

/**
 * Requeue durable T: stages left behind by an app or network interruption.
 * A single-flight guard prevents StrictMode, startup recovery, and the manual
 * Mount T: action from scanning/enqueuing the same staging directory at once.
 * Queue item IDs are stable per stage, so subsequent explicit recovery remains
 * idempotent as well.
 */
export function recoverPendingWinFspWrites(): Promise<number> {
  if (winfspRecoveryPromise) return winfspRecoveryPromise;

  const recovery = (async () => {
    const { phoneNumber } = useAuthStore.getState();
    let activeChannelId: string | null = null;
    if (phoneNumber) {
      // Never fall back to the global vault key while an account is selected:
      // that key may still reference another account's storage channel.
      activeChannelId = await getSecret(channelIdKey(phoneNumber)).catch(() => null);
    } else {
      activeChannelId = await getSecret(VAULT_KEY_CHANNEL_ID).catch(() => null);
    }
    if (!activeChannelId) {
      logger.warn("[uploadManager] T: write-back recovery skipped: no active Telegram storage channel.");
      return 0;
    }

    const writes = await invoke<WinFspStagedWriteInput[]>("list_winfsp_pending_writes");
    const eligible = writes.filter((write) => write.channelId === activeChannelId);
    const skipped = writes.length - eligible.length;
    if (skipped > 0) {
      logger.warn(
        `[uploadManager] Preserved ${skipped} unbound or other-account T: stage(s); only the active Telegram channel is resumed.`,
      );
      void invoke("log_vault_state", {
        state: `WINFSP_RECOVERY_CHANNEL_FILTER active=${activeChannelId} resumed=${eligible.length} preserved=${skipped}`,
      }).catch(() => {});
    }
    let recovered = 0;
    let preserved = 0;
    for (const write of eligible) {
      if (write.readyForUpload === false) {
        preserved += 1;
        continue;
      }
      if (write.remotePath && write.remotePath !== write.relativePath) {
        if (!winfspStageRenameReconciler) {
          logger.warn(
            `[uploadManager] T: stage ${write.stageId} has a pending catalog rename; preserving its local copy until the catalog reconciler is registered.`,
          );
          preserved += 1;
          continue;
        }
        try {
          await winfspStageRenameReconciler(write);
          await invoke("complete_winfsp_staged_rename", {
            stageId: write.stageId,
            expectedRemotePath: write.remotePath,
          });
          write.remotePath = write.relativePath;
          write.renameReplaceIfExists = false;
        } catch (error) {
          preserved += 1;
          logger.warn(
            `[uploadManager] Kept T: stage ${write.stageId} locally; its remote rename is still pending.`,
            error,
          );
          void invoke("log_vault_state", {
            state: `WINFSP_RENAME_RECOVERY_PENDING stage=${write.stageId} from=${write.remotePath} to=${write.relativePath} error=${error instanceof Error ? error.message : String(error)}`,
          }).catch(() => {});
          continue;
        }
      }
      enqueueWinFspStagedWrite(write);
      recovered += 1;
    }
    if (preserved > 0) {
      void invoke("log_vault_state", {
        state: `WINFSP_RECOVERY_PRESERVED stages=${preserved} recovered=${recovered}`,
      }).catch(() => {});
    }
    return recovered;
  })();

  winfspRecoveryPromise = recovery;
  void recovery.finally(() => {
    if (winfspRecoveryPromise === recovery) winfspRecoveryPromise = null;
  }).catch(() => {});
  return recovery;
}

/** Create a directory from T: and wait for its metadata transaction to commit. */
export async function createWinFspDirectory(relativePath: string): Promise<void> {
  const safePath = validateWinFspRelativePath(relativePath);
  const { phoneNumber } = useAuthStore.getState();
  let channelId: string | null = null;
  if (phoneNumber) {
    channelId = await getSecret(channelIdKey(phoneNumber)).catch(() => null);
  }
  if (!channelId) channelId = await getSecret(VAULT_KEY_CHANNEL_ID).catch(() => null);
  if (!channelId) throw new Error("Telegram storage channel is not configured.");
  if (!isIndexReady()) throw new Error("TeleDrive index is not ready; directory creation is not yet safe.");

  await ensureDroppedEmptyFolders([safePath], "/");
  await enqueueSave(channelId, useFileStore.getState().files);
}

type UploadQueueInput =
  | File
  | { name: string; size: number; path: string; type: string; relativePath?: string };

export type UploadQueueEntry =
  | UploadQueueInput
  | { file: File; relativePath?: string };

function isWrappedUploadEntry(
  entry: UploadQueueEntry
): entry is { file: File; relativePath?: string } {
  return (
    typeof entry === "object" &&
    entry !== null &&
    "file" in entry &&
    entry.file instanceof File
  );
}

/**
 * Ensures empty dropped subfolders (which contain 0 files and therefore would
 * not otherwise trigger `reconstructMissingFolders`) are created in the drive.
 */
export async function ensureDroppedEmptyFolders(
  emptyRelativeFolderPaths: string[],
  baseFolderOverride?: string
): Promise<void> {
  if (!emptyRelativeFolderPaths || emptyRelativeFolderPaths.length === 0) return;
  const { phoneNumber } = useAuthStore.getState();
  let channelId: string | null = null;
  if (phoneNumber) {
    channelId = await getSecret(channelIdKey(phoneNumber)).catch(() => null);
  }
  if (!channelId) {
    channelId = await getSecret(VAULT_KEY_CHANNEL_ID).catch(() => null);
  }
  if (!channelId) return;

  const baseFolder = normalizeFolderPath(
    baseFolderOverride ?? useFileStore.getState().currentFolder
  );

  await new Promise<void>((resolve) => {
    uploadCommitChain = uploadCommitChain
      .catch(() => {})
      .then(async () => {
        const currentFiles = useFileStore.getState().files;
        const existingFolderPaths = new Set<string>();
        for (const f of currentFiles) {
          if (f.mime === "inode/directory" || f.mime === "application/x-directory") {
            existingFolderPaths.add(normalizeFolderFullPath(f.folderPath, f.name));
          }
        }
        let nextFiles = [...currentFiles];
        let mutated = false;

        for (const relFolder of emptyRelativeFolderPaths) {
          const fullTarget = joinVirtualFolderPath(baseFolder, relFolder);
          if (fullTarget === "/") continue;
          const segments = fullTarget.split("/").filter(Boolean);
          let curParent = "/";
          for (const seg of segments) {
            const candidateFull = curParent === "/" ? `/${seg}` : `${curParent}/${seg}`;
            if (
              !existingFolderPaths.has(candidateFull) &&
              findFoldersByPath(nextFiles, candidateFull).length === 0
            ) {
              existingFolderPaths.add(candidateFull);
              nextFiles.push({
                id: folderIdForPath(candidateFull),
                name: seg,
                size: 0,
                mime: "inode/directory",
                folderPath: curParent,
                messageId: 0,
                channelId,
                uploadedAt: Date.now(),
                starred: false,
                trashed: false,
              });
              mutated = true;
            }
            curParent = candidateFull;
          }
        }

        if (mutated) {
          useFileStore.getState().setFiles(nextFiles);
          scheduleUploadIndexSave(channelId);
        }
        resolve();
      });
  });
}

/**
 * Enqueues a list of files and starts the upload processing queue.
 * Preserves relative folder hierarchies from `webkitRelativePath` (folder
 * picker) or `relativePath` (recursive drag-and-drop).
 */
export function addFilesToUploadQueue(
  files: UploadQueueEntry[],
  baseFolderOverride?: string
) {
  const { addManyToQueue, currentFolder } = useFileStore.getState();
  const baseFolder = normalizeFolderPath(baseFolderOverride ?? currentFolder);
  const queuedItems: UploadItem[] = [];
  const emptyNames: string[] = [];

  for (const entry of files) {
    const rawFile: UploadQueueInput = isWrappedUploadEntry(entry)
      ? entry.file
      : entry;
    const explicitRel = "relativePath" in entry ? entry.relativePath : undefined;
    const webkitRel =
      rawFile instanceof File
        ? (rawFile as File & { webkitRelativePath?: string }).webkitRelativePath
        : undefined;
    const destinationFolder = resolveRelativeUploadFolder(
      baseFolder,
      explicitRel || webkitRel
    );
    const normalizedName = rawFile.name ? rawFile.name.normalize("NFC") : rawFile.name;

    if (rawFile.size === 0) {
      emptyNames.push(normalizedName || "file");
      continue;
    }

    queuedItems.push({
      id: Math.random().toString(36).substring(2, 11),
      name: normalizedName,
      size: rawFile.size,
      progress: 0,
      status: "pending",
      file: rawFile,
      folderPath: destinationFolder,
    });
  }

  if (emptyNames.length === 1) {
    toast.error(i18n.t("messages:upload.emptyFile", { name: emptyNames[0] }), {
      duration: 4000,
    });
  } else if (emptyNames.length > 1) {
    toast.error(
      i18n.t("messages:upload.emptyFilesSkipped", {
        count: emptyNames.length,
        name: emptyNames[0],
        defaultValue: `${emptyNames.length} empty (0-byte) files were skipped (Telegram does not accept 0-byte files).`,
      }),
      { duration: 5000 }
    );
  }

  if (queuedItems.length > 0) {
    addManyToQueue(queuedItems);
    // Trigger processor shortly after batch enqueue completes
    setTimeout(() => {
      void processQueue();
    }, 50);
  }
}
