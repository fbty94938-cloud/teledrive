import { Api } from "telegram";
import { logger } from "@/lib/logger";
import { getReadyTelegramClient } from "./readyClient";
import { canonicalChannelId } from "./peerId";
// NOTE: we deliberately do NOT import @tauri-apps/plugin-fs here. Its
// `open()` is gated by capability scopes (`fs:allow-open` etc.) — those
// scopes are baked at build time and can't accept the user's arbitrary
// backup source folders. For file-path inputs we read chunks via a Rust
// command (`read_file_chunk`) which has full filesystem access because
// Tauri Rust commands are not subject to the JS plugin-fs scope.
import bigInt from "big-integer";
import { Buffer } from "buffer";
import { invoke } from "@tauri-apps/api/core";
import { withTimeout } from "../storage/metadataStore";
import { parseFloodWaitSeconds, withTelegramRetry } from "./rateLimit";
import {
  isTelegramFloodWaitActive,
  recordTelegramFloodWait,
  waitForTelegramFloodWait,
} from "./floodWaitGate";
import {
  telegramNetworkTuner,
  observeTelegramRequestLatency,
  withTelegramRequestPriority,
} from "./networkTuning";
import { sha256 } from "@noble/hashes/sha256";
import { bytesToHex } from "@noble/hashes/utils";
import i18n from "@/i18n";
import {
  E2EE_BLOCK_SIZE,
  E2EE_FRAME_OVERHEAD,
  E2EE_HEADER_BYTES,
  StreamEncryptor,
  base64ToBytes,
} from "../secure/e2ee";
import {
  clearUploadCheckpoint,
  clearUploadRecoveryState,
  loadUploadCheckpoint,
  loadUploadRecoveryTier,
  MAX_UPLOAD_REPAIR_TIERS,
  saveUploadCheckpoint,
  saveUploadRecoveryTier,
  type UploadCheckpoint,
} from "../upload/uploadCheckpoints";
import { acquireWakeLock, releaseWakeLock } from "@/lib/runtime/wakeLock";
import type { TeleFileEncryption, TeleFileSegment } from "../types";

export const UPLOAD_CHUNK_SIZE = 512 * 1024; // 512 KiB recommended chunk size for Telegram
export const FREE_MAX_FILE_PARTS = 4000; // ~2,000 MiB (1.95 GiB) Telegram non-Premium cap
export const PREMIUM_MAX_FILE_PARTS = 8000; // ~4,000 MiB (3.91 GiB) Telegram Premium cap
// Conservative plaintext segment ceilings aligned cleanly to 512 KiB blocks
// (leaves >= 199 parts headroom below Telegram's cap for E2EE framing overhead).
export const SAFE_FREE_SEGMENT_BYTES = 1_900 * 1024 * 1024;
export const SAFE_PREMIUM_SEGMENT_BYTES = 3_800 * 1024 * 1024;
export const DEFAULT_BIG_PART_CONCURRENCY = 6;
export const MAX_BIG_PART_CONCURRENCY = 6;
export const CLEAN_ACKS_FOR_CONCURRENCY_RECOVERY = 12;

export function nextConcurrencyAfterFlood(current: number): number {
  return Math.max(1, Math.floor(current / 2));
}

export function nextConcurrencyAfterCleanAck(
  current: number,
  target: number,
  cleanAcksSinceDrop: number
): { concurrency: number; cleanAcksSinceDrop: number } {
  if (current >= target) {
    return { concurrency: current, cleanAcksSinceDrop: 0 };
  }
  const nextClean = cleanAcksSinceDrop + 1;
  if (nextClean >= CLEAN_ACKS_FOR_CONCURRENCY_RECOVERY) {
    return {
      concurrency: Math.min(target, current + 1),
      cleanAcksSinceDrop: 0,
    };
  }
  return { concurrency: current, cleanAcksSinceDrop: nextClean };
}

export interface PlannedSegment {
  index: number;
  offset: number;
  size: number;
}

/**
 * Splits `totalSize` into sequential upload segments bounded by `maxSegmentBytes`.
 * Returns a single segment `{ index: 0, offset: 0, size: totalSize }` when no split is needed.
 */
export function planFileSegments(
  totalSize: number,
  maxSegmentBytes: number
): PlannedSegment[] {
  if (totalSize <= 0 || maxSegmentBytes <= 0) return [];
  if (totalSize <= maxSegmentBytes) {
    return [{ index: 0, offset: 0, size: totalSize }];
  }
  const segments: PlannedSegment[] = [];
  let offset = 0;
  let index = 0;
  while (offset < totalSize) {
    const size = Math.min(maxSegmentBytes, totalSize - offset);
    segments.push({ index, offset, size });
    offset += size;
    index++;
  }
  return segments;
}

const CHUNK_SIZE = UPLOAD_CHUNK_SIZE;
const CHUNK_TIMEOUT_MS = 20_000;
const SENDFILE_TIMEOUT_MS = 90_000;
const PREMIUM_CACHE_TTL_MS = 5 * 60 * 1000;

let cachedPremium: { isPremium: boolean | null; checkedAt: number } | null = null;

export function resetCachedPremiumStatus(): void {
  cachedPremium = null;
}

export type UploadSizeValidation =
  | { ok: true; totalParts: number; isBig: boolean }
  | {
      ok: false;
      reason: "empty" | "exceeds_free_limit" | "exceeds_premium_limit";
      totalParts: number;
      maxBytes: number;
    };

/**
 * Validates file size against Telegram's MTProto single-file part limits
 * (4,000 × 512 KiB parts for standard accounts, 8,000 × 512 KiB parts for Premium).
 * When `isPremium === null` (account status could not be determined), 2–4 GiB files
 * are allowed to attempt upload rather than being false-rejected.
 */
export function validateUploadSizeForAccount(
  fileSize: number,
  isPremium: boolean | null
): UploadSizeValidation {
  if (!Number.isFinite(fileSize) || fileSize <= 0) {
    return { ok: false, reason: "empty", totalParts: 0, maxBytes: 0 };
  }
  const totalParts = Math.ceil(fileSize / UPLOAD_CHUNK_SIZE);
  if (totalParts > PREMIUM_MAX_FILE_PARTS) {
    return {
      ok: false,
      reason: "exceeds_premium_limit",
      totalParts,
      maxBytes: PREMIUM_MAX_FILE_PARTS * UPLOAD_CHUNK_SIZE,
    };
  }
  if (isPremium === false && totalParts > FREE_MAX_FILE_PARTS) {
    return {
      ok: false,
      reason: "exceeds_free_limit",
      totalParts,
      maxBytes: FREE_MAX_FILE_PARTS * UPLOAD_CHUNK_SIZE,
    };
  }
  return {
    ok: true,
    totalParts,
    isBig: fileSize > 10 * 1024 * 1024,
  };
}

/**
 * Queries Telegram for the signed-in account's Premium status (cached 5 min).
 * Returns `null` if offline or if the mocked client lacks `getMe()`.
 */
export async function detectAccountIsPremium(
  advanced?: UploadAdvancedOptions,
): Promise<boolean | null> {
  const now = Date.now();
  if (cachedPremium && now - cachedPremium.checkedAt < PREMIUM_CACHE_TTL_MS) {
    return cachedPremium.isPremium;
  }
  try {
    const client = await getReadyTelegramClient() as any;
    if (typeof client?.getMe !== "function") {
      return null;
    }
    const me = advanced?.telegramChannelId || advanced?.backupUploadId
      ? await withTelegramUploadRequestPermit<any>(advanced, () => client.getMe())
      : await withTelegramRequestPriority<any>("interactive", () => client.getMe());
    const isPremium = typeof me?.premium === "boolean" ? me.premium : null;
    cachedPremium = { isPremium, checkedAt: now };
    return isPremium;
  } catch (err) {
    // A backup must not turn Telegram's server cooldown into "unknown
    // account status". Let the runner persist and fan out this FloodWait to
    // every worker; ordinary preflight errors retain the existing null fallback.
    if ((advanced?.telegramChannelId || advanced?.backupUploadId) && parseFloodWaitSeconds(err) !== null) {
      throw err;
    }
    return null;
  }
}

async function readUploadChunk(
  filePathOrFile: string | File,
  isPathInput: boolean,
  start: number,
  end: number
): Promise<Uint8Array> {
  if (isPathInput) {
    // Read the chunk via the Rust command. This bypasses the JS
    // plugin-fs scope restrictions (capability files) which would
    // otherwise reject arbitrary user-picked backup source folders.
    // The Rust side has full filesystem access; we just stream the
    // requested byte range back as a Vec<u8>.
    const rawRes = await invoke<ArrayBuffer | Uint8Array | number[]>("read_file_chunk", {
      path: filePathOrFile as string,
      offset: start,
      length: end - start,
    });
    if (rawRes instanceof Uint8Array) {
      return rawRes;
    }
    return new Uint8Array(rawRes);
  }
  // Read chunk from HTML File object (regular user upload path —
  // file is in the browser's File API, no Rust needed).
  const blobSlice = (filePathOrFile as File).slice(start, end);
  return new Uint8Array(await blobSlice.arrayBuffer());
}

function buildTelegramThumbFile(thumbBytes: Uint8Array): File | Buffer {
  if (typeof File !== "undefined") {
    const copy = new Uint8Array(thumbBytes.length);
    copy.set(thumbBytes);
    return new File([copy.buffer], "thumb.jpg", { type: "image/jpeg" });
  }
  const buf = Buffer.from(thumbBytes);
  return Object.assign(buf, { name: "thumb.jpg" });
}

interface UploadProgressCallback {
  (uploadedBytes: number, totalBytes: number): void;
}

export interface HashedUploadResult {
  message: any;
  hash: string | null;
  segments?: TeleFileSegment[];
  enc?: TeleFileEncryption;
}

export interface UploadAdvancedOptions {
  /** Stable fingerprint key enabling part-level & segment-level checkpoint resume. */
  checkpointKey?: string;
  /** Stable per-source-file marker used to recover ambiguous Telegram send acknowledgements. */
  backupUploadId?: string;
  /** Keep the checkpoint until the backup manifest durably records the Telegram message id. */
  retainCheckpoint?: boolean;
  /** Split files exceeding Telegram single-file caps into sequential messages (default: true). */
  allowMultiSegment?: boolean;
  /** Override segment threshold (for tests). */
  maxSegmentBytesOverride?: number;
  /** Active E2EE AES-GCM master key (enables TDE1 streaming envelope encryption). */
  encryptionKey?: CryptoKey | null;
  /** Abort queued or future RPCs when the owning upload/backup is cancelled. */
  signal?: AbortSignal;
  /** Wait before issuing another Telegram file-part/finalize request (backup FloodWait gate). */
  waitForTelegramUploadPermit?: () => Promise<void>;
  /** Synchronous recheck after acquiring a scheduler slot to close the wait/acquire race. */
  isTelegramUploadPermitted?: () => boolean;
  /** Internal per-channel scope for the shared persisted Telegram FloodWait gate. */
  telegramChannelId?: string;
  /** Public PBKDF2 KDF salt base64 embedded into `TeleFile.enc.s`. */
  encryptionSaltB64?: string | null;
  /** Optional anonymized Telegram document filename when encrypting (e.g., `<id>.tde`). */
  anonymizedFileName?: string;
}

/**
 * Distinguish the hashed wrapper from a raw GramJS message. Regular callers
 * still receive the message object unchanged.
 */
export function isHashedUploadResult(value: unknown): value is HashedUploadResult {
  return (
    Boolean(value) &&
    typeof value === "object" &&
    "message" in (value as Record<string, unknown>) &&
    "hash" in (value as Record<string, unknown>)
  );
}

/**
 * Optional callback fired when a chunk or the finalize step is about
 * to be retried. The backup runner wires this to the progress store
 * so the user sees "Retrying 3/5 — waiting 30s" in the overlay
 * instead of a frozen counter. Optional because the regular upload
 * path doesn't have a progress store equivalent.
 */
export type UploadRetryCallback = (event: {
  attempt: number;
  maxAttempts: number;
  waitMs: number;
  floodSeconds: number | null;
  label: string;
  error: any;
}) => void;

function appendChunkBytes(a: Uint8Array, b: Uint8Array): Uint8Array {
  if (a.length === 0) return b;
  if (b.length === 0) return a;
  const merged = new Uint8Array(a.length + b.length);
  merged.set(a, 0);
  merged.set(b, a.length);
  return merged;
}

const BACKUP_UPLOAD_LOOKUP_TIMEOUT_MS = 5_000;
const TELEGRAM_RANDOM_ID_MODULUS = bigInt(2).pow(63).subtract(1);
const TELEGRAM_RANDOM_ID_SEGMENT_STRIDE = bigInt(1_000_000);

function buildBackupTelegramRandomId(
  backupUploadId: string,
  segmentIndex: number,
): ReturnType<typeof bigInt> {
  const marker = backupUploadId.startsWith("tdb")
    ? backupUploadId.slice(3)
    : backupUploadId;
  // backupUploadId is an opaque stable marker, not guaranteed to be base-36
  // text (the normal tdb_* format contains underscores). Hash the complete
  // marker into a positive numeric namespace instead of parsing user data.
  const digest = bytesToHex(sha256(Buffer.from(marker, "utf8"))).slice(0, 15);
  const base = bigInt(digest, 16);
  return base
    .multiply(TELEGRAM_RANDOM_ID_SEGMENT_STRIDE)
    .add(bigInt(segmentIndex + 1))
    .mod(TELEGRAM_RANDOM_ID_MODULUS)
    .add(1);
}

/**
 * Acquire a Telegram upload slot only after the catalog gate opens. Recheck
 * synchronously after slot acquisition: if the catalog entered cooldown while
 * this task waited in the shared scheduler, release the slot before sleeping.
 * This prevents a long FloodWait from consuming scarce transfer capacity.
 */
async function withTelegramUploadRequestPermit<T>(
  advanced: UploadAdvancedOptions | undefined,
  operation: () => Promise<T>,
  observeLatency = false,
): Promise<T> {
  const priority = advanced?.backupUploadId ? "background" : "foreground";
  const channelId = advanced?.telegramChannelId;
  while (true) {
    if (channelId) {
      const ready = await waitForTelegramFloodWait(channelId, advanced?.signal, "transfer");
      if (!ready) throw new DOMException("Upload aborted", "AbortError");
    }
    await advanced?.waitForTelegramUploadPermit?.();
    if (advanced?.signal?.aborted) {
      throw new DOMException("Upload aborted", "AbortError");
    }

    const releaseSlot = await telegramNetworkTuner.acquire(
      "upload",
      advanced?.signal,
      priority,
    );
    if (advanced?.signal?.aborted) {
      releaseSlot();
      throw new DOMException("Upload aborted", "AbortError");
    }
    if (
      (channelId && isTelegramFloodWaitActive(channelId, "transfer")) ||
      (advanced?.isTelegramUploadPermitted && !advanced.isTelegramUploadPermitted())
    ) {
      releaseSlot();
      continue;
    }

    const startedAt = Date.now();
    let completed = false;
    try {
      const result = await operation();
      completed = true;
      return result;
    } finally {
      releaseSlot();
      if (completed && observeLatency) {
        void observeTelegramRequestLatency(Date.now() - startedAt);
      }
    }
  }
}

async function sendBackupDocumentWithStableRandomId(params: {
  channelId: string;
  file: Api.TypeInputFile;
  fileName: string;
  caption?: string;
  backupUploadId: string;
  segmentIndex: number;
  thumbFile?: File | Buffer;
  advanced?: UploadAdvancedOptions;
}): Promise<any> {
  const client = await getReadyTelegramClient() as any;
  const peer: any = await withTelegramUploadRequestPermit<any>(
    params.advanced,
    () => client.getInputEntity(canonicalChannelId(params.channelId)),
  );
  const uploadedThumb: Api.TypeInputFile | undefined = params.thumbFile
    ? await withTelegramUploadRequestPermit<Api.TypeInputFile>(
        params.advanced,
        () => client.uploadFile({ file: params.thumbFile, workers: 1 }) as Promise<Api.TypeInputFile>,
      )
    : undefined;
  const request = new Api.messages.SendMedia({
    peer,
    media: new Api.InputMediaUploadedDocument({
      file: params.file,
      mimeType: "application/octet-stream",
      attributes: [
        new Api.DocumentAttributeFilename({ fileName: params.fileName }),
      ],
      ...(uploadedThumb ? { thumb: uploadedThumb } : {}),
      forceFile: true,
    }),
    message: params.caption ?? "",
    randomId: buildBackupTelegramRandomId(
      params.backupUploadId,
      params.segmentIndex,
    ),
    entities: [],
  });
  const updates = await withTelegramUploadRequestPermit(
    params.advanced,
    () => client.invoke(request),
    true,
  );
  // GramJS uses this exact response mapper internally after sendFile's
  // messages.SendMedia call. Keep it so update variants resolve to a Message.
  return client._getResponseMessage(request, updates, peer);
}

function backupSegmentIndexFromMessage(message: any, backupUploadId: string): number | null {
  const caption = String(message?.message ?? message?.text ?? "");
  const prefix = caption.startsWith("teledrive_file:")
    ? "teledrive_file:"
    : caption.startsWith("teledrive_file_part:")
      ? "teledrive_file_part:"
      : null;
  if (!prefix) return null;
  try {
    const metadata = JSON.parse(caption.slice(prefix.length));
    if (metadata?.backupId !== backupUploadId) return null;
    const index = Number(metadata.seg ?? 0);
    return Number.isInteger(index) && index >= 0 ? index : null;
  } catch {
    return null;
  }
}

/**
 * Telegram's sendMedia acknowledgement can be lost after the message is
 * committed. Search by a stable backup marker before retrying finalization,
 * so a retry adopts the already-created message instead of sending a duplicate.
 */
async function findCommittedBackupSegment(
  channelId: string,
  backupUploadId: string,
  segmentIndex: number,
  advanced?: UploadAdvancedOptions,
): Promise<any | null> {
  const messages = await withTimeout(
    withTelegramUploadRequestPermit(
      advanced,
      () => getReadyTelegramClient().then((client) => client.getMessages(canonicalChannelId(channelId), {
        search: backupUploadId,
        limit: 20,
      })),
    ),
    BACKUP_UPLOAD_LOOKUP_TIMEOUT_MS,
    "client.getMessages(backup upload reconciliation)",
  );
  return (messages ?? []).find(
    (message: any) =>
      backupSegmentIndexFromMessage(message, backupUploadId) === segmentIndex,
  ) ?? null;
}

function isStaleResumeError(err: any): boolean {
  const msg = String(err?.errorMessage || err?.message || "").toUpperCase();
  return msg.includes("FILE_ID_INVALID") || msg.includes("FILE_PART_") || msg.includes("PART_INVALID");
}

/**
 * Uploads a file (either from local native path or browser File object) to Telegram storage channel.
 * Supports pipelined chunks, resumable checkpoints, >2/4 GB multi-segment splitting,
 * and optional streaming client-side E2EE (`TDE1`).
 */
async function uploadFileToTelegramAttempt(
  channelId: string,
  fileName: string,
  fileSize: number,
  filePathOrFile: string | File,
  folderPath: string = "/",
  onProgress?: UploadProgressCallback,
  onRetry?: UploadRetryCallback,
  hash = false,
  thumbBytes?: Uint8Array | null,
  advanced?: UploadAdvancedOptions,
): Promise<any> {
  if (advanced?.signal?.aborted) {
    throw new DOMException("Upload aborted", "AbortError");
  }
  if (fileSize <= 0) {
    throw new Error(`Cannot upload 0-byte file "${fileName}": Telegram MTProto requires at least 1 byte.`);
  }

  await acquireWakeLock();
  try {
    const allowMultiSegment = advanced?.allowMultiSegment ?? true;
  const isEncrypted = Boolean(advanced?.encryptionKey);
  const effectiveWireTotalEstimate = isEncrypted
    ? E2EE_HEADER_BYTES +
      fileSize +
      Math.ceil(fileSize / E2EE_BLOCK_SIZE) * E2EE_FRAME_OVERHEAD
    : fileSize;

  let maxPlainSegmentBytes = SAFE_FREE_SEGMENT_BYTES;
  if (advanced?.maxSegmentBytesOverride && advanced.maxSegmentBytesOverride > 0) {
    maxPlainSegmentBytes = advanced.maxSegmentBytesOverride;
  } else if (!allowMultiSegment) {
    const rawValidation = validateUploadSizeForAccount(effectiveWireTotalEstimate, null);
    if (!rawValidation.ok) {
      throw new Error(
        i18n.t("messages:upload.exceedsPremiumLimit", {
          name: fileName,
          defaultValue: `"${fileName}" exceeds Telegram's ~4 GB single-file limit.`,
        })
      );
    }
    if (rawValidation.totalParts > FREE_MAX_FILE_PARTS) {
      const isPremium = await detectAccountIsPremium(advanced);
      const accountValidation = validateUploadSizeForAccount(effectiveWireTotalEstimate, isPremium);
      if (!accountValidation.ok) {
        throw new Error(
          i18n.t("messages:upload.exceedsFreeLimit", {
            name: fileName,
            defaultValue: `"${fileName}" exceeds Telegram's ~2 GB upload limit for standard accounts (Telegram Premium supports up to ~4 GB).`,
          })
        );
      }
    }
    maxPlainSegmentBytes = Math.max(fileSize, SAFE_PREMIUM_SEGMENT_BYTES);
  } else if (Math.ceil(effectiveWireTotalEstimate / CHUNK_SIZE) > FREE_MAX_FILE_PARTS) {
    const isPremium = await detectAccountIsPremium(advanced);
    maxPlainSegmentBytes =
      isPremium === true ? SAFE_PREMIUM_SEGMENT_BYTES : SAFE_FREE_SEGMENT_BYTES;
  } else {
    maxPlainSegmentBytes = SAFE_FREE_SEGMENT_BYTES;
  }

  const plannedSegments = planFileSegments(fileSize, maxPlainSegmentBytes);
  const totalSegs = plannedSegments.length;
  const isPathInput = typeof filePathOrFile === "string";
  // Get the current client during each RPC attempt. A network recovery
  // rebuild replaces the TelegramClient object while an upload is in flight.

  let hasher: ReturnType<typeof sha256.create> | null = null;
  if (hash) {
    try {
      hasher = sha256.create();
    } catch (err) {
      logger.warn("[uploader] SHA-256 init failed; uploading without hash:", err);
    }
  }

  const checkpointKey = advanced?.checkpointKey;
  let activeCheckpoint: UploadCheckpoint | null =
    checkpointKey ? loadUploadCheckpoint(checkpointKey) : null;
  if (activeCheckpoint && activeCheckpoint.encrypted !== isEncrypted) {
    clearUploadCheckpoint(checkpointKey!);
    activeCheckpoint = null;
  }

  let presetFileSalt: Uint8Array | undefined;
  if (isEncrypted && activeCheckpoint?.fileSaltB64) {
    try {
      const parsedSalt = base64ToBytes(activeCheckpoint.fileSaltB64);
      if (parsedSalt.length === 16) presetFileSalt = parsedSalt;
    } catch {
      presetFileSalt = undefined;
    }
  }

  const encryptor = advanced?.encryptionKey
    ? new StreamEncryptor(advanced.encryptionKey, E2EE_BLOCK_SIZE, presetFileSalt)
    : null;

  const uploadedSegments: TeleFileSegment[] = [];
  let primaryMessage: any = null;
  let completedPlainPriorSegs = 0;

  // Replay completed segments locally for deterministic SHA-256 & nonce state
  const priorCompletedCount = activeCheckpoint?.completedSegments?.length ?? 0;
  for (let i = 0; i < totalSegs; i++) {
    const seg = plannedSegments[i];
    const isMulti = totalSegs > 1;
    const baseTelegramFileName = isEncrypted
      ? advanced?.anonymizedFileName || `encrypted_${Math.random().toString(36).slice(2, 10)}.tde`
      : isMulti
      ? `${fileName}.part${String(i + 1).padStart(3, "0")}`
      : fileName;

    if (
      activeCheckpoint &&
      i < priorCompletedCount &&
      activeCheckpoint.completedSegments[i]?.messageId > 0
    ) {
      if (hasher) {
        for (let off = 0; off < seg.size; off += CHUNK_SIZE) {
          const end = Math.min(off + CHUNK_SIZE, seg.size);
          const buf = await readUploadChunk(
            filePathOrFile,
            isPathInput,
            seg.offset + off,
            seg.offset + end
          );
          try {
            hasher.update(buf);
          } catch {
            hasher = null;
            break;
          }
        }
      }
      if (encryptor) {
        encryptor.advanceBlockIndex(Math.ceil(seg.size / E2EE_BLOCK_SIZE));
      }
      uploadedSegments.push(activeCheckpoint.completedSegments[i]);
      completedPlainPriorSegs += seg.size;
      onProgress?.(completedPlainPriorSegs, fileSize);
      continue;
    }

    const segWireSize = encryptor
      ? (i === 0 ? E2EE_HEADER_BYTES : 0) +
        seg.size +
        Math.ceil(seg.size / E2EE_BLOCK_SIZE) * E2EE_FRAME_OVERHEAD
      : seg.size;
    const segTotalParts = Math.ceil(segWireSize / CHUNK_SIZE);
    const isBigSeg = segWireSize > 10 * 1024 * 1024;

    const uploadThisSegment = async (
      allowResumeCheckpoint: boolean,
      skipHashUpdate: boolean
    ): Promise<{ sentMsg: any; wireSize: number }> => {
      const canResume =
        allowResumeCheckpoint &&
        activeCheckpoint &&
        activeCheckpoint.segmentIndex === i &&
        activeCheckpoint.totalParts === segTotalParts &&
        activeCheckpoint.completedParts > 0 &&
        activeCheckpoint.completedParts < segTotalParts;

      const segFileId = canResume
        ? bigInt(activeCheckpoint!.fileIdStr)
        : bigInt(Math.floor(Math.random() * 1e15));
      const resumeFromPart = canResume ? activeCheckpoint!.completedParts : 0;

      const targetConcurrency = segTotalParts > 1 ? DEFAULT_BIG_PART_CONCURRENCY : 1;
      const concurrencyCeiling = segTotalParts > 1 ? MAX_BIG_PART_CONCURRENCY : 1;
      let partConcurrency = targetConcurrency > 1
        ? telegramNetworkTuner.getConcurrency("upload", targetConcurrency, concurrencyCeiling)
        : 1;
      let cleanAcksSinceDrop = 0;
      let wireSentBytes = 0;
      let abortedError: any = null;
      const inFlight = new Set<Promise<void>>();
      const ackedParts = new Set<number>();
      let contiguousAcked = resumeFromPart;
      for (let p = 0; p < resumeFromPart; p++) ackedParts.add(p);

      const persistProgress = () => {
        if (!checkpointKey) return;
        saveUploadCheckpoint({
          key: checkpointKey,
          segmentIndex: i,
          fileIdStr: segFileId.toString(),
          totalParts: segTotalParts,
          completedParts: contiguousAcked,
          fileSaltB64: encryptor?.fileSaltB64,
          completedSegments: [...uploadedSegments],
          encrypted: isEncrypted,
          updatedAt: Date.now(),
        });
      };

      const dispatchPart = async (partIndex: number, wireBytes: Uint8Array) => {
        while (
          inFlight.size >= Math.min(
            partConcurrency,
            targetConcurrency > 1
              ? telegramNetworkTuner.getConcurrency("upload", targetConcurrency, concurrencyCeiling)
              : 1,
          ) &&
          !abortedError &&
          !advanced?.signal?.aborted
        ) {
          await Promise.race(inFlight).catch(() => {});
        }
        if (advanced?.signal?.aborted) {
          abortedError ??= new DOMException("Upload aborted", "AbortError");
          return;
        }
        if (abortedError) return;

        const chunkLabel = `${isBigSeg ? "SaveBigFilePart" : "SaveFilePart"}(${partIndex}/${segTotalParts})`;
        let retriedThisPart = false;
        let task!: Promise<void>;
        task = (async () => {
          let partStartedAt = 0;
          await withTelegramRetry(
            async () => {
              const client = await getReadyTelegramClient();
              const request = isBigSeg
                ? new Api.upload.SaveBigFilePart({
                    fileId: segFileId,
                    filePart: partIndex,
                    fileTotalParts: segTotalParts,
                    bytes: Buffer.from(wireBytes),
                  })
                : new Api.upload.SaveFilePart({
                    fileId: segFileId,
                    filePart: partIndex,
                    bytes: Buffer.from(wireBytes),
                  });
              return await withTelegramUploadRequestPermit(advanced, () => {
                partStartedAt = Date.now();
                return withTimeout(
                  client.invoke(request),
                  CHUNK_TIMEOUT_MS,
                  chunkLabel,
                );
              });
            },
            chunkLabel,
            5,
            (e) => {
              retriedThisPart = true;
              if (targetConcurrency > 1) {
                telegramNetworkTuner.recordCongestion(
                  "upload",
                  concurrencyCeiling,
                  e.floodSeconds !== null ? e.waitMs : 0,
                );
                partConcurrency = Math.min(
                  partConcurrency,
                  telegramNetworkTuner.getConcurrency("upload", targetConcurrency, concurrencyCeiling),
                );
              }
              if (e.floodSeconds !== null && partConcurrency > 1) {
                // The shared tuner has already applied multiplicative decrease.
                cleanAcksSinceDrop = 0;
              }
              onRetry?.({
                ...e,
                label: chunkLabel,
              });
            },
            advanced?.signal,
          );

          if (!retriedThisPart) {
            if (targetConcurrency > 1) {
              const requestLatencyMs = Date.now() - partStartedAt;
              partConcurrency = telegramNetworkTuner.recordSuccess(
                "upload",
                wireBytes.length,
                requestLatencyMs,
                concurrencyCeiling,
              );
              void observeTelegramRequestLatency(requestLatencyMs);
            } else {
              const recovered = nextConcurrencyAfterCleanAck(
                partConcurrency,
                targetConcurrency,
                cleanAcksSinceDrop
              );
              partConcurrency = recovered.concurrency;
              cleanAcksSinceDrop = recovered.cleanAcksSinceDrop;
            }
          }

          wireSentBytes += wireBytes.length;
          ackedParts.add(partIndex);
          while (ackedParts.has(contiguousAcked)) {
            contiguousAcked++;
          }
          if (checkpointKey && (contiguousAcked % 5 === 0 || contiguousAcked === segTotalParts)) {
            persistProgress();
          }

          const segFraction = segWireSize > 0 ? Math.min(1, wireSentBytes / segWireSize) : 1;
          const approxPlainDone =
            completedPlainPriorSegs + Math.round(seg.size * segFraction);
          onProgress?.(Math.min(approxPlainDone, fileSize), fileSize);
        })()
          .catch((err) => {
            if (!abortedError) abortedError = err;
          })
          .finally(() => {
            inFlight.delete(task);
          });
        inFlight.add(task);
      };

      if (encryptor) {
        let pendingCipher: Uint8Array = i === 0 ? encryptor.header : new Uint8Array(0);
        let plainCursor = 0;
        let outPartIndex = 0;

        while (
          (plainCursor < seg.size || pendingCipher.length > 0) &&
          !abortedError &&
          !advanced?.signal?.aborted
        ) {
          while (
            pendingCipher.length < CHUNK_SIZE &&
            plainCursor < seg.size &&
            !advanced?.signal?.aborted
          ) {
            const take = Math.min(E2EE_BLOCK_SIZE, seg.size - plainCursor);
            const rawBlock = await readUploadChunk(
              filePathOrFile,
              isPathInput,
              seg.offset + plainCursor,
              seg.offset + plainCursor + take
            );
            plainCursor += take;

            if (hasher && !skipHashUpdate) {
              try {
                hasher.update(rawBlock);
              } catch (err) {
                logger.warn("[uploader] SHA-256 update failed; uploading without hash:", err);
                hasher = null;
              }
            }

            const encryptedFrame = await encryptor.encryptBlock(rawBlock);
            pendingCipher = appendChunkBytes(pendingCipher, encryptedFrame);
          }

          if (advanced?.signal?.aborted) break;
          const emitLen = Math.min(CHUNK_SIZE, pendingCipher.length);
          const wirePart = pendingCipher.slice(0, emitLen);
          pendingCipher = pendingCipher.slice(emitLen);
          const currentPartIdx = outPartIndex++;

          if (currentPartIdx < resumeFromPart) {
            wireSentBytes += wirePart.length;
            continue;
          }
          await dispatchPart(currentPartIdx, wirePart);
        }
      } else {
        for (let partIndex = 0; partIndex < segTotalParts; partIndex++) {
          if (abortedError || advanced?.signal?.aborted) break;
          const start = partIndex * CHUNK_SIZE;
          const end = Math.min(start + CHUNK_SIZE, seg.size);

          // Skip disk read completely for resumed parts when hash isn't requested
          if (partIndex < resumeFromPart && (!hasher || skipHashUpdate)) {
            wireSentBytes += end - start;
            continue;
          }

          const chunkBytes = await readUploadChunk(
            filePathOrFile,
            isPathInput,
            seg.offset + start,
            seg.offset + end
          );

          if (hasher && !skipHashUpdate) {
            try {
              hasher.update(chunkBytes);
            } catch (err) {
              logger.warn("[uploader] SHA-256 update failed; uploading without hash:", err);
              hasher = null;
            }
          }

          if (partIndex < resumeFromPart) {
            wireSentBytes += chunkBytes.length;
            continue;
          }
          await dispatchPart(partIndex, chunkBytes);
        }
      }

      if (advanced?.signal?.aborted && !abortedError) {
        abortedError = new DOMException("Upload aborted", "AbortError");
      }
      if (inFlight.size > 0) {
        await Promise.allSettled(inFlight);
      }
      if (abortedError) {
        persistProgress();
        throw abortedError;
      }

      const inputFile: Api.TypeInputFile = isBigSeg
        ? new Api.InputFileBig({
            id: segFileId,
            parts: segTotalParts,
            name: baseTelegramFileName,
          })
        : new Api.InputFile({
            id: segFileId,
            parts: segTotalParts,
            name: baseTelegramFileName,
            md5Checksum: "",
          });

      const backupMarker = advanced?.backupUploadId
        ? { backupId: advanced.backupUploadId }
        : {};
      const rawCaption =
        i === 0
          ? `teledrive_file:${JSON.stringify({
              folder: folderPath,
              ...backupMarker,
              ...(isMulti ? { name: fileName, seg: 0, totalSegs } : {}),
            })}`
          : `teledrive_file_part:${JSON.stringify({
              folder: folderPath,
              name: fileName,
              seg: i,
              totalSegs,
              ...backupMarker,
            })}`;
      // The catalog/manifest is the authoritative folder location. If a deep path
      // makes the caption too large, keep a compact backup marker in Telegram so
      // a lost send acknowledgement can still be reconciled by backupUploadId.
      const compactCaption = advanced?.backupUploadId
        ? i === 0
          ? `teledrive_file:${JSON.stringify({
              backupId: advanced.backupUploadId,
              ...(isMulti ? { name: fileName, seg: 0, totalSegs } : {}),
            })}`
          : `teledrive_file_part:${JSON.stringify({
              name: fileName,
              seg: i,
              totalSegs,
              backupId: advanced.backupUploadId,
            })}`
        : undefined;
      const caption =
        rawCaption.length <= 1024
          ? rawCaption
          : compactCaption && compactCaption.length <= 1024
            ? compactCaption
            : undefined;

      const finalizeLabel = "client.sendFile";
      const thumbFile =
        i === 0 && !isEncrypted && thumbBytes && thumbBytes.length > 0
          ? buildTelegramThumbFile(thumbBytes)
          : undefined;

      let finalizeAttempts = 0;
      const sentMsg = await withTelegramRetry(
        async () => {
          if (advanced?.signal?.aborted) {
            throw new DOMException("Upload aborted", "AbortError");
          }
          finalizeAttempts += 1;
          if (
            advanced?.backupUploadId &&
            (finalizeAttempts > 1 || activeCheckpoint)
          ) {
            const committed = await findCommittedBackupSegment(
              channelId,
              advanced.backupUploadId,
              i,
              advanced,
            );
            if (committed) return committed;
          }
          if (advanced?.backupUploadId) {
            return withTimeout(
              sendBackupDocumentWithStableRandomId({
                channelId,
                file: inputFile,
                fileName: baseTelegramFileName,
                caption,
                backupUploadId: advanced.backupUploadId,
                segmentIndex: i,
                thumbFile: thumbFile as File | Buffer | undefined,
                advanced,
              }),
              SENDFILE_TIMEOUT_MS,
              finalizeLabel,
            );
          }

          const client = await getReadyTelegramClient();
          return withTelegramUploadRequestPermit(
            advanced,
            () => withTimeout(
              client.sendFile(canonicalChannelId(channelId), {
                file: inputFile,
                forceDocument: true,
                caption,
                parseMode: false,
                ...(thumbFile ? { thumb: thumbFile as any } : {}),
              }),
              SENDFILE_TIMEOUT_MS,
              finalizeLabel,
            ),
            true,
          );
        },
        finalizeLabel,
        3,
        onRetry
          ? (e) =>
              onRetry({
                ...e,
                label: finalizeLabel,
              })
          : undefined,
        advanced?.signal,
      );

      return { sentMsg, wireSize: segWireSize };
    };

    let segResult: { sentMsg: any; wireSize: number };
    const segStartBlockIndex = Math.ceil(seg.offset / E2EE_BLOCK_SIZE);
    try {
      encryptor?.setBlockIndex(segStartBlockIndex);
      segResult = await uploadThisSegment(true, false);
    } catch (err: any) {
      if (checkpointKey && activeCheckpoint && isStaleResumeError(err)) {
        clearUploadCheckpoint(checkpointKey);
        activeCheckpoint = null;
        encryptor?.setBlockIndex(segStartBlockIndex);
        segResult = await uploadThisSegment(false, true);
      } else {
        throw err;
      }
    }

    if (i === 0) primaryMessage = segResult.sentMsg;
    uploadedSegments.push({
      messageId: Number(segResult.sentMsg.id),
      size: segResult.wireSize,
    });
    completedPlainPriorSegs += seg.size;
    onProgress?.(completedPlainPriorSegs, fileSize);

    if (checkpointKey && i + 1 < totalSegs) {
      saveUploadCheckpoint({
        key: checkpointKey,
        segmentIndex: i + 1,
        fileIdStr: "0",
        totalParts: 0,
        completedParts: 0,
        fileSaltB64: encryptor?.fileSaltB64,
        completedSegments: [...uploadedSegments],
        encrypted: isEncrypted,
        updatedAt: Date.now(),
      });
    }
  }

  if (checkpointKey && !advanced?.retainCheckpoint) {
    clearUploadCheckpoint(checkpointKey);
  }

  const finalSegments = uploadedSegments.length > 1 ? uploadedSegments : undefined;
  const encMeta: TeleFileEncryption | undefined = isEncrypted
    ? {
        v: 1,
        s: advanced?.encryptionSaltB64 || encryptor!.fileSaltB64,
        plainSize: fileSize,
      }
    : undefined;

  if (!hash && !finalSegments && !encMeta) {
    return primaryMessage;
  }

  let contentHash: string | null = null;
  if (hasher) {
    try {
      contentHash = bytesToHex(hasher.digest());
    } catch (err) {
      logger.warn("[uploader] SHA-256 digest failed; uploading without hash:", err);
    }
  }

    return {
      message: primaryMessage,
      hash: contentHash,
      ...(finalSegments ? { segments: finalSegments } : {}),
      ...(encMeta ? { enc: encMeta } : {}),
    } satisfies HashedUploadResult;
  } finally {
    await releaseWakeLock();
  }
}


/**
 * Re-run a file with a newly inspected upload layout when Telegram rejects
 * its part/file-id plan. Each repair uses a fresh checkpoint and stable
 * per-tier backup marker, so it can survive a transient network retry or
 * app restart and still be reconciled before the manifest commit.
 */
function uploadErrorText(err: any): string {
  if (typeof err === "string") return err;
  const parts = [
    err?.message,
    err?.errorMessage,
    err?.error?.errorMessage,
    err?.error?.message,
    err?.code,
  ].filter((part): part is string => typeof part === "string" && part.length > 0);
  return [...new Set(parts)].join(" | ");
}

function isAdaptiveFileUploadError(err: unknown): boolean {
  return /FILE_PARTS_INVALID|FILE_PART_INVALID|FILE_ID_INVALID|PART_INVALID|FILE_PART_TOO_BIG|FILE_PARTS_TOO_MUCH/i.test(
    uploadErrorText(err),
  );
}

/**
 * Smaller segment budgets reduce each Telegram upload part-list to a
 * conservative, server-friendly size. The budget is also bounded by the
 * actual file size, so smaller files get a real split rather than a no-op.
 */
function adaptiveSegmentBudget(fileSize: number, tier: number): number {
  const caps = [512, 128, 32].map((mib) => mib * 1024 * 1024);
  const cap = caps[Math.max(0, Math.min(caps.length - 1, tier - 1))];
  const sizeBound = Math.floor(fileSize / 2 ** tier);
  const candidate = Math.min(cap, Math.max(CHUNK_SIZE, sizeBound));
  return Math.max(CHUNK_SIZE, Math.floor(candidate / CHUNK_SIZE) * CHUNK_SIZE);
}

export async function uploadFileToTelegram(
  channelId: string,
  fileName: string,
  fileSize: number,
  filePathOrFile: string | File,
  folderPath: string = "/",
  onProgress?: UploadProgressCallback,
  onRetry?: UploadRetryCallback,
  hash = false,
  thumbBytes?: Uint8Array | null,
  advanced?: UploadAdvancedOptions,
): Promise<any> {
  const recoveryBaseKey = advanced?.checkpointKey ?? advanced?.backupUploadId ?? null;
  // All uploads to a channel obey the same persisted FloodWait deadline.
  const channelScopedAdvanced: UploadAdvancedOptions = {
    ...(advanced ?? {}),
    telegramChannelId: canonicalChannelId(channelId),
  };
  const reportRetry: UploadRetryCallback = (event) => {
    if (event.floodSeconds !== null) recordTelegramFloodWait(channelId, event.floodSeconds, event.error);
    onRetry?.(event);
  };
  let repairTier = recoveryBaseKey ? loadUploadRecoveryTier(recoveryBaseKey) : 0;

  while (true) {
    const repairKey = recoveryBaseKey
      ? `${recoveryBaseKey}:repair:${repairTier}`
      : null;
    const attemptAdvanced: UploadAdvancedOptions = {
      ...channelScopedAdvanced,
      ...(repairTier > 0
        ? {
            checkpointKey: repairKey ?? undefined,
            backupUploadId: channelScopedAdvanced.backupUploadId
              ? `${channelScopedAdvanced.backupUploadId}:repair:${repairTier}`
              : repairKey ?? undefined,
            maxSegmentBytesOverride: adaptiveSegmentBudget(fileSize, repairTier),
          }
        : {}),
    };

    try {
      const result = await uploadFileToTelegramAttempt(
        channelId,
        fileName,
        fileSize,
        filePathOrFile,
        folderPath,
        onProgress,
        reportRetry,
        hash,
        thumbBytes,
        attemptAdvanced,
      );
      if (recoveryBaseKey && !advanced?.retainCheckpoint) {
        clearUploadRecoveryState(recoveryBaseKey);
      }
      return result;
    } catch (err) {
      const floodSeconds = parseFloodWaitSeconds(err);
      if (floodSeconds !== null) recordTelegramFloodWait(channelId, floodSeconds, err);
      if (
        !advanced?.backupUploadId ||
        !recoveryBaseKey ||
        advanced.signal?.aborted ||
        !isAdaptiveFileUploadError(err) ||
        repairTier >= MAX_UPLOAD_REPAIR_TIERS
      ) {
        throw err;
      }

      if (attemptAdvanced?.checkpointKey) {
        clearUploadCheckpoint(attemptAdvanced.checkpointKey);
      }
      const nextTier = repairTier + 1;
      saveUploadRecoveryTier(recoveryBaseKey, nextTier);
      const nextBudget = adaptiveSegmentBudget(fileSize, nextTier);
      const message = uploadErrorText(err) || "Telegram rejected this upload layout";

      logger.warn(
        `[uploader] Inspecting rejected file upload "${fileName}" (${fileSize} bytes). Rebuilding it with repair tier ${nextTier}/${MAX_UPLOAD_REPAIR_TIERS}, segment budget ${nextBudget} bytes, and the original destination folder.`,
        err,
      );
      reportRetry({
        attempt: nextTier,
        maxAttempts: MAX_UPLOAD_REPAIR_TIERS,
        waitMs: 0,
        floodSeconds: null,
        label: `Inspecting and repairing ${fileName}: ${message}`,
        error: err,
      });
      repairTier = nextTier;
    }
  }
}
