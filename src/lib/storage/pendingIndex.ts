/**
 * Pending index marker — a tiny, synchronous record that an optimistic file
 * state has not been committed to Telegram yet.
 *
 * The payload itself lives in the file cache (localStorage), flushed
 * synchronously before the marker is written. On the next bootstrap, the
 * marker tells us whether that cache is newer than the index loaded from
 * Telegram. This survives crashes and failed logout flushes.
 */

import type { TeleFile } from "../types";
import { logger } from "@/lib/logger";
import { canonicalChannelId, channelKeyVariants } from "../telegram/peerId";

const KEY_PREFIX = "teledrive_pending_index:";

export interface PendingIndexMarker {
  channelId: string;
  /** Effective `savedAt` of the epoch the local state was based on. 0 = unknown. */
  baseSavedAt: number;
  /** Unix ms when the local change was recorded. */
  at: number;
  /** Exact optimistic snapshot length, added by crash-safe queue writers. */
  snapshotCount?: number;
  /** Fingerprint of the exact serialized snapshot; prevents stale-cache replay. */
  snapshotFingerprint?: string;
}

/**
 * Deterministic non-cryptographic fingerprint for detecting stale or partial
 * local cache snapshots. This is an integrity guard, not an authentication hash.
 */
export function fingerprintPendingFiles(files: TeleFile[]): string {
  const text = JSON.stringify(files);
  let first = 0x811c9dc5;
  let second = 0x9e3779b9;
  for (let i=0; i<text.length; i++) {
    const code=text.charCodeAt(i);
    first = Math.imul(first ^ code, 0x01000193) >>> 0;
    second = Math.imul(second ^ code, 0x85ebca6b) >>> 0;
  }
  return `${files.length}:${first.toString(16).padStart(8,"0")}${second.toString(16).padStart(8,"0")}`;
}

export function writePendingMarker(marker: PendingIndexMarker): boolean {
  if (typeof localStorage === "undefined") return false;
  try {
    const channelId = canonicalChannelId(marker.channelId);
    localStorage.setItem(
      KEY_PREFIX + channelId,
      JSON.stringify({ ...marker, channelId })
    );
    return true;
  } catch (err) {
    logger.warn("[pendingIndex] Failed to write marker:", err);
    return false;
  }
}

export function readPendingMarker(channelId: string): PendingIndexMarker | null {
  if (typeof localStorage === "undefined") return null;
  try {
    const canonical = canonicalChannelId(channelId);
    for (const key of channelKeyVariants(channelId)) {
      const raw = localStorage.getItem(KEY_PREFIX + key);
      if (!raw) continue;
      const parsed = JSON.parse(raw);
      if (!parsed || typeof parsed.channelId !== "string") continue;
      if (canonicalChannelId(parsed.channelId) !== canonical) continue;
      if (
        typeof parsed.baseSavedAt !== "number" ||
        !Number.isFinite(parsed.baseSavedAt) ||
        parsed.baseSavedAt < 0
      ) {
        continue;
      }
      if (typeof parsed.at !== "number" || !Number.isFinite(parsed.at)) {
        continue;
      }
      const hasCount = parsed.snapshotCount !== undefined;
      const hasFingerprint = parsed.snapshotFingerprint !== undefined;
      if (hasCount !== hasFingerprint) continue;
      if (
        hasCount &&
        (!Number.isSafeInteger(parsed.snapshotCount) ||
          parsed.snapshotCount < 0 ||
          typeof parsed.snapshotFingerprint !== "string" ||
          !/^[0-9]+:[0-9a-f]{16}$/.test(parsed.snapshotFingerprint))
      ) {
        continue;
      }
      return {
        channelId: canonical,
        baseSavedAt: parsed.baseSavedAt,
        at: parsed.at,
        ...(hasCount
          ? {
              snapshotCount: parsed.snapshotCount as number,
              snapshotFingerprint: parsed.snapshotFingerprint as string,
            }
          : {}),
      };
    }
    return null;
  } catch {
    return null;
  }
}

export function clearPendingMarker(channelId: string): void {
  if (typeof localStorage === "undefined") return;
  try {
    for (const key of channelKeyVariants(channelId)) {
      localStorage.removeItem(KEY_PREFIX + key);
    }
  } catch (err) {
    logger.warn("[pendingIndex] Failed to clear marker:", err);
  }
}

export type PendingIndexResolution =
  | { kind: "none"; files: TeleFile[]; replay: false }
  | { kind: "keep-cache"; files: TeleFile[]; replay: true }
  | { kind: "merge"; files: TeleFile[]; replay: boolean }
  | { kind: "discard"; files: TeleFile[]; replay: false };

/**
 * Decide what to do with the local cache when Telegram's index has loaded.
 *
 * - Newer/equal base: the cache contains an uncommitted action -> keep it and
 *   replay one save.
 * - Older base: the remote epoch already includes (or supersedes) the change ->
 *   discard the marker.
 * - Unknown base (legacy queue, no epoch): additive merge only. Never remove
 *   loaded files, and only replay when the cache contributes ids the loaded
 *   index lacks.
 */
export function resolvePendingIndex(
  marker: PendingIndexMarker | null,
  cachedFiles: TeleFile[],
  loadedFiles: TeleFile[],
  loadedSavedAt: number
): PendingIndexResolution {
  if (!marker) {
    return { kind: "none", files: loadedFiles, replay: false };
  }

  // Never replay a cache that cannot be proven to be the exact state captured
  // by the marker. This is especially important after a crash between marker
  // write and IndexedDB snapshot completion: prefer the known-good Telegram
  // catalog over overwriting it with an old/empty/partial local cache.
  if (marker.snapshotCount !== undefined && marker.snapshotFingerprint !== undefined) {
    if (
      cachedFiles.length !== marker.snapshotCount ||
      fingerprintPendingFiles(cachedFiles) !== marker.snapshotFingerprint
    ) {
      return { kind: "discard", files: loadedFiles, replay: false };
    }
  } else if (
    marker.baseSavedAt > 0 &&
    cachedFiles.length === 0 &&
    loadedFiles.length > 0
  ) {
    // Legacy markers did not fingerprint the cache. An empty local snapshot
    // cannot safely prove an intentional delete-all operation.
    return { kind: "discard", files: loadedFiles, replay: false };
  }

  if (marker.baseSavedAt > 0) {
    if (marker.baseSavedAt >= loadedSavedAt) {
      return { kind: "keep-cache", files: cachedFiles, replay: true };
    }
    return { kind: "discard", files: loadedFiles, replay: false };
  }

  const loadedIds = new Set(loadedFiles.map((f) => f.id));
  const seen = new Set(cachedFiles.map((f) => f.id));
  const merged = [...cachedFiles];
  for (const file of loadedFiles) {
    if (seen.has(file.id)) continue;
    merged.push(file);
    seen.add(file.id);
  }

  const cacheHasExtra = cachedFiles.some((f) => !loadedIds.has(f.id));
  if (!cacheHasExtra) {
    return { kind: "discard", files: loadedFiles, replay: false };
  }
  return { kind: "merge", files: merged, replay: true };
}
