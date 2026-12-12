import { describe, expect, it } from "vitest";
import {
  MAX_CONCURRENT_LARGE_UPLOADS,
  MAX_CONCURRENT_SMALL_UPLOADS,
  nextDeferredUploadRetryMs,
  prioritizePendingUploads,
  resolveMaxConcurrentUploads,
  isRetryableUploadError,
  uploadRetryDelayMs,
  SMALL_UPLOAD_BATCH_MAX_BYTES,
} from "../uploadManager";
import type { UploadItem } from "../../types";


describe("resilient upload retry classification", () => {
  it.each([
    "A wait of 215 seconds is required (caused by messages.SendMessage)",
    "Cannot send requests while disconnected. Please reconnect.",
    "Telegram transport connection timed out after 15000ms",
    "TelegramClient not initialized. Call initClient first.",
    "TypeError: Failed to fetch",
    "ECONNRESET",
  ])("automatically retries transient error: %s", (message) => {
    expect(isRetryableUploadError(new Error(message))).toBe(true);
  });

  it.each([
    "file not found",
    "file too large",
    "invalid media",
    "channel is private",
    "permission denied",
    "auth_key_unregistered",
  ])("does not retry permanent error: %s", (message) => {
    expect(isRetryableUploadError(new Error(message))).toBe(false);
  });

  it("uses capped exponential backoff without discarding multipart checkpoints", () => {
    expect(uploadRetryDelayMs(1)).toBe(1_000);
    expect(uploadRetryDelayMs(2)).toBe(2_000);
    expect(uploadRetryDelayMs(3)).toBe(4_000);
    expect(uploadRetryDelayMs(8)).toBe(128_000);
    expect(uploadRetryDelayMs(9)).toBe(256_000);
    expect(uploadRetryDelayMs(10)).toBe(300_000);
    expect(uploadRetryDelayMs(100)).toBe(300_000);
  });
});
describe("resolveMaxConcurrentUploads", () => {
  it("allows 4 parallel slots for batches of small files (< 2 MiB)", () => {
    expect(SMALL_UPLOAD_BATCH_MAX_BYTES).toBe(2 * 1024 * 1024);
    expect(MAX_CONCURRENT_SMALL_UPLOADS).toBe(4);
    expect(MAX_CONCURRENT_LARGE_UPLOADS).toBe(2);

    const active = [{ size: 512 * 1024 }, { size: 120 * 1024 }];
    const pending = [{ size: 1024 * 1024 }, { size: 400 * 1024 }];

    expect(resolveMaxConcurrentUploads(active, pending, 0, 10_000)).toBe(4);
  });

  it("caps concurrency to 2 when a large file (>= 2 MiB) is active or next in queue", () => {
    expect(
      resolveMaxConcurrentUploads(
        [{ size: SMALL_UPLOAD_BATCH_MAX_BYTES }],
        [{ size: 100 * 1024 }],
        0,
        10_000
      )
    ).toBe(2);

    expect(
      resolveMaxConcurrentUploads(
        [{ size: 100 * 1024 }],
        [{ size: SMALL_UPLOAD_BATCH_MAX_BYTES }],
        0,
        10_000
      )
    ).toBe(2);
  });

  it("drops concurrency to 2 during FLOOD_WAIT backoff and restores afterward", () => {
    const smallActive = [{ size: 64 * 1024 }];
    const smallPending = [{ size: 64 * 1024 }];

    expect(resolveMaxConcurrentUploads(smallActive, smallPending, 50_000, 30_000)).toBe(2);
    expect(resolveMaxConcurrentUploads(smallActive, smallPending, 50_000, 50_000)).toBe(4);
  });
});


describe("persistent upload queue scheduling", () => {
  const item = (
    id: string,
    priority: UploadItem["priority"],
    nextAttemptAt?: number,
    status: UploadItem["status"] = "pending",
  ): UploadItem => ({
    id,
    name: id,
    size: 100,
    progress: 0,
    status,
    priority,
    nextAttemptAt,
  });

  it("prioritizes T: write-back jobs but preserves order within each priority", () => {
    const ordered = prioritizePendingUploads([
      item("backup-1", "normal"),
      item("tdrive-1", "foreground"),
      item("drive-1", "foreground"),
      item("backup-2", "normal"),
    ]);
    expect(ordered.map((entry) => entry.id)).toEqual([
      "tdrive-1",
      "drive-1",
      "backup-1",
      "backup-2",
    ]);
  });

  it("does not claim a T: stage while any Windows writer still has it open", () => {
    const editing = {
      ...item("tdrive-editing", "foreground"),
      blockedUntilWinFspClose: true,
    };
    const ready = item("ordinary-upload", "foreground");

    expect(prioritizePendingUploads([editing, ready]).map((entry) => entry.id))
      .toEqual(["ordinary-upload"]);
  });

  it("does not schedule a deferred retry for a T: stage blocked by an open writer", () => {
    const blocked = {
      ...item("tdrive-editing", "foreground", 60_000),
      blockedUntilWinFspClose: true,
    };
    expect(nextDeferredUploadRetryMs([blocked], 1_000)).toBeNull();
  });

  it("does not release a deferred retry before its backoff deadline", () => {
    const queued = [
      item("ready", "normal"),
      item("deferred", "foreground", 20_000),
    ];
    expect(prioritizePendingUploads(queued, 19_999).map((entry) => entry.id)).toEqual(["ready"]);
    expect(prioritizePendingUploads(queued, 20_000).map((entry) => entry.id)).toEqual([
      "deferred",
      "ready",
    ]);
    expect(nextDeferredUploadRetryMs(queued, 19_000)).toBe(1_000);
  });

  it("ignores delayed retries once they are due or no longer pending", () => {
    expect(nextDeferredUploadRetryMs([
      item("due", "normal", 10_000),
      item("failed", "foreground", 20_000, "error"),
    ], 10_000)).toBeNull();
  });
});
