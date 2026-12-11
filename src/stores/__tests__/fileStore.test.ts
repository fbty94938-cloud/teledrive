import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { useFileStore } from "../fileStore";
import { setActiveCacheChannelId } from "../../lib/storage/localIndexCache";
import type { TeleFile } from "../../lib/types";

describe("fileStore.resetForAccountSwitch", () => {
  it("clears stale backup-running and index retry state", () => {
    useFileStore.setState({
      indexQueueState: "backup-running",
      indexQueueRetryInSec: 273,
      indexQueueError: "Telegram FLOOD_WAIT",
    });

    useFileStore.getState().resetForAccountSwitch();

    expect(useFileStore.getState().indexQueueState).toBe("idle");
    expect(useFileStore.getState().indexQueueRetryInSec).toBe(0);
    expect(useFileStore.getState().indexQueueError).toBeNull();
    expect(useFileStore.getState().indexLoadState).toBe("loading");
    expect(useFileStore.getState().bootstrapComplete).toBe(false);
  });
});


describe("fileStore.flushFileCacheNow account scope", () => {
  const values = new Map<string, string>();

  beforeEach(() => {
    values.clear();
    Object.defineProperty(globalThis, "localStorage", {
      configurable: true,
      value: {
        getItem: (key: string) => values.get(key) ?? null,
        setItem: (key: string, value: string) => values.set(key, String(value)),
        removeItem: (key: string) => { values.delete(key); },
      },
    });
    setActiveCacheChannelId(null);
  });

  afterEach(() => {
    setActiveCacheChannelId(null);
    delete (globalThis as any).localStorage;
  });

  it("persists a delayed queue snapshot to its owner channel after active account changes", async () => {
    const file: TeleFile = {
      id: "account-a-file",
      name: "account-a-file.bin",
      size: 16,
      mime: "application/octet-stream",
      folderPath: "/",
      messageId: 123,
      channelId: "-100123",
      uploadedAt: 1,
      starred: false,
      trashed: false,
    };

    // Simulate another account becoming active before the async durability
    // barrier executes. The queue's explicit owner must win over global state.
    setActiveCacheChannelId("-100456");
    await useFileStore.getState().flushFileCacheNow([file], "-100123");

    const accountA = values.get("teledrive_cached_files:-100123");
    const accountB = values.get("teledrive_cached_files:-100456");
    expect(accountA).toContain("account-a-file");
    expect(accountB).toBeUndefined();
  });
});
