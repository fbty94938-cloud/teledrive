import { describe, it, expect, beforeEach, afterEach, vi } from "vitest";
import { useFileStore } from "../../../stores/fileStore";
import {
  enqueueSave,
  isChannelQueueRateLimited,
  retryQueue,
  resumePendingIndexWrites,
  resetQueuesForTests,
  setCommitImplForTests,
  flushAllQueues,
  IndexNotReadyError,
} from "../indexQueue";
import { isCurrentOptimisticState } from "../../../hooks/useFileActions";
import { writePendingMarker, clearPendingMarker } from "../pendingIndex";
import type { TeleFile } from "../../types";

const CHANNEL = "chan_queue_test";

function makeFile(id: string): TeleFile {
  return {
    id,
    name: `${id}.mp4`,
    size: 1024,
    mime: "video/mp4",
    folderPath: "/",
    messageId: 1,
    channelId: CHANNEL,
    uploadedAt: 1,
    starred: false,
    trashed: false,
  };
}

const A = makeFile("a");
const B = makeFile("b");

function committedStates(calls: TeleFile[][]): string[][] {
  return calls.map((files) => files.map((f) => f.id));
}

function stubPendingIndexStorage(): void {
  const values = new Map<string, string>();
  vi.stubGlobal("localStorage", {
    getItem: (key: string) => values.get(key) ?? null,
    setItem: (key: string, value: string) => values.set(key, String(value)),
    removeItem: (key: string) => { values.delete(key); },
  });
}

beforeEach(() => {
  resetQueuesForTests();
  useFileStore.setState({
    files: [],
    indexLoadState: "ready",
    indexLoadError: null,
    indexQueueState: "idle",
    indexQueueError: null,
    indexQueueRetryInSec: 0,
    bootstrapComplete: true,
  });
});

afterEach(() => {
  vi.clearAllTimers();
  vi.useRealTimers();
  vi.unstubAllGlobals();
  resetQueuesForTests();
});

describe("IndexQueue integrity", () => {
  it("keeps backup paused while a durable catalog replay marker survives an app restart", () => {
    // There is no in-memory queue, FloodWait timer, or server deadline here.
    // The pending marker alone means the local catalog still needs replay.
    const stored = new Map<string, string>();
    vi.stubGlobal("localStorage", {
      getItem: (key: string) => stored.get(key) ?? null,
      setItem: (key: string, value: string) => stored.set(key, String(value)),
      removeItem: (key: string) => { stored.delete(key); },
    });
    writePendingMarker({
      channelId: CHANNEL,
      baseSavedAt: 10,
      at: Date.now(),
    });

    expect(isChannelQueueRateLimited(CHANNEL)).toBe(true);

    // Bootstrap may prove the remote epoch already contains the change and
    // discard the marker without creating a queue entry.
    clearPendingMarker(CHANNEL);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(false);
  });

  it("closes the gate until the optimistic catalog snapshot commits", async () => {
    stubPendingIndexStorage();
    let finishCommit!: () => void;
    let markStarted!: () => void;
    const started = new Promise<void>((resolve) => { markStarted = resolve; });
    setCommitImplForTests(CHANNEL, async () => {
      markStarted();
      await new Promise<void>((resolve) => { finishCommit = resolve; });
    });

    const saved = enqueueSave(CHANNEL, [A]);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(true);
    await started;

    finishCommit();
    await expect(saved).resolves.toBeUndefined();
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(false);
  });


  it("does not replay the catalog before the persisted Telegram deadline after restart", async () => {
    vi.useFakeTimers();
    const stored = new Map<string, string>();
    vi.stubGlobal("localStorage", {
      getItem: (key: string) => stored.get(key) ?? null,
      setItem: (key: string, value: string) => stored.set(key, String(value)),
      removeItem: (key: string) => { stored.delete(key); },
    });
    const retryAt = Date.now() + 596_000;
    localStorage.setItem(`teledrive_index_flood_until:${CHANNEL}`, String(retryAt));

    // Simulate a fresh app process: the queue does not exist in memory yet.
    // The status query itself must rehydrate the persisted server deadline.
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(true);
    const commit = vi.fn(async () => {});
    setCommitImplForTests(CHANNEL, commit);
    const saved = enqueueSave(CHANNEL, [A]);

    await vi.advanceTimersByTimeAsync(300_000);
    expect(commit).not.toHaveBeenCalled();
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(true);

    await vi.advanceTimersByTimeAsync(297_000);
    await expect(saved).resolves.toBeUndefined();
    expect(commit).toHaveBeenCalledTimes(1);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(false);
  });

  it("honors Telegram catalog FloodWaits longer than five minutes", async () => {
    vi.useFakeTimers();
    let calls = 0;
    setCommitImplForTests(CHANNEL, async () => {
      calls++;
      if (calls === 1) throw new Error("A wait of 596 seconds is required");
    });

    const saved = enqueueSave(CHANNEL, [A]);
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toBe(1);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(true);

    await vi.advanceTimersByTimeAsync(300_000);
    expect(calls).toBe(1);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(true);

    await vi.advanceTimersByTimeAsync(297_000);
    await expect(saved).resolves.toBeUndefined();
    expect(calls).toBe(2);
  });

  it("keeps the backup gate closed until a coalesced newer catalog snapshot also commits", async () => {
    vi.useFakeTimers();
    let finishFirstRetry!: () => void;
    let finishLatestRetry!: () => void;
    let markFirstRetry!: () => void;
    let markLatestRetry!: () => void;
    const firstRetryStarted = new Promise<void>((resolve) => { markFirstRetry = resolve; });
    const latestRetryStarted = new Promise<void>((resolve) => { markLatestRetry = resolve; });
    let attempts = 0;

    setCommitImplForTests(CHANNEL, async () => {
      attempts++;
      if (attempts === 1) throw new Error("FLOOD_WAIT_1");
      if (attempts === 2) {
        markFirstRetry();
        await new Promise<void>((resolve) => { finishFirstRetry = resolve; });
      } else if (attempts === 3) {
        markLatestRetry();
        await new Promise<void>((resolve) => { finishLatestRetry = resolve; });
      }
    });

    const first = enqueueSave(CHANNEL, [A]);
    await vi.advanceTimersByTimeAsync(0);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(true);

    await vi.advanceTimersByTimeAsync(2_000);
    await firstRetryStarted;
    const latest = enqueueSave(CHANNEL, [B]);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(true);

    finishFirstRetry();
    await vi.advanceTimersByTimeAsync(0);
    await latestRetryStarted;

    // The earlier retry succeeded, but the newest coalesced catalog has not.
    expect(attempts).toBe(3);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(true);
    expect(useFileStore.getState().indexQueueState).toBe("retrying");

    finishLatestRetry();
    await vi.advanceTimersByTimeAsync(0);
    await expect(first).resolves.toBeUndefined();
    await expect(latest).resolves.toBeUndefined();
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(false);
  });

  it("keeps workers paused while the post-cooldown catalog retry is in flight", async () => {
    vi.useFakeTimers();
    const retryStarted = vi.fn();
    let finishRetry!: () => void;
    let attempts = 0;
    setCommitImplForTests(CHANNEL, async () => {
      attempts++;
      if (attempts === 1) throw new Error("FLOOD_WAIT_1");
      retryStarted();
      await new Promise<void>((resolve) => {
        finishRetry = resolve;
      });
    });

    const saved = enqueueSave(CHANNEL, [A]);
    await vi.advanceTimersByTimeAsync(0);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(true);

    // The Telegram cooldown has expired and the timer has fired, but the
    // retry RPC is deliberately held open to exercise the handoff window.
    await vi.advanceTimersByTimeAsync(2_500);
    expect(retryStarted).toHaveBeenCalledTimes(1);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(true);
    expect(useFileStore.getState().indexQueueState).toBe("retrying");

    finishRetry();
    await vi.advanceTimersByTimeAsync(0);
    await expect(saved).resolves.toBeUndefined();
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(false);
  });

  it("resolves a superseded retrying entry and commits the newer pending state", async () => {
    vi.useFakeTimers();
    const calls: TeleFile[][] = [];
    let failOnce = true;
    setCommitImplForTests(CHANNEL, async (state) => {
      calls.push(state);
      if (failOnce) {
        failOnce = false;
        throw new Error("network timeout");
      }
    });

    const a = enqueueSave(CHANNEL, [A]);
    // Let the first attempt fail and schedule its retry.
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toHaveLength(1);

    const b = enqueueSave(CHANNEL, [B]);
    // The retry timer fires and commits B; A was superseded when B arrived.
    await vi.advanceTimersByTimeAsync(2_000);

    await expect(a).resolves.toBeUndefined();
    await expect(b).resolves.toBeUndefined();
    expect(committedStates(calls)).toEqual([["a"], ["b"]]);
  });

  it("rejects only the failing caller on a hard error and still commits a newer pending state", async () => {
    const calls: TeleFile[][] = [];
    let rejectFirst!: (err: any) => void;
    let markStarted!: () => void;
    const started = new Promise<void>((r) => (markStarted = r));

    setCommitImplForTests(CHANNEL, async (state) => {
      calls.push(state);
      if (calls.length === 1) {
        markStarted();
        await new Promise<void>((_, reject) => {
          rejectFirst = reject;
        });
      }
    });

    const a = enqueueSave(CHANNEL, [A]);
    const aOutcome = a.catch((err) => err as Error);
    await started;

    const b = enqueueSave(CHANNEL, [B]);
    rejectFirst(new Error("CHANNEL_PRIVATE"));

    await expect(aOutcome).resolves.toBeInstanceOf(Error);
    await expect(aOutcome).resolves.toMatchObject({ message: "CHANNEL_PRIVATE" });
    await expect(b).resolves.toBeUndefined();
    expect(committedStates(calls)).toEqual([["a"], ["b"]]);
  });

  it("keeps retrying through more than five network failures and commits automatically", async () => {
    vi.useFakeTimers();
    const calls: TeleFile[][] = [];
    let failuresRemaining = 7;
    setCommitImplForTests(CHANNEL, async (state) => {
      calls.push(state);
      if (failuresRemaining > 0) {
        failuresRemaining--;
        throw new Error("network timeout");
      }
    });

    const saved = enqueueSave(CHANNEL, [A]);
    await vi.advanceTimersByTimeAsync(600_000);

    await expect(saved).resolves.toBeUndefined();
    expect(calls.length).toBe(8);
    expect(committedStates(calls)[calls.length - 1]).toEqual(["a"]);
    expect(useFileStore.getState().indexQueueState).toBe("idle");
  });

  it("wakes a pending transient retry immediately when connectivity returns", async () => {
    vi.useFakeTimers();
    const calls: TeleFile[][] = [];
    let failOnce = true;
    setCommitImplForTests(CHANNEL, async (state) => {
      calls.push(state);
      if (failOnce) {
        failOnce = false;
        throw new Error("network timeout");
      }
    });

    const saved = enqueueSave(CHANNEL, [A]);
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toHaveLength(1);

    // The normal exponential timer would wait; the online event should wake it.
    resumePendingIndexWrites();
    await vi.advanceTimersByTimeAsync(0);

    await expect(saved).resolves.toBeUndefined();
    expect(calls).toHaveLength(2);
    expect(useFileStore.getState().indexQueueState).toBe("idle");
  });

  it("flush commits the latest coalesced state", async () => {
    const calls: TeleFile[][] = [];
    setCommitImplForTests(CHANNEL, async (state) => {
      calls.push(state);
    });

    const a = enqueueSave(CHANNEL, [A]);
    const b = enqueueSave(CHANNEL, [B]);
    const results = await flushAllQueues();
    await expect(a).resolves.toBeUndefined();
    await expect(b).resolves.toBeUndefined();
    expect(results[0].status).toBe("committed");
    expect(committedStates(calls)[calls.length - 1]).toEqual(["b"]);
  });

  it("does not let logout flush bypass a FloodWait returned by its in-flight catalog commit", async () => {
    vi.useFakeTimers();
    const calls: TeleFile[][] = [];
    let rejectFirst!: (error: Error) => void;
    let markStarted!: () => void;
    const started = new Promise<void>((resolve) => { markStarted = resolve; });
    setCommitImplForTests(CHANNEL, async (state) => {
      calls.push(state);
      if (calls.length === 1) {
        markStarted();
        await new Promise<void>((_, reject) => { rejectFirst = reject; });
      }
    });

    const saved = enqueueSave(CHANNEL, [A]).catch((error) => error as Error);
    await started;
    const flushing = flushAllQueues();

    rejectFirst(new Error("A wait of 596 seconds is required"));
    await vi.advanceTimersByTimeAsync(0);
    const results = await flushing;

    expect(results[0].status).toBe("failed");
    expect(calls).toHaveLength(1);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(true);
    await expect(saved).resolves.toBeInstanceOf(Error);

    // The queue's own deadline retries the latest snapshot; flush did not
    // issue a second Telegram write while the server cooldown was active.
    await vi.advanceTimersByTimeAsync(597_000);
    expect(calls).toHaveLength(2);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(false);
  });

  it("persists a server deadline when the explicit catalog flush itself receives FloodWait", async () => {
    vi.useFakeTimers();
    let calls = 0;
    setCommitImplForTests(CHANNEL, async () => {
      calls++;
      if (calls === 1) throw new Error("network timeout");
      if (calls === 2) throw new Error("A wait of 596 seconds is required");
    });

    const saved = enqueueSave(CHANNEL, [A]).catch((error) => error as Error);
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toBe(1);

    const results = await flushAllQueues();
    expect(results[0].status).toBe("failed");
    expect(calls).toBe(2);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(true);
    await expect(saved).resolves.toBeInstanceOf(Error);

    // The flush path must schedule a durable, non-early retry, not leave a
    // manual-only stuck entry with no Telegram deadline.
    await vi.advanceTimersByTimeAsync(300_000);
    expect(calls).toBe(2);
    await vi.advanceTimersByTimeAsync(297_000);
    expect(calls).toBe(3);
    expect(isChannelQueueRateLimited(CHANNEL)).toBe(false);
  });

  it("flush failure keeps the latest state for a later retry", async () => {
    vi.useFakeTimers();
    let fail = true;
    const calls: TeleFile[][] = [];
    setCommitImplForTests(CHANNEL, async (state) => {
      calls.push(state);
      if (fail) throw new Error("network timeout");
    });

    const a = enqueueSave(CHANNEL, [A]);
    const aOutcome = a.catch((err) => err as Error);
    const result = await flushWithFakeTimers();
    expect(result.status).toBe("failed");
    await expect(aOutcome).resolves.toBeInstanceOf(Error);

    fail = false;
    const before = calls.length;
    retryQueue(CHANNEL);
    await vi.advanceTimersByTimeAsync(0);
    expect(calls.length).toBe(before + 1);
    expect(committedStates(calls)[calls.length - 1]).toEqual(["a"]);
  });

  it("resumes a failed logout flush automatically when network returns", async () => {
    vi.useFakeTimers();
    let fail = true;
    const calls: TeleFile[][] = [];
    setCommitImplForTests(CHANNEL, async (state) => {
      calls.push(state);
      if (fail) throw new Error("network timeout");
    });

    const pending = enqueueSave(CHANNEL, [A]).catch((err) => err as Error);
    const flushed = await flushWithFakeTimers();
    expect(flushed.status).toBe("failed");
    await expect(pending).resolves.toBeInstanceOf(Error);

    fail = false;
    const before = calls.length;
    resumePendingIndexWrites();
    await vi.advanceTimersByTimeAsync(0);

    expect(calls.length).toBe(before + 1);
    expect(committedStates(calls)[calls.length - 1]).toEqual(["a"]);
    expect(useFileStore.getState().indexQueueState).toBe("idle");
  });

  it("does not burn the transient counter for FLOOD_WAIT retries", async () => {
    vi.useFakeTimers();
    const calls: TeleFile[][] = [];
    let floods = 6;
    setCommitImplForTests(CHANNEL, async (state) => {
      calls.push(state);
      if (floods > 0) {
        floods--;
        throw new Error("FLOOD_WAIT_1");
      }
    });

    const a = enqueueSave(CHANNEL, [A]);
    for (let i = 0; i < 7; i++) {
      await vi.advanceTimersByTimeAsync(2_000);
    }
    await expect(a).resolves.toBeUndefined();
    expect(calls.length).toBe(7);
  });

  it("rejects enqueueSave with IndexNotReadyError while the index is not ready", async () => {
    useFileStore.getState().setIndexLoadState("incomplete", "partial_manifest");
    await expect(enqueueSave(CHANNEL, [A])).rejects.toBeInstanceOf(IndexNotReadyError);
  });

  it("only rolls back the action that still owns the current files reference", () => {
    const applied = [A];
    useFileStore.setState({ files: applied });
    expect(isCurrentOptimisticState(applied)).toBe(true);

    useFileStore.setState({ files: [B] });
    expect(isCurrentOptimisticState(applied)).toBe(false);
  });

  async function flushWithFakeTimers() {
    return (await flushAllQueues())[0];
  }
});
