import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { stableTelegramRandomId, withTelegramChannelRequest, withTelegramChannelTransfer } from "../channelRequest";
import {
  getTelegramFloodWaitUntil,
  recordTelegramFloodWait,
  resetTelegramFloodWaitMemoryForTests,
} from "../floodWaitGate";

const state = vi.hoisted(() => ({
  onAcquire: null as null | (() => Promise<void> | void),
  acquired: 0,
}));

vi.mock("../networkTuning", () => ({
  withTelegramRequestPriority: async (
    _priority: string,
    operation: () => Promise<unknown>,
  ) => {
    state.acquired++;
    await state.onAcquire?.();
    return operation();
  },
  withTelegramTransferSlot: async (
    _direction: string,
    operation: () => Promise<unknown>,
  ) => operation(),
}));

class MemoryStorage {
  private values = new Map<string, string>();
  getItem(key: string) { return this.values.get(key) ?? null; }
  setItem(key: string, value: string) { this.values.set(key, String(value)); }
  removeItem(key: string) { this.values.delete(key); }
}

const CHANNEL = "-100123";

beforeEach(() => {
  vi.useFakeTimers();
  vi.stubGlobal("localStorage", new MemoryStorage());
  state.onAcquire = null;
  state.acquired = 0;
  resetTelegramFloodWaitMemoryForTests();
});

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
  resetTelegramFloodWaitMemoryForTests();
});

describe("per-channel Telegram request permit", () => {
  it("derives stable positive IDs scoped to channel and payload", () => {
    const first = stableTelegramRandomId(CHANNEL, "catalog-chunk").toString();
    expect(first).toBe(stableTelegramRandomId(CHANNEL, "catalog-chunk").toString());
    expect(first).not.toBe(stableTelegramRandomId("-100456", "catalog-chunk").toString());
    expect(first).not.toBe(stableTelegramRandomId(CHANNEL, "different-chunk").toString());
    expect(BigInt(first)).toBeGreaterThan(0n);
    expect(BigInt(first)).toBeLessThan(2n ** 63n);
  });

  it("does not start an RPC before an existing FloodWait deadline", async () => {
    recordTelegramFloodWait(CHANNEL, 3);
    const operation = vi.fn(async () => "done");
    const request = withTelegramChannelRequest(CHANNEL, "background", operation);

    expect(operation).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(3_750);
    await expect(request).resolves.toBe("done");
    expect(operation).toHaveBeenCalledTimes(1);
  });

  it("rechecks the deadline after the network scheduler grants a slot", async () => {
    let recorded = false;
    state.onAcquire = () => {
      if (!recorded) {
        recorded = true;
        recordTelegramFloodWait(CHANNEL, 2);
      }
    };
    const operation = vi.fn(async () => "done");
    const request = withTelegramChannelRequest(CHANNEL, "interactive", operation);

    // The first scheduler grant finds a newly recorded deadline and releases
    // the slot without starting the RPC. The next grant waits until expiry.
    await vi.advanceTimersByTimeAsync(2_750);
    await expect(request).resolves.toBe("done");
    expect(state.acquired).toBeGreaterThanOrEqual(2);
    expect(operation).toHaveBeenCalledTimes(1);
  });

  it("does not let a catalog-only FloodWait block the transfer lane", async () => {
    recordTelegramFloodWait(
      CHANNEL,
      3,
      new Error("A wait of 3 seconds is required (caused by messages.SendMessage)"),
    );
    const operation = vi.fn(async () => "uploaded");
    await expect(
      withTelegramChannelTransfer(CHANNEL, "upload", operation),
    ).resolves.toBe("uploaded");
    expect(operation).toHaveBeenCalledTimes(1);
  });

  it("waits on catalog FloodWaits when the catalog lane is selected", async () => {
    recordTelegramFloodWait(
      CHANNEL,
      2,
      new Error("A wait of 2 seconds is required (caused by messages.EditMessage)"),
    );
    const operation = vi.fn(async () => "saved");
    const request = withTelegramChannelRequest(
      CHANNEL,
      "background",
      operation,
      undefined,
      "catalog",
    );
    expect(operation).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(2_750);
    await expect(request).resolves.toBe("saved");
    expect(operation).toHaveBeenCalledTimes(1);
  });

  it("persists a FloodWait returned by the RPC before propagating it", async () => {
    const error = Object.assign(new Error("FLOOD_WAIT_12"), { seconds: 12 });
    const operation = vi.fn(async () => { throw error; });
    await expect(withTelegramChannelRequest(CHANNEL, "background", operation))
      .rejects.toBe(error);
    expect(getTelegramFloodWaitUntil(CHANNEL)).toBeGreaterThan(Date.now());
  });

  it("cancels a waiting request without acquiring a scheduler slot", async () => {
    recordTelegramFloodWait(CHANNEL, 596);
    const controller = new AbortController();
    const operation = vi.fn(async () => "done");
    const request = withTelegramChannelRequest(CHANNEL, "background", operation, controller.signal);
    controller.abort();
    await expect(request).rejects.toMatchObject({ name: "AbortError" });
    expect(operation).not.toHaveBeenCalled();
    expect(state.acquired).toBe(0);
  });
});
