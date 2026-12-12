import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  getTelegramFloodWaitUntil,
  isTelegramFloodWaitActive,
  recordTelegramFloodWait,
  resetTelegramFloodWaitMemoryForTests,
  waitForTelegramFloodWait,
} from "../floodWaitGate";

class MemoryStorage {
  private values = new Map<string, string>();
  getItem(key: string) { return this.values.get(key) ?? null; }
  setItem(key: string, value: string) { this.values.set(key, String(value)); }
  removeItem(key: string) { this.values.delete(key); }
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.stubGlobal("localStorage", new MemoryStorage());
  resetTelegramFloodWaitMemoryForTests();
});

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
  resetTelegramFloodWaitMemoryForTests();
});

describe("scoped Telegram FloodWait gates", () => {
  it("classifies catalog writes separately from file transfer RPCs", () => {
    recordTelegramFloodWait(
      "-100123",
      5,
      new Error("A wait of 5 seconds is required (caused by messages.SendMessage)"),
    );

    expect(isTelegramFloodWaitActive("-100123", "catalog")).toBe(true);
    expect(isTelegramFloodWaitActive("-100123", "transfer")).toBe(false);
    expect(isTelegramFloodWaitActive("-100123", "shared")).toBe(false);
  });

  it("classifies upload parts and document finalization as transfer traffic", () => {
    recordTelegramFloodWait(
      "-100123",
      7,
      new Error("A wait of 7 seconds is required (caused by upload.SaveBigFilePart)"),
    );

    expect(isTelegramFloodWaitActive("-100123", "transfer")).toBe(true);
    expect(isTelegramFloodWaitActive("-100123", "catalog")).toBe(false);
  });

  it("keeps unclassified FloodWaits global", () => {
    recordTelegramFloodWait(
      "-100123",
      4,
      new Error("A wait of 4 seconds is required"),
    );

    expect(isTelegramFloodWaitActive("-100123", "shared")).toBe(true);
    expect(isTelegramFloodWaitActive("-100123", "catalog")).toBe(true);
    expect(isTelegramFloodWaitActive("-100123", "transfer")).toBe(true);
  });

  it("migrates legacy index and backup deadlines into their matching lanes", () => {
    localStorage.setItem("teledrive_index_flood_until:-100123", String(Date.now() + 5_000));
    localStorage.setItem("teledrive_backup_flood_until:123", String(Date.now() + 9_000));

    expect(getTelegramFloodWaitUntil("123", "catalog")).toBe(Date.now() + 5_000);
    expect(getTelegramFloodWaitUntil("123", "transfer")).toBe(Date.now() + 9_000);
    expect(getTelegramFloodWaitUntil("123", "shared")).toBe(0);
  });

  it("never shortens a longer deadline in the same lane", () => {
    const first = recordTelegramFloodWait("-100123", 596);
    const second = recordTelegramFloodWait("123", 2);
    expect(second).toBe(first);
    expect(getTelegramFloodWaitUntil("-100123", "shared")).toBe(first);
  });

  it("isolates deadlines by canonical channel and lane", () => {
    recordTelegramFloodWait("123", 30, new Error("messages.SendMessage"));
    expect(isTelegramFloodWaitActive("-100123", "catalog")).toBe(true);
    expect(isTelegramFloodWaitActive("-100456", "catalog")).toBe(false);
    expect(isTelegramFloodWaitActive("-100123", "transfer")).toBe(false);
  });

  it("waits for the requested lane deadline before permitting another request", async () => {
    recordTelegramFloodWait("-100123", 2, new Error("messages.EditMessage"));
    const waiting = waitForTelegramFloodWait("-100123", undefined, "catalog");
    await vi.advanceTimersByTimeAsync(2_750);
    await expect(waiting).resolves.toBe(true);
    expect(isTelegramFloodWaitActive("-100123", "catalog")).toBe(false);
  });

  it("cancels a waiting caller without retaining its timer", async () => {
    recordTelegramFloodWait("-100123", 596);
    const controller = new AbortController();
    const waiting = waitForTelegramFloodWait("-100123", controller.signal, "transfer");
    controller.abort();
    await expect(waiting).resolves.toBe(false);
  });

  it("keeps an in-memory gate active when browser storage is unavailable", () => {
    vi.stubGlobal("localStorage", {
      getItem: () => { throw new Error("storage unavailable"); },
      setItem: () => { throw new Error("storage unavailable"); },
      removeItem: () => { throw new Error("storage unavailable"); },
    });
    recordTelegramFloodWait("-100123", 20);
    expect(isTelegramFloodWaitActive("-100123", "shared")).toBe(true);
  });

  it("ignores malformed and expired persisted deadlines", () => {
    localStorage.setItem("teledrive_telegram_flood_until:-100123", "not-a-time");
    localStorage.setItem("teledrive_index_flood_until:-100123", String(Date.now() - 10));
    expect(getTelegramFloodWaitUntil("-100123", "catalog")).toBe(0);
    expect(isTelegramFloodWaitActive("-100123", "catalog")).toBe(false);
  });
});
