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

describe("shared Telegram FloodWait gate", () => {
  it("migrates the longest legacy queue or backup deadline into the common key", () => {
    localStorage.setItem("teledrive_index_flood_until:-100123", String(Date.now() + 5_000));
    localStorage.setItem("teledrive_backup_flood_until:123", String(Date.now() + 9_000));

    const deadline = getTelegramFloodWaitUntil("123");

    expect(deadline).toBe(Date.now() + 9_000);
    expect(localStorage.getItem("teledrive_telegram_flood_until:-100123")).toBe(String(deadline));
    expect(isTelegramFloodWaitActive("-100123")).toBe(true);
  });

  it("never shortens a longer deadline", () => {
    const first = recordTelegramFloodWait("-100123", 596);
    const second = recordTelegramFloodWait("123", 2);
    expect(second).toBe(first);
    expect(getTelegramFloodWaitUntil("-100123")).toBe(first);
  });

  it("isolates deadlines by canonical channel", () => {
    recordTelegramFloodWait("123", 30);
    expect(isTelegramFloodWaitActive("-100123")).toBe(true);
    expect(isTelegramFloodWaitActive("-100456")).toBe(false);
  });

  it("waits for the full deadline before permitting another request", async () => {
    recordTelegramFloodWait("-100123", 2);
    const waiting = waitForTelegramFloodWait("-100123");
    await vi.advanceTimersByTimeAsync(2_750);
    await expect(waiting).resolves.toBe(true);
    expect(isTelegramFloodWaitActive("-100123")).toBe(false);
  });

  it("cancels a waiting caller without retaining its timer", async () => {
    recordTelegramFloodWait("-100123", 596);
    const controller = new AbortController();
    const waiting = waitForTelegramFloodWait("-100123", controller.signal);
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
    expect(isTelegramFloodWaitActive("-100123")).toBe(true);
  });

  it("ignores malformed and expired persisted deadlines", () => {
    localStorage.setItem("teledrive_telegram_flood_until:-100123", "not-a-time");
    localStorage.setItem("teledrive_index_flood_until:-100123", String(Date.now() - 10));
    expect(getTelegramFloodWaitUntil("-100123")).toBe(0);
    expect(isTelegramFloodWaitActive("-100123")).toBe(false);
  });
});
