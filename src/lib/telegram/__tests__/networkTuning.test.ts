import { describe, expect, it, vi } from "vitest";
import { TelegramNetworkTuner } from "../networkTuning";

describe("TelegramNetworkTuner", () => {
  it("ramps concurrency up cautiously after clean acknowledgements", () => {
    const tuner = new TelegramNetworkTuner();
    expect(tuner.getConcurrency("download", 4, 6)).toBe(4);
    for (let i = 0; i < 7; i++) {
      tuner.recordSuccess("download", 512 * 1024, 100, 6);
      expect(tuner.getConcurrency("download", 4, 6)).toBe(4);
    }
    tuner.recordSuccess("download", 512 * 1024, 100, 6);
    expect(tuner.getConcurrency("download", 4, 6)).toBe(5);
  });

  it("cuts concurrency after flood wait and remembers the cooldown", () => {
    const tuner = new TelegramNetworkTuner();
    expect(tuner.getConcurrency("upload", 4, 4)).toBe(4);
    expect(tuner.recordCongestion("upload", 4, 12_000)).toBe(2);
    expect(tuner.snapshot("upload")?.cooldownUntil).toBeGreaterThan(Date.now());
    expect(tuner.snapshot("upload")?.cleanAcknowledgements).toBe(0);
  });

  it("does not increase concurrency while a Telegram flood cooldown is active", () => {
    const now = vi.spyOn(Date, "now").mockReturnValue(1_000);
    try {
      const tuner = new TelegramNetworkTuner();
      expect(tuner.getConcurrency("download", 4, 6)).toBe(4);
      expect(tuner.recordCongestion("download", 6, 10_000)).toBe(2);

      for (let i = 0; i < 16; i++) {
        tuner.recordSuccess("download", 512 * 1024, 100, 6);
      }
      expect(tuner.getConcurrency("download", 4, 6)).toBe(2);

      now.mockReturnValue(11_001);
      for (let i = 0; i < 8; i++) {
        tuner.recordSuccess("download", 512 * 1024, 100, 6);
      }
      expect(tuner.getConcurrency("download", 4, 6)).toBe(3);
    } finally {
      now.mockRestore();
    }
  });

  it("pauses all queued requests for a direction until the flood wait expires", async () => {
    vi.useFakeTimers();
    try {
      const tuner = new TelegramNetworkTuner();
      tuner.getConcurrency("download", 2, 4);
      const releaseA = await tuner.acquire("download");
      const releaseB = await tuner.acquire("download");
      tuner.recordCongestion("download", 4, 5_000);

      let acquired = false;
      const queued = tuner.acquire("download").then((release) => {
        acquired = true;
        return release;
      });

      releaseA();
      releaseB();
      await Promise.resolve();
      expect(acquired).toBe(false);

      await vi.advanceTimersByTimeAsync(4_999);
      expect(acquired).toBe(false);
      await vi.advanceTimersByTimeAsync(1);
      const releaseC = await queued;
      expect(acquired).toBe(true);
      releaseC();
    } finally {
      vi.useRealTimers();
    }
  });

  it("detects a latency spike before a flood wait arrives", () => {
    const tuner = new TelegramNetworkTuner();
    tuner.getConcurrency("download", 4, 6);
    for (let i = 0; i < 4; i++) tuner.recordSuccess("download", 100_000, 100, 6);
    expect(tuner.recordSuccess("download", 100_000, 1_200, 6)).toBe(2);
    expect(tuner.snapshot("download")?.lastCongestionAt).toBeGreaterThan(0);
  });

  it("keeps upload and download budgets independently bounded", () => {
    const tuner = new TelegramNetworkTuner();
    expect(tuner.getConcurrency("upload", 4, 4)).toBe(4);
    expect(tuner.getConcurrency("download", 4, 6)).toBe(4);
    tuner.recordCongestion("download", 6);
    expect(tuner.getConcurrency("download", 4, 6)).toBe(2);
    expect(tuner.getConcurrency("upload", 4, 4)).toBe(4);
  });

  it("shares one in-flight request budget across simultaneous transfers", async () => {
    const tuner = new TelegramNetworkTuner();
    tuner.getConcurrency("download", 2, 4);
    const releases = await Promise.all([
      tuner.acquire("download"),
      tuner.acquire("download"),
    ]);
    let thirdAcquired = false;
    const third = tuner.acquire("download").then((release) => {
      thirdAcquired = true;
      return release;
    });
    await Promise.resolve();
    expect(thirdAcquired).toBe(false);

    releases[0]();
    const thirdRelease = await third;
    expect(thirdAcquired).toBe(true);
    releases[1]();
    thirdRelease();
  });

  it("wakes an aborted waiter without consuming a request slot", async () => {
    const tuner = new TelegramNetworkTuner();
    tuner.getConcurrency("upload", 1, 4);
    const release = await tuner.acquire("upload");
    const controller = new AbortController();
    const waiting = tuner.acquire("upload", controller.signal);
    controller.abort();
    await expect(waiting).rejects.toThrow(/aborted/i);
    release();
    expect(await tuner.acquire("upload")).toBeTypeOf("function");
  });

  it("never exceeds a caller's requested ceiling", () => {
    const tuner = new TelegramNetworkTuner();
    tuner.getConcurrency("download", 4, 6);
    for (let i = 0; i < 24; i++) {
      tuner.recordSuccess("download", 512 * 1024, 100, 6);
    }
    expect(tuner.getConcurrency("download", 2, 2)).toBe(2);
  });
});
