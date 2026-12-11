import { afterEach, describe, expect, it, vi } from "vitest";
import {
  TelegramNetworkTuner,
  TELEGRAM_MAX_BACKGROUND_REQUESTS,
  TELEGRAM_MAX_BULK_REQUESTS,
  TELEGRAM_MAX_IN_FLIGHT_REQUESTS,
} from "../networkTuning";

describe("TelegramNetworkTuner", () => {
  afterEach(() => vi.useRealTimers());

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
    expect(tuner.getConcurrency("upload", 4, 6)).toBe(4);
    expect(tuner.recordCongestion("upload", 6, 12_000)).toBe(2);
    expect(tuner.snapshot("upload")?.cooldownUntil).toBeGreaterThan(Date.now());
    expect(tuner.snapshot("upload")?.cleanAcknowledgements).toBe(0);
  });

  it("detects a latency spike before a flood wait arrives", () => {
    const tuner = new TelegramNetworkTuner();
    tuner.getConcurrency("download", 4, 6);
    for (let i = 0; i < 4; i++) tuner.recordSuccess("download", 100_000, 100, 6);
    expect(tuner.recordSuccess("download", 100_000, 1_200, 6)).toBe(2);
    expect(tuner.snapshot("download")?.lastCongestionAt).toBeGreaterThan(0);
  });

  it("shares one bulk budget across uploads and downloads while reserving UI capacity", async () => {
    const tuner = new TelegramNetworkTuner();
    tuner.getConcurrency("upload", 6, 6);
    tuner.getConcurrency("download", 6, 6);
    const releases = await Promise.all([
      ...Array.from({ length: 3 }, () => tuner.acquire("upload")),
      ...Array.from({ length: 3 }, () => tuner.acquire("download")),
    ]);
    expect(tuner.diagnostics().activeBulkRequests).toBe(TELEGRAM_MAX_BULK_REQUESTS);
    const extraTransfer = tuner.acquire("download").then((release) => release);
    const uiReleases = await Promise.all([
      tuner.acquireInteractive(),
      tuner.acquireInteractive(),
    ]);
    expect(tuner.diagnostics().activeRequests).toBe(TELEGRAM_MAX_IN_FLIGHT_REQUESTS);
    uiReleases.forEach((release) => release());
    releases[0]();
    const next = await extraTransfer;
    next();
    releases.slice(1).forEach((release) => release());
  });

  it("reserves foreground bulk capacity while background backup uploads are active", async () => {
    const tuner = new TelegramNetworkTuner();
    tuner.getConcurrency("upload", 6, 6);
    tuner.getConcurrency("download", 6, 6);
    const occupied = await Promise.all(
      Array.from({ length: TELEGRAM_MAX_BACKGROUND_REQUESTS }, () =>
        tuner.acquire("upload", undefined, "background"),
      ),
    );
    expect(tuner.diagnostics().activeBackgroundRequests).toBe(
      TELEGRAM_MAX_BACKGROUND_REQUESTS,
    );

    const order: string[] = [];
    const waitingBackup = tuner.acquire("upload", undefined, "background").then((release) => {
      order.push("backup-upload");
      return release;
    });
    const userDownload = tuner.acquire("download", undefined, "foreground").then((release) => {
      order.push("user-download");
      return release;
    });
    const manualUpload = tuner.acquire("upload", undefined, "foreground").then((release) => {
      order.push("manual-upload");
      return release;
    });

    const [downloadRelease, manualUploadRelease] = await Promise.all([
      userDownload,
      manualUpload,
    ]);
    expect(order.slice(0, 2)).toEqual(["user-download", "manual-upload"]);
    expect(tuner.diagnostics().activeBulkRequests).toBe(TELEGRAM_MAX_BULK_REQUESTS);
    expect(tuner.diagnostics().activeBackgroundRequests).toBe(
      TELEGRAM_MAX_BACKGROUND_REQUESTS,
    );

    occupied[0]();
    const backupRelease = await waitingBackup;
    expect(order[2]).toBe("backup-upload");

    downloadRelease();
    manualUploadRelease();
    backupRelease();
    occupied.slice(1).forEach((release) => release());
  });

  it("prioritizes interactive RPCs over queued background work", async () => {
    const tuner = new TelegramNetworkTuner();
    tuner.getConcurrency("download", 6, 6);
    const holds = await Promise.all(
      Array.from({ length: TELEGRAM_MAX_BULK_REQUESTS }, () => tuner.acquire("download")),
    );
    const order: string[] = [];
    const background = tuner.acquireBackground().then((release) => {
      order.push("background");
      return release;
    });
    const interactive = tuner.acquireInteractive().then((release) => {
      order.push("interactive");
      return release;
    });
    holds[0]();
    const interactiveRelease = await interactive;
    expect(order[0]).toBe("interactive");
    holds[1]();
    const backgroundRelease = await background;
    expect(order).toContain("background");
    interactiveRelease();
    backgroundRelease();
    holds.slice(2).forEach((release) => release());
  });

  it("honors flood cooldown before granting queued transfer slots", async () => {
    vi.useFakeTimers();
    const tuner = new TelegramNetworkTuner();
    tuner.getConcurrency("upload", 2, 6);
    tuner.recordCongestion("upload", 6, 5_000);
    let granted = false;
    const waiting = tuner.acquire("upload").then((release) => {
      granted = true;
      return release;
    });
    await Promise.resolve();
    expect(granted).toBe(false);
    await vi.advanceTimersByTimeAsync(4_999);
    expect(granted).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    const release = await waiting;
    expect(granted).toBe(true);
    release();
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
    const nextRelease = await tuner.acquire("upload");
    nextRelease();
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
