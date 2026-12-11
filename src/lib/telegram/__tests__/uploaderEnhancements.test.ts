import { beforeEach, describe, expect, it, vi } from "vitest";
import { createHash } from "node:crypto";
import { Api } from "telegram";
import { telegramNetworkTuner } from "../networkTuning";

const {
  invokeMock,
  sendFileMock,
  getMeMock,
  getMessagesMock,
  getInputEntityMock,
  uploadFileMock,
  getResponseMessageMock,
} = vi.hoisted(() => ({
  invokeMock: vi.fn(),
  sendFileMock: vi.fn(),
  getMeMock: vi.fn(),
  getMessagesMock: vi.fn(),
  getInputEntityMock: vi.fn(),
  uploadFileMock: vi.fn(),
  getResponseMessageMock: vi.fn(),
}));

vi.mock("@tauri-apps/api/core", () => ({
  invoke: vi.fn(),
}));

vi.mock("../client", () => ({
  getReadyClient: async () => ({
    connected: true,
    invoke: invokeMock,
    sendFile: sendFileMock,
    getMe: getMeMock,
    getMessages: getMessagesMock,
    getInputEntity: getInputEntityMock,
    uploadFile: uploadFileMock,
    _getResponseMessage: getResponseMessageMock,
  }),
}));

import {
  CLEAN_ACKS_FOR_CONCURRENCY_RECOVERY,
  DEFAULT_BIG_PART_CONCURRENCY,
  FREE_MAX_FILE_PARTS,
  nextConcurrencyAfterCleanAck,
  nextConcurrencyAfterFlood,
  PREMIUM_MAX_FILE_PARTS,
  resetCachedPremiumStatus,
  UPLOAD_CHUNK_SIZE,
  uploadFileToTelegram,
  detectAccountIsPremium,
  validateUploadSizeForAccount,
} from "../uploader";

beforeEach(() => {
  telegramNetworkTuner.reset("upload");
  resetCachedPremiumStatus();
  invokeMock.mockReset().mockResolvedValue(true);
  sendFileMock.mockReset().mockResolvedValue({ id: 500 });
  getMeMock.mockReset().mockResolvedValue({ premium: false });
  getMessagesMock.mockReset().mockResolvedValue([]);
  getInputEntityMock.mockReset().mockResolvedValue({ id: "peer" });
  uploadFileMock.mockReset().mockResolvedValue(undefined);
  getResponseMessageMock.mockReset().mockImplementation((_request: any) => ({ id: 500 }));
});

describe("validateUploadSizeForAccount", () => {
  it("enforces standard 4,000-part (~2 GB) and Premium 8,000-part (~4 GB) limits", () => {
    const freeCap = FREE_MAX_FILE_PARTS * UPLOAD_CHUNK_SIZE;
    const premiumCap = PREMIUM_MAX_FILE_PARTS * UPLOAD_CHUNK_SIZE;

    expect(validateUploadSizeForAccount(0, true)).toMatchObject({ ok: false, reason: "empty" });
    expect(validateUploadSizeForAccount(freeCap, false)).toMatchObject({ ok: true });
    expect(validateUploadSizeForAccount(freeCap + 1, false)).toMatchObject({
      ok: false,
      reason: "exceeds_free_limit",
    });
    expect(validateUploadSizeForAccount(freeCap + 1, true)).toMatchObject({
      ok: true,
      isBig: true,
    });
    expect(validateUploadSizeForAccount(premiumCap + 1, true)).toMatchObject({
      ok: false,
      reason: "exceeds_premium_limit",
    });
    // Unknown account status does not false-reject 2-4 GB uploads
    expect(validateUploadSizeForAccount(freeCap + 1024, null)).toMatchObject({ ok: true });
  });
});

describe("uploadFileToTelegram enhancements", () => {
  it("propagates backup preflight FloodWait instead of swallowing it as unknown Premium status", async () => {
    const flood = new Error("A wait of 596 seconds is required");
    getMeMock.mockRejectedValueOnce(flood);

    await expect(
      detectAccountIsPremium({
        backupUploadId: "tdb_preflight_flood",
      }),
    ).rejects.toBe(flood);
  });

  it("rejects pre-flight when non-Premium account exceeds ~2 GB without uploading chunks", async () => {
    getMeMock.mockResolvedValueOnce({ premium: false });
    const overFreeSize = FREE_MAX_FILE_PARTS * UPLOAD_CHUNK_SIZE + 512;
    const fakeFile = new File([new Uint8Array(1)], "oversize.iso");

    await expect(
      uploadFileToTelegram(
        "-100123",
        "oversize.iso",
        overFreeSize,
        fakeFile,
        "/",
        undefined,
        undefined,
        false,
        null,
        { allowMultiSegment: false }
      )
    ).rejects.toThrow();

    expect(invokeMock).not.toHaveBeenCalled();
    expect(sendFileMock).not.toHaveBeenCalled();
  });

  it("holds backup part and finalize requests until the catalog cooldown clears", async () => {
    const payload = new Uint8Array([1, 2, 3, 4]);
    const fakeFile = new File([payload], "catalog-paused.txt", { type: "text/plain" });
    let releasePermit!: () => void;
    let markWaiting!: () => void;
    let released = false;
    const blocked = new Promise<void>((resolve) => { releasePermit = resolve; });
    const waiting = new Promise<void>((resolve) => { markWaiting = resolve; });
    const waitForTelegramUploadPermit = vi.fn(async () => {
      if (released) return;
      markWaiting();
      await blocked;
    });

    const run = uploadFileToTelegram(
      "-100123",
      "catalog-paused.txt",
      payload.length,
      fakeFile,
      "/Backup",
      undefined,
      undefined,
      false,
      null,
      {
        backupUploadId: "tdb_catalog_pause",
        checkpointKey: "backup-catalog-pause",
        waitForTelegramUploadPermit,
      },
    );

    await waiting;
    expect(invokeMock).not.toHaveBeenCalled();
    expect(sendFileMock).not.toHaveBeenCalled();
    // A paused upload must not keep a shared scheduler slot occupied.
    expect(telegramNetworkTuner.diagnostics().activeRequests).toBe(0);

    released = true;
    releasePermit();
    await run;

    // One part, peer resolution, and final SendMedia each acquire a permit.
    expect(waitForTelegramUploadPermit).toHaveBeenCalledTimes(3);
    expect(invokeMock).toHaveBeenCalled();
  });

  it("pipelines big-file chunks (>10 MB), keeps SHA-256 deterministic, and passes thumb to sendFile", async () => {
    // 10.5 MiB -> 21 chunks (SaveBigFilePart)
    const size = 10 * 1024 * 1024 + 512 * 1024;
    const payload = new Uint8Array(size);
    for (let i = 0; i < size; i += 4096) {
      payload[i] = (i >> 12) & 0xff;
    }
    const expectedHash = createHash("sha256").update(payload).digest("hex");
    const fakeFile = new File([payload], "movie.mp4", { type: "video/mp4" });
    const thumbBytes = new Uint8Array([0xff, 0xd8, 0xff, 0xd9]);

    const seenParts = new Set<number>();
    invokeMock.mockImplementation(async (req: any) => {
      seenParts.add(req.filePart);
      return true;
    });

    const progresses: number[] = [];
    const res = await uploadFileToTelegram(
      "-100123",
      "movie.mp4",
      size,
      fakeFile,
      "/Movies",
      (uploaded) => progresses.push(uploaded),
      undefined,
      true,
      thumbBytes
    );

    expect(seenParts.size).toBe(21);
    expect(progresses[progresses.length - 1]).toBe(size);
    expect(res.hash).toBe(expectedHash);
    expect(sendFileMock).toHaveBeenCalledTimes(1);
    expect(sendFileMock.mock.calls[0][1].thumb).toBeDefined();
    expect(sendFileMock.mock.calls[0][1].caption).toBe('teledrive_file:{"folder":"/Movies"}');
  });

  it("pipelines multi-part uploads up to 6 concurrent SaveFilePart RPCs and preserves SHA-256", async () => {
    expect(DEFAULT_BIG_PART_CONCURRENCY).toBe(6);

    // 2.5 MiB -> 5 parts using SaveFilePart (not SaveBigFilePart)
    const size = 6 * 1024 * 1024 + 512 * 1024;
    const payload = new Uint8Array(size);
    for (let i = 0; i < size; i += 251) {
      payload[i] = i & 0xff;
    }
    const expectedHash = createHash("sha256").update(payload).digest("hex");
    const fakeFile = new File([payload], "bundle.zip", { type: "application/zip" });

    let inFlight = 0;
    let maxInFlight = 0;
    const uploadedParts = new Map<number, Uint8Array>();
    invokeMock.mockImplementation(async (req: any) => {
      inFlight++;
      maxInFlight = Math.max(maxInFlight, inFlight);
      await new Promise((r) => setTimeout(r, 15));
      inFlight--;
      uploadedParts.set(req.filePart, new Uint8Array(req.bytes));
      return true;
    });

    const res = await uploadFileToTelegram(
      "-100123",
      "bundle.zip",
      size,
      fakeFile,
      "/",
      undefined,
      undefined,
      true
    );

    expect(maxInFlight).toBeGreaterThanOrEqual(5);
    expect(maxInFlight).toBeLessThanOrEqual(6);
    expect(uploadedParts.size).toBe(13);
    expect(res.hash).toBe(expectedHash);
  }, 15_000);

  it("adopts a Telegram message after a lost acknowledgement", async () => {
    vi.useFakeTimers();
    const payload = new Uint8Array([1, 2, 3, 4]);
    const fakeFile = new File([payload], "ambiguous.txt", { type: "text/plain" });
    let committed: any[] = [];
    const requests: any[] = [];
    invokeMock.mockImplementation(async (request: any) => {
      if (request instanceof Api.messages.SendMedia) {
        requests.push(request);
        expect(request.message).toContain('"backupId":"tdb_test"');
        committed = [{ id: 777, message: request.message }];
        throw new Error("Network timeout: connection reset");
      }
      return true;
    });
    getMessagesMock.mockImplementation(async (_peer: unknown, params: any) => {
      expect(params.search).toBe("tdb_test");
      return committed;
    });

    const run = uploadFileToTelegram(
      "-100123",
      "ambiguous.txt",
      payload.length,
      fakeFile,
      "/Backup",
      undefined,
      undefined,
      false,
      null,
      { backupUploadId: "tdb_test", checkpointKey: "backup-checkpoint" },
    );
    await vi.runAllTimersAsync();
    const result = await run;

    expect(result.id).toBe(777);
    expect(requests).toHaveLength(1);
    expect(requests[0].randomId).toBeDefined();
    expect(sendFileMock).not.toHaveBeenCalled();
    expect(getMessagesMock).toHaveBeenCalledTimes(1);
    vi.useRealTimers();
  });

  it("reuses the same Telegram randomId when search has not indexed the accepted message yet", async () => {
    vi.useFakeTimers();
    const payload = new Uint8Array([1, 2, 3, 4]);
    const fakeFile = new File([payload], "delayed-search.txt", { type: "text/plain" });
    const requests: any[] = [];
    let sendAttempts = 0;
    invokeMock.mockImplementation(async (request: any) => {
      if (request instanceof Api.messages.SendMedia) {
        requests.push(request);
        sendAttempts += 1;
        if (sendAttempts === 1) {
          throw new Error("Network timeout: connection reset");
        }
      }
      return true;
    });
    getMessagesMock.mockResolvedValue([]);

    const run = uploadFileToTelegram(
      "-100123",
      "delayed-search.txt",
      payload.length,
      fakeFile,
      "/Backup",
      undefined,
      undefined,
      false,
      null,
      { backupUploadId: "tdb_delayed", checkpointKey: "backup-checkpoint-delayed" },
    );
    await vi.runAllTimersAsync();
    const result = await run;

    expect(result.id).toBe(500);
    expect(requests).toHaveLength(2);
    expect(requests[0].randomId.toString()).toBe(requests[1].randomId.toString());
    expect(getMessagesMock).toHaveBeenCalledTimes(1);
    vi.useRealTimers();
  });

  it("automatically repairs a rejected file layout and preserves its original folder and name", async () => {
    const size = 2 * 1024 * 1024 + 512 * 1024;
    const payload = new Uint8Array(size);
    const fakeFile = new File([payload], "payload.bin", { type: "application/octet-stream" });
    const sendRequests: any[] = [];
    let messageId = 700;

    invokeMock.mockImplementation(async (request: any) => {
      if (request instanceof Api.messages.SendMedia) {
        sendRequests.push(request);
        if (sendRequests.length === 1) throw new Error("FILE_PARTS_INVALID");
      }
      return true;
    });
    getResponseMessageMock.mockImplementation(() => ({ id: ++messageId }));

    const result = await uploadFileToTelegram(
      "-100123",
      "payload.bin",
      size,
      fakeFile,
      "/Work/Projects/Exact Destination",
      undefined,
      undefined,
      false,
      null,
      {
        backupUploadId: "tdb_repair_layout_test",
        checkpointKey: "backup-repair-layout-test",
        retainCheckpoint: true,
      },
    );

    expect(sendRequests).toHaveLength(4);
    expect(result.segments).toHaveLength(3);
    const firstRepair = JSON.parse(
      sendRequests[1].message.slice("teledrive_file:".length),
    );
    expect(firstRepair).toMatchObject({
      folder: "/Work/Projects/Exact Destination",
      name: "payload.bin",
      seg: 0,
      totalSegs: 3,
      backupId: "tdb_repair_layout_test:repair:1",
    });
    const secondRepair = JSON.parse(
      sendRequests[2].message.slice("teledrive_file_part:".length),
    );
    expect(secondRepair).toMatchObject({
      folder: "/Work/Projects/Exact Destination",
      name: "payload.bin",
      seg: 1,
      totalSegs: 3,
    });
    expect(sendRequests[3].message).toContain('"seg":2');
    expect(sendRequests[3].message).toContain('"name":"payload.bin"');

    const { clearUploadRecoveryState } = await import("../../upload/uploadCheckpoints");
    clearUploadRecoveryState("backup-repair-layout-test");
  });

  it("keeps a compact recovery marker when the original destination path exceeds the Telegram caption limit", async () => {
    const deepFolder = `/${"deep-folder/".repeat(150)}`;
    const payload = new Uint8Array([1, 2, 3, 4]);
    const fakeFile = new File([payload], "deep.txt", { type: "text/plain" });

    await uploadFileToTelegram(
      "-100123",
      "deep.txt",
      payload.length,
      fakeFile,
      deepFolder,
      undefined,
      undefined,
      false,
      null,
      { backupUploadId: "tdb_deep_path", checkpointKey: "backup-deep-path" },
    );

    const mediaCall = invokeMock.mock.calls.find(
      ([request]) => request instanceof Api.messages.SendMedia,
    );
    expect(mediaCall).toBeDefined();
    expect(mediaCall![0].message).toContain('"backupId":"tdb_deep_path"');
    expect(mediaCall![0].message).not.toContain("deep-folder");
    expect(mediaCall![0].message.length).toBeLessThanOrEqual(1024);
  });

  it("persists the selected repair tier until the backup manifest commits", async () => {
    const {
      loadUploadRecoveryTier,
      saveUploadRecoveryTier,
      clearUploadRecoveryState,
    } = await import("../../upload/uploadCheckpoints");
    const key = "checkpoint-repair-tier-test";

    saveUploadRecoveryTier(key, 2);
    expect(loadUploadRecoveryTier(key)).toBe(2);

    clearUploadRecoveryState(key);
    expect(loadUploadRecoveryTier(key)).toBe(0);
  });

  it("disables GramJS markdown parsing on teledrive_file captions so punctuation like ** and __ is preserved", async () => {
    const payload = new Uint8Array([1, 2, 3, 4]);
    const fakeFile = new File([payload], "note__v1**.txt", { type: "text/plain" });

    await uploadFileToTelegram(
      "-100123",
      "note__v1**.txt",
      payload.length,
      fakeFile,
      "/__Work__/**Drafts**"
    );

    expect(sendFileMock).toHaveBeenCalledTimes(1);
    expect(sendFileMock.mock.calls[0][1].parseMode).toBe(false);
    expect(sendFileMock.mock.calls[0][1].caption).toBe(
      'teledrive_file:{"folder":"/__Work__/**Drafts**"}'
    );
  });

  it("halves concurrency on flood wait and gradually recovers after sustained clean ACKs (#213)", () => {
    expect(nextConcurrencyAfterFlood(4)).toBe(2);
    expect(nextConcurrencyAfterFlood(2)).toBe(1);
    expect(nextConcurrencyAfterFlood(1)).toBe(1);

    let concurrency = 2;
    let clean = 0;
    for (let k = 0; k < CLEAN_ACKS_FOR_CONCURRENCY_RECOVERY - 1; k++) {
      const next = nextConcurrencyAfterCleanAck(concurrency, 4, clean);
      concurrency = next.concurrency;
      clean = next.cleanAcksSinceDrop;
    }
    expect(concurrency).toBe(2);
    expect(clean).toBe(CLEAN_ACKS_FOR_CONCURRENCY_RECOVERY - 1);

    const recovered = nextConcurrencyAfterCleanAck(concurrency, 4, clean);
    expect(recovered).toEqual({ concurrency: 3, cleanAcksSinceDrop: 0 });
  });
});

