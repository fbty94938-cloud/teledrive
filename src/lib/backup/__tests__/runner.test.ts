import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  createMemoryBackend,
  makeTeleFile,
  resetBackupTestState,
  type MemoryBackend,
} from "./helpers";
import { runBackup, resetBackupFloodWaitStateForTests } from "../runner";
import { isWslNetworkPath } from "../sourceFolders";
import { walkSourceFolders } from "../walker";
import { uploadFileToTelegram } from "../../telegram/uploader";
import { enqueueSave } from "../../storage/indexQueue";
import { isIndexReady, waitForIndexReady } from "../../telegram/indexReadiness";
import { deleteMessages } from "../telegramOps";
import {
  emptyManifest,
  KEEP_VERSIONS,
  loadManifest,
  saveManifest,
  type ManifestEntryV2,
} from "../manifest";
import { useFileStore } from "@/stores/fileStore";
import { useLicenseStore } from "@/stores/licenseStore";
import { useAuthStore } from "@/stores/authStore";
import { restoreSession } from "../../telegram/restoreSession";

const h = vi.hoisted(() => ({
  backend: null as MemoryBackend | null,
  /** Message ids Telegram reports as existing; null = none. */
  liveIds: null as Set<number> | null,
  platform: "desktop" as "desktop" | "android" | "ios",
  connectionStates: [] as boolean[],
  connectionErrors: [] as Error[],
  connectionCalls: 0,
  catalogRateLimited: false,
}));

vi.mock("@tauri-apps/api/core", () => ({
  invoke: (...args: any[]) => h.backend!.invoke(...args),
}));
vi.mock("../walker", () => ({ walkSourceFolders: vi.fn(), sanitizeFolderSegment: (s: string) => s }));
vi.mock("../../telegram/uploader", () => ({
  uploadFileToTelegram: vi.fn(),
  isHashedUploadResult: (value: any) =>
    Boolean(value) &&
    typeof value === "object" &&
    "message" in value &&
    "hash" in value,
}));
vi.mock("../../telegram/client", () => ({
  getReadyClient: vi.fn(async () => {
    h.connectionCalls += 1;
    const error = h.connectionErrors.shift();
    if (error) throw error;
    return {
      connected: h.connectionStates.shift() ?? true,
      getMessages: vi.fn(async (_peer: unknown, opts?: { ids?: number[] }) =>
        (opts?.ids ?? []).filter((id) => h.liveIds?.has(id)).map((id) => ({ id })),
      ),
    };
  }),
  getClient: () => ({
    connected: true,
    connect: vi.fn(async () => {}),
    getMessages: vi.fn(async (_peer: unknown, opts?: { ids?: number[] }) =>
      (opts?.ids ?? []).filter((id) => h.liveIds?.has(id)).map((id) => ({ id })),
    ),
    deleteMessages: vi.fn(async () => {}),
  }),
}));
vi.mock("../../telegram/restoreSession", () => ({
  restoreSession: vi.fn(async () => true),
  getLastRestoreNetworkError: () => null,
}));
vi.mock("../../secure/vault", () => ({
  getSecret: vi.fn(async (key: string) =>
    key.startsWith("telegram_channel_id") ? "chan_runner" : null,
  ),
  channelIdKey: (phone: string) => `telegram_channel_id_${phone}`,
  VAULT_KEY_CHANNEL_ID: "telegram_channel_id",
}));
vi.mock("../../runtime/bridge", async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  isWebRuntime: () => false,
}));
vi.mock("@/lib/platform", async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  isMobilePlatform: () => h.platform !== "desktop",
  getPlatform: () => h.platform,
}));
vi.mock("../../secure/deviceInfo", () => ({
  detectOS: () => "macos",
  getDeviceName: () => "Test Mac",
}));
vi.mock("../../storage/indexQueue", () => ({
  enqueueSave: vi.fn(async () => {}),
  isChannelQueueRateLimited: vi.fn(() => h.catalogRateLimited),
}));
vi.mock("../../telegram/indexReadiness", () => ({
  isIndexReady: vi.fn(() => true),
  waitForIndexReady: vi.fn(async () => true),
}));
vi.mock("../../storage/metadataStore", () => ({
  reconstructMissingFolders: (files: any[]) => ({ healedFiles: files }),
  resolveChannelInputPeer: async () => ({ id: 1 }),
}));
vi.mock("../../events", () => ({ logEvent: vi.fn() }));
vi.mock("../telegramOps", () => ({ deleteMessages: vi.fn(async () => {}) }));
vi.mock("@/i18n", () => ({ default: { t: (key: string) => key } }));

const walkMock = vi.mocked(walkSourceFolders);
const uploadMock = vi.mocked(uploadFileToTelegram);
const saveMock = vi.mocked(enqueueSave);
const readyMock = vi.mocked(isIndexReady);
const waitReadyMock = vi.mocked(waitForIndexReady);
const deleteMock = vi.mocked(deleteMessages);

const CHANNEL = "chan_runner";
const ROOT = "/root";

function walk(files: Array<{ relPath: string; absPath?: string; size?: number; mtimeMs?: number }>, overrides: Record<string, unknown> = {}) {
  return {
    files: files.map((f) => ({
      absPath: f.absPath ?? `${ROOT}/${f.relPath}`,
      relPath: f.relPath,
      size: f.size ?? 10,
      mtimeMs: f.mtimeMs ?? 1000,
    })),
    roots: [{ path: ROOT, status: "ok", skipped: 0 }],
    cancelled: false,
    complete: true,
    errors: [],
    ...overrides,
  } as any;
}

async function seed(entries: Record<string, ManifestEntryV2>, extra: Record<string, unknown> = {}) {
  const manifest = {
    ...emptyManifest(CHANNEL),
    deviceName: "Test Mac",
    deviceOs: "macos",
    entries,
    ...extra,
  };
  manifest.generation = await saveManifest(CHANNEL, manifest as any);
  return manifest;
}

beforeEach(() => {
  // A prior test may have used fake timers for long retry/FLOOD_WAIT paths.
  // Restore real timers before starting a new worker-pool/backup run.
  vi.useRealTimers();
  resetBackupTestState();
  resetBackupFloodWaitStateForTests();
  h.liveIds = null;
  h.platform = "desktop";
  h.connectionStates = [];
  h.connectionErrors = [];
  h.connectionCalls = 0;
  h.catalogRateLimited = false;
  vi.mocked(restoreSession).mockReset();
  vi.mocked(restoreSession).mockResolvedValue(true);
  vi.unstubAllGlobals();
  h.backend = createMemoryBackend();
  walkMock.mockReset();
  uploadMock.mockReset();
  saveMock.mockReset();
  saveMock.mockResolvedValue(undefined as any);
  readyMock.mockReset();
  readyMock.mockReturnValue(true);
  waitReadyMock.mockReset();
  waitReadyMock.mockResolvedValue(true);
  deleteMock.mockReset();
  deleteMock.mockResolvedValue(undefined as any);
  useAuthStore.setState({ phoneNumber: "+111", isAuthenticated: true });
  useLicenseStore.setState({
    backupFolders: { paths: [ROOT], excludes: [] },
    autoDeleteAfterBackup: false,
    license: {
      id: "local",
      plan: "PRO",
      purchasedAt: null,
      expiresAt: null,
      scheduledBackupIntervalMinutes: 60,
    },
  });
  uploadMock.mockImplementation(async () => ({ id: ++uploadId } as any));
});

let uploadId = 0;
beforeEach(() => {
  uploadId = 0;
});

describe("WSL source path safety", () => {
  it("recognizes standard, legacy, and extended UNC paths without matching local paths", () => {
    expect(isWslNetworkPath("\\\\wsl.localhost\\Ubuntu\\home\\user")).toBe(true);
    expect(isWslNetworkPath("\\\\wsl$\\Ubuntu\\home\\user\\Documents")).toBe(true);
    expect(isWslNetworkPath("\\\\?\\UNC\\wsl.localhost\\Ubuntu\\home\\user")).toBe(true);
    expect(isWslNetworkPath("C:\\Users\\user\\Documents")).toBe(false);
    expect(isWslNetworkPath("/mnt/c/Users/user/Documents")).toBe(false);
  });
});

describe("backup runner", () => {
  it("restores the saved Telegram session when backup starts before the client is initialized", async () => {
    h.connectionErrors.push(
      new Error("TelegramClient not initialized. Call initClient first."),
    );
    walkMock.mockResolvedValue(walk([]));

    const result = await runBackup({ triggeredBy: "manual" });

    expect(restoreSession).toHaveBeenCalledOnce();
    expect(h.connectionCalls).toBe(2);
    expect(result.status).toBe("success");
  });

  it("persists an active-run marker before upload and clears it on completion", async () => {
    walkMock.mockResolvedValue(walk([{ relPath: "restart-safe.txt" }]));
    let markerDuringUpload: string | null = null;
    uploadMock.mockImplementation(async () => {
      markerDuringUpload = (await loadManifest(CHANNEL)).activeRunId ?? null;
      return { id: 9901 } as any;
    });

    const result = await runBackup({ triggeredBy: "manual" });
    const finalManifest = await loadManifest(CHANNEL);

    expect(result.status).toBe("success");
    expect(markerDuringUpload).toMatch(/^backup-/);
    expect(finalManifest.activeRunId).toBeNull();
  });

  it("continues uploading later files after a file-specific Telegram error", async () => {
    walkMock.mockResolvedValue(
      walk([
        { relPath: "bad-large-file.bin" },
        { relPath: "good-after-error.txt" },
      ]),
    );
    uploadMock
      .mockRejectedValueOnce(new Error("FILE_PARTS_INVALID"))
      .mockResolvedValueOnce({ id: 8802 } as any);

    const result = await runBackup({ triggeredBy: "manual" });

    expect(uploadMock).toHaveBeenCalledTimes(2);
    expect(uploadMock.mock.calls.map((call) => call[1])).toEqual([
      "bad-large-file.bin",
      "good-after-error.txt",
    ]);
    expect(result.filesUploaded).toBe(1);
    expect(result.filesFailed).toBe(1);
    expect(result.status).toBe("partial");
    expect(result.error).toContain("bad-large-file.bin");
    expect(result.error).toContain("FILE_PARTS_INVALID");
  });

  it("repairs one rejected file and completes all 4,223 uploads", async () => {
    vi.useFakeTimers();
    const totalFiles = 4223;
    const repairedName = "file-002111.bin";
    const files = Array.from({ length: totalFiles }, (_, index) => ({
      relPath: `file-${String(index).padStart(6, "0")}.bin`,
    }));
    files[2111].relPath = repairedName;
    walkMock.mockResolvedValue(walk(files));

    let uploadCalls = 0;
    let repairedFileAttempts = 0;
    uploadMock.mockImplementation(async (_channelId, fileName) => {
      uploadCalls++;
      if (fileName === repairedName) {
        // Model the real uploader's internal repair: the runner receives only
        // the final successful Telegram message after the smaller-plan retry.
        try {
          if (repairedFileAttempts++ === 0) throw new Error("FILE_PARTS_INVALID");
        } catch (error) {
          expect(String(error)).toContain("FILE_PARTS_INVALID");
          repairedFileAttempts++;
        }
      }
      return { id: 20_000 + uploadCalls } as any;
    });

    const run = runBackup({ triggeredBy: "manual" });
    await vi.runAllTimersAsync();
    const result = await run;

    expect(result.totalFound).toBe(totalFiles);
    expect(uploadCalls).toBe(totalFiles);
    expect(repairedFileAttempts).toBe(2);
    expect(result.filesUploaded).toBe(totalFiles);
    expect(result.filesFailed).toBe(0);
    expect(result.status).toBe("success");
  }, 60_000);

  it("uploads two independent files concurrently and serializes their manifest commits", async () => {
    walkMock.mockResolvedValue(
      walk([
        { relPath: "parallel-a.bin" },
        { relPath: "parallel-b.bin" },
        { relPath: "parallel-c.bin" },
        { relPath: "parallel-d.bin" },
      ]),
    );

    let active = 0;
    let peak = 0;
    uploadMock.mockImplementation(async () => {
      active++;
      peak = Math.max(peak, active);
      await new Promise((resolve) => setTimeout(resolve, 15));
      active--;
      return { id: ++uploadId } as any;
    });

    const result = await runBackup({ triggeredBy: "manual" });

    expect(peak).toBe(2);
    expect(active).toBe(0);
    expect(result.filesUploaded).toBe(4);
    expect(result.filesFailed).toBe(0);
    expect(result.status).toBe("success");

    const manifest = await loadManifest(CHANNEL);
    expect(Object.keys(manifest.entries)).toHaveLength(4);
    expect(new Set(Object.values(manifest.entries).map((entry) => entry.messageId)).size).toBe(4);
  });

  it("stops the remaining batch when the Telegram session is invalid", async () => {
    walkMock.mockResolvedValue(
      walk([
        { relPath: "first.txt" },
        { relPath: "second.txt" },
        { relPath: "third.txt" },
      ]),
    );
    uploadMock.mockRejectedValue(new Error("AUTH_KEY_UNREGISTERED"));

    const result = await runBackup({ triggeredBy: "manual" });

    expect(uploadMock).toHaveBeenCalledTimes(2);
    expect(result.filesUploaded).toBe(0);
    expect(result.filesFailed).toBe(3);
    expect(result.status).toBe("failed");
  });

  it("preserves deep folder placement instead of rejecting paths longer than Telegram captions", async () => {
    const deepPath = `${"x".repeat(1_100)}/f.txt`;
    walkMock.mockResolvedValue(
      walk([
        { relPath: "ok1.txt" },
        { relPath: deepPath },
        { relPath: "ok2.txt" },
      ]),
    );

    const result = await runBackup({ triggeredBy: "manual" });

    expect(result.filesUploaded).toBe(3);
    expect(result.filesFailed).toBe(0);
    expect(result.status).toBe("success");
    expect(uploadMock).toHaveBeenCalledTimes(3);
    expect(String(uploadMock.mock.calls[1][4])).toContain("x".repeat(1_100));
  });

  it("replaces a changed file without leaving a duplicate", async () => {
    await seed({
      [`${ROOT}/a.txt`]: {
        mtimeMs: 1,
        size: 10,
        messageId: 10,
        folderPath: "/TeleDrive Backups/Test Mac/root",
        uploadedAt: new Date(1).toISOString(),
      },
    });
    useFileStore.setState({
      files: [
        makeTeleFile("backup_10", {
          name: "a.txt",
          size: 10,
          messageId: 10,
          folderPath: "/TeleDrive Backups/Test Mac/root",
        }),
      ],
    });
    walkMock.mockResolvedValue(walk([{ relPath: "a.txt", size: 20, mtimeMs: 2 }]));
    uploadMock.mockResolvedValue({ id: 20 } as any);

    const result = await runBackup({ triggeredBy: "manual" });

    expect(result.status).toBe("success");
    const backupFiles = useFileStore
      .getState()
      .files.filter((f) => f.messageId === 10 || f.messageId === 20);
    expect(backupFiles.map((f) => f.messageId)).toEqual([20]);
    // The previous upload is kept as a restorable version, not deleted.
    expect(deleteMock).not.toHaveBeenCalled();
    const loaded = await h.backend!.invoke("load_backup_manifest", { channelId: CHANNEL });
    const entry = JSON.parse(loaded.base).entries[`${ROOT}/a.txt`];
    expect(entry.messageId).toBe(20);
    expect(entry.versions.map((v: { messageId: number }) => v.messageId)).toEqual([10]);
  });

  it(`keeps the newest ${KEEP_VERSIONS} versions and deletes older ones`, async () => {
    const versions = Array.from({ length: KEEP_VERSIONS }, (_, i) => ({
      messageId: 9 - i,
      size: 10,
      uploadedAt: new Date(9 - i).toISOString(),
    }));
    await seed({
      [`${ROOT}/a.txt`]: {
        mtimeMs: 1,
        size: 10,
        messageId: 10,
        folderPath: "/TeleDrive Backups/Test Mac/root",
        uploadedAt: new Date(10).toISOString(),
        versions,
      },
    });
    walkMock.mockResolvedValue(walk([{ relPath: "a.txt", size: 20, mtimeMs: 2 }]));
    uploadMock.mockResolvedValue({ id: 20 } as any);

    await runBackup({ triggeredBy: "manual" });

    const expired = versions[KEEP_VERSIONS - 1].messageId;
    expect(deleteMock).toHaveBeenCalledWith(CHANNEL, [expired]);
    const loaded = await h.backend!.invoke("load_backup_manifest", { channelId: CHANNEL });
    const entry = JSON.parse(loaded.base).entries[`${ROOT}/a.txt`];
    expect(entry.versions.map((v: { messageId: number }) => v.messageId)).toEqual(
      [10, ...versions.slice(0, KEEP_VERSIONS - 1).map((v) => v.messageId)],
    );
    expect(entry.previousMessageIds).toBeUndefined();
  });

  it("does not delete expired versions when the final index save fails", async () => {
    const versions = Array.from({ length: KEEP_VERSIONS }, (_, i) => ({
      messageId: 9 - i,
      size: 10,
      uploadedAt: new Date(9 - i).toISOString(),
    }));
    await seed({
      [`${ROOT}/a.txt`]: {
        mtimeMs: 1,
        size: 10,
        messageId: 10,
        folderPath: "/TeleDrive Backups/Test Mac/root",
        uploadedAt: new Date(1).toISOString(),
        versions,
      },
    });
    walkMock.mockResolvedValue(walk([{ relPath: "a.txt", size: 20, mtimeMs: 2 }]));
    uploadMock.mockResolvedValue({ id: 20 } as any);
    saveMock.mockRejectedValueOnce(new Error("network down"));

    const result = await runBackup({ triggeredBy: "manual" });

    expect(result.filesUploaded).toBe(1);
    expect(deleteMock).not.toHaveBeenCalled();
    const loaded = await h.backend!.invoke("load_backup_manifest", {
      channelId: CHANNEL,
    });
    expect(JSON.parse(loaded.base).entries[`${ROOT}/a.txt`].previousMessageIds).toEqual([
      versions[KEEP_VERSIONS - 1].messageId,
    ]);
  });

  it("re-links a file already in the channel instead of uploading it again", async () => {
    // Empty manifest: a reinstall or a rebuilt record.
    h.backend!.hashFile = vi.fn(async () => "same-hash");
    useFileStore.setState({
      files: [
        makeTeleFile("backup_10", {
          name: "a.txt",
          size: 10,
          messageId: 10,
          folderPath: "/TeleDrive Backups/Test Mac (macos)/root",
          channelId: CHANNEL,
          uploadedAt: 1,
          hash: "same-hash",
        }),
      ],
    });
    walkMock.mockResolvedValue(walk([{ relPath: "a.txt", size: 10, mtimeMs: 5000 }]));

    const result = await runBackup({ triggeredBy: "manual" });

    expect(uploadMock).not.toHaveBeenCalled();
    expect(result.filesSkipped).toBe(1);
    const loaded = await h.backend!.invoke("load_backup_manifest", { channelId: CHANNEL });
    const entry = JSON.parse(loaded.base).entries[`${ROOT}/a.txt`];
    expect(entry).toMatchObject({ messageId: 10, mtimeMs: 5000, hash: "same-hash" });
  });

  it("uploads when the copy in the channel has different content", async () => {
    h.backend!.hashFile = vi.fn(async () => "local-hash");
    useFileStore.setState({
      files: [
        makeTeleFile("backup_10", {
          name: "a.txt",
          size: 10,
          messageId: 10,
          folderPath: "/TeleDrive Backups/Test Mac (macos)/root",
          channelId: CHANNEL,
          uploadedAt: Date.now(),
          hash: "remote-hash",
        }),
      ],
    });
    walkMock.mockResolvedValue(walk([{ relPath: "a.txt", size: 10 }]));

    await runBackup({ triggeredBy: "manual" });

    expect(uploadMock).toHaveBeenCalledTimes(1);
  });

  it("keeps uploading into the device folder the manifest already uses", async () => {
    await seed({
      [`${ROOT}/old.txt`]: {
        mtimeMs: 1000,
        size: 10,
        messageId: 10,
        folderPath: "/TeleDrive Backups/Old Name (macos)/root",
        uploadedAt: new Date(1).toISOString(),
      },
    });
    walkMock.mockResolvedValue(walk([{ relPath: "old.txt" }, { relPath: "new.txt" }]));

    const result = await runBackup({ triggeredBy: "manual" });

    expect(result.deviceRoot).toBe("/TeleDrive Backups/Old Name (macos)");
    expect(uploadMock.mock.calls[0][4]).toBe("/TeleDrive Backups/Old Name (macos)/root");
  });

  it("pauses new file uploads until the Telegram catalog queue clears its flood-wait", async () => {
    vi.useFakeTimers();
    h.catalogRateLimited = true;
    walkMock.mockResolvedValue(walk([
      { relPath: "first.txt" },
      { relPath: "second.txt" },
    ]));
    uploadMock.mockResolvedValue({ id: 9301 } as any);

    const run = runBackup({ triggeredBy: "manual" });
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();

    expect(uploadMock).not.toHaveBeenCalled();

    h.catalogRateLimited = false;
    await vi.advanceTimersByTimeAsync(1_000);
    const result = await run;

    expect(result.filesUploaded).toBe(2);
    expect(result.status).toBe("success");
    expect(uploadMock).toHaveBeenCalledTimes(2);
    vi.useRealTimers();
  });

  it("pauses every remaining backup worker after one upload receives Telegram FLOOD_WAIT", async () => {
    vi.useFakeTimers();
    const stored = new Map<string, string>();
    vi.stubGlobal("localStorage", {
      getItem: (key: string) => stored.get(key) ?? null,
      setItem: (key: string, value: string) => stored.set(key, String(value)),
      removeItem: (key: string) => { stored.delete(key); },
    });
    walkMock.mockResolvedValue(walk([
      { relPath: "first.txt" },
      { relPath: "second.txt" },
      { relPath: "third.txt" },
    ]));

    const started: string[] = [];
    uploadMock.mockImplementation(async (...args: any[]) => {
      const fileName = String(args[1]);
      const onRetry = args[6] as ((event: any) => void) | undefined;
      started.push(fileName);
      if (fileName === "first.txt") {
        onRetry?.({
          attempt: 1,
          maxAttempts: 5,
          waitMs: 2_000,
          floodSeconds: 2,
          label: "SaveFilePart(0)",
          error: new Error("FLOOD_WAIT_2"),
        });
      }
      return { id: 9_500 + started.length } as any;
    });

    const run = runBackup({ triggeredBy: "manual" });
    for (let i = 0; i < 30 && !started.includes("first.txt"); i++) await Promise.resolve();
    expect(started).toContain("first.txt");
    const startedBeforeCooldown = started.length;

    // The first worker's upload FloodWait is shared with every worker.
    await vi.advanceTimersByTimeAsync(1_500);
    expect(started).toHaveLength(startedBeforeCooldown);

    await vi.advanceTimersByTimeAsync(1_500);
    const result = await run;

    expect(result.status).toBe("success");
    expect(result.filesUploaded).toBe(3);
    expect(started).toHaveLength(3);
    expect(new Set(started)).toEqual(new Set(["first.txt", "second.txt", "third.txt"]));
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it("shares an exhausted file-part FloodWait with sibling workers before retrying the file", async () => {
    vi.useFakeTimers();
    const stored = new Map<string, string>();
    vi.stubGlobal("localStorage", {
      getItem: (key: string) => stored.get(key) ?? null,
      setItem: (key: string, value: string) => stored.set(key, String(value)),
      removeItem: (key: string) => { stored.delete(key); },
    });
    walkMock.mockResolvedValue(walk([
      { relPath: "first.txt" },
      { relPath: "second.txt" },
      { relPath: "third.txt" },
    ]));

    const started: string[] = [];
    let firstAttempts = 0;
    uploadMock.mockImplementation(async (...args: any[]) => {
      const fileName = String(args[1]);
      started.push(fileName);
      if (fileName === "first.txt" && firstAttempts++ === 0) {
        // Model the uploader exhausting its inner retries: the final error
        // reaches runBackup's catch path without a last onRetry callback.
        throw new Error("[SaveFilePart] Failed after 5 attempts: A wait of 2 seconds is required");
      }
      return { id: 9_700 + started.length } as any;
    });

    const run = runBackup({ triggeredBy: "manual" });
    await vi.advanceTimersByTimeAsync(0);
    expect(started).toContain("first.txt");
    const beforeDeadline = started.length;

    // The sibling worker may already have started, but no further file or
    // retry is allowed to start while the shared deadline remains active.
    await vi.advanceTimersByTimeAsync(1_500);
    expect(started).toHaveLength(beforeDeadline);

    await vi.advanceTimersByTimeAsync(1_500);
    const result = await run;

    expect(result.status).toBe("success");
    expect(result.filesUploaded).toBe(3);
    expect(firstAttempts).toBe(2);
    expect(started.filter((name) => name === "first.txt")).toHaveLength(2);
    expect(new Set(started)).toEqual(new Set(["first.txt", "second.txt", "third.txt"]));
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it("waits for Telegram to reconnect before beginning the backup", async () => {
    vi.useFakeTimers();
    h.connectionStates = [false, false, true];
    walkMock.mockResolvedValue(walk([{ relPath: "resume-after-network-restore.txt" }]));

    const run = runBackup({ triggeredBy: "manual" });
    await vi.runAllTimersAsync();
    const result = await run;

    expect(result.status).toBe("success");
    expect(result.filesUploaded).toBe(1);
    expect(h.connectionCalls).toBe(3);
    expect(uploadMock).toHaveBeenCalledTimes(1);
    expect(uploadMock.mock.calls[0][9]).toMatchObject({
      backupUploadId: expect.stringMatching(/^tdb/),
      retainCheckpoint: true,
    });
    vi.useRealTimers();
  });

  it("does not upload when the active-run marker cannot be saved", async () => {
    walkMock.mockResolvedValue(walk([{ relPath: "must-not-start.txt" }]));
    vi.mocked(h.backend!.invoke).mockImplementation(async (command: string) => {
      if (command === "load_backup_manifest") {
        return { base: null, generation: 0, journal: [] };
      }
      if (command === "save_backup_manifest") {
        throw new Error("manifest disk write failed");
      }
      return null;
    });

    const result = await runBackup({ triggeredBy: "manual" });

    expect(result.status).toBe("failed");
    expect(result.error).toMatch(/restart marker could not be saved/i);
    expect(uploadMock).not.toHaveBeenCalled();
  });

  it("does not upload when the durable backup manifest cannot be read", async () => {
    walkMock.mockResolvedValue(walk([{ relPath: "must-not-duplicate.txt" }]));
    vi.mocked(h.backend!.invoke).mockImplementation(async (command: string) => {
      if (command === "load_backup_manifest") {
        throw new Error("backup manifest storage unavailable");
      }
      return null;
    });

    const result = await runBackup({ triggeredBy: "manual" });
    expect(result.status).toBe("failed");
    expect(result.error).toMatch(/could not be verified|manifest/i);
    expect(uploadMock).not.toHaveBeenCalled();
  });

  it("waits through more than three Telegram FLOOD_WAIT responses and retries the same file", async () => {
    vi.useFakeTimers();
    walkMock.mockResolvedValue(walk([{ relPath: "a.txt" }, { relPath: "b.txt" }]));
    let calls = 0;
    const callsByFile = new Map<string, number>();
    uploadMock.mockImplementation(async (_channelId, fileName) => {
      calls++;
      const fileCalls = (callsByFile.get(fileName) ?? 0) + 1;
      callsByFile.set(fileName, fileCalls);
      if (fileName === "a.txt" && fileCalls <= 5) {
        throw new Error("[upload] Failed after 5 attempts: A wait of 1 seconds is required");
      }
      return { id: 100 + calls } as any;
    });

    const run = runBackup({ triggeredBy: "manual" });
    await vi.runAllTimersAsync();
    const result = await run;

    expect(result.status).toBe("success");
    expect(result.filesUploaded).toBe(2);
    expect(result.filesFailed).toBe(0);
    // File-level workers can interleave; all five retries must belong to a.txt,
    // while b.txt is allowed to complete independently in parallel.
    expect(callsByFile.get("a.txt")).toBe(6);
    expect(callsByFile.get("b.txt")).toBe(1);
    expect(calls).toBe(7);
  }, 15_000);

  it("keeps the same file queued through repeated transient network failures", async () => {
    vi.useFakeTimers();
    walkMock.mockResolvedValue(walk([{ relPath: "network-flaky.txt" }]));
    let calls = 0;
    uploadMock.mockImplementation(async () => {
      calls++;
      if (calls <= 7) throw new Error("Network timeout: connection reset");
      return { id: 900 + calls } as any;
    });

    const run = runBackup({ triggeredBy: "manual" });
    await vi.runAllTimersAsync();
    const result = await run;

    expect(result.status).toBe("success");
    expect(result.filesUploaded).toBe(1);
    expect(result.filesFailed).toBe(0);
    expect(uploadMock).toHaveBeenCalledTimes(8);
    expect(uploadMock.mock.calls.every((call) => call[1] === "network-flaky.txt")).toBe(true);
  }, 15_000);

  it("cancels between files and leaves old messages alone", async () => {
    const controller = new AbortController();
    walkMock.mockResolvedValue(
      walk([{ relPath: "a.txt" }, { relPath: "b.txt" }, { relPath: "c.txt" }]),
    );
    uploadMock.mockImplementation(async () => {
      const id = ++uploadId;
      if (id === 2) controller.abort();
      return { id } as any;
    });

    const result = await runBackup({
      triggeredBy: "manual",
      signal: controller.signal,
    });

    expect(result.status).toBe("cancelled");
    expect(result.filesUploaded).toBe(2);
    expect(uploadMock.mock.calls.every((call) => call[9]?.signal === controller.signal)).toBe(true);
    expect(deleteMock).not.toHaveBeenCalled();
  });

  it("adopts an upload left by a crash instead of re-uploading", async () => {
    await seed({}, { lastAttemptAt: Date.now() - 60_000 });
    walkMock.mockResolvedValue(walk([{ relPath: "a.txt", size: 10, mtimeMs: 5 }]));
    const folderPath = "/TeleDrive Backups/Test Mac (macos)/root";
    useFileStore.setState({
      files: [
        makeTeleFile("recovered_77", {
          name: "a.txt",
          size: 10,
          messageId: 77,
          folderPath,
          uploadedAt: Date.now() - 10_000,
          channelId: CHANNEL,
        }),
      ],
    });

    const result = await runBackup({ triggeredBy: "manual" });

    expect(result.filesUploaded).toBe(0);
    expect(result.filesSkipped).toBe(1);
    expect(uploadMock).not.toHaveBeenCalled();
    const loaded = await h.backend!.invoke("load_backup_manifest", {
      channelId: CHANNEL,
    });
    expect(JSON.parse(loaded.base).entries[`${ROOT}/a.txt`].messageId).toBe(77);
  });

  it("reports failure without uploading when the index is not ready", async () => {
    walkMock.mockResolvedValue(walk([{ relPath: "a.txt" }]));
    waitReadyMock.mockResolvedValue(false);

    const result = await runBackup({ triggeredBy: "manual" });

    expect(result.status).toBe("failed");
    expect(result.filesUploaded).toBe(0);
    expect(uploadMock).not.toHaveBeenCalled();
  });

  it("reports partial when a root is missing", async () => {
    walkMock.mockResolvedValue(
      walk([{ relPath: "a.txt" }], {
        roots: [
          { path: ROOT, status: "ok", skipped: 0 },
          { path: "/missing", status: "missing", skipped: 0 },
        ],
        complete: false,
      }),
    );

    const result = await runBackup({ triggeredBy: "manual" });

    expect(result.status).toBe("partial");
    expect(result.missingFolders).toEqual(["/missing"]);
    expect(result.filesUploaded).toBe(1);
  });

  it("sweeps every prior id only when referenced nowhere", async () => {
    await seed({
      [`${ROOT}/a.txt`]: {
        mtimeMs: 1,
        size: 10,
        messageId: 20,
        folderPath: "/TeleDrive Backups/Test Mac/root",
        uploadedAt: new Date(1).toISOString(),
        previousMessageIds: [10, 11],
      },
      [`${ROOT}/b.txt`]: {
        mtimeMs: 1,
        size: 10,
        messageId: 30,
        folderPath: "/TeleDrive Backups/Test Mac/root",
        uploadedAt: new Date(1).toISOString(),
      },
    }, { garbage: [{ messageId: 12, folderPath: "/", since: 1 }] });
    useFileStore.setState({
      files: [
        makeTeleFile("backup_20", { messageId: 20, name: "a.txt", folderPath: "/TeleDrive Backups/Test Mac/root" }),
        makeTeleFile("backup_30", { messageId: 30, name: "b.txt", folderPath: "/TeleDrive Backups/Test Mac/root" }),
        makeTeleFile("backup_11", { messageId: 11, name: "old.txt", folderPath: "/TeleDrive Backups/Test Mac/root" }),
      ],
    });
    walkMock.mockResolvedValue(
      walk([
        { relPath: "a.txt", mtimeMs: 1, size: 10 },
        { relPath: "b.txt", mtimeMs: 1, size: 10 },
      ]),
    );

    await runBackup({ triggeredBy: "manual" });

    const deleted = deleteMock.mock.calls.flatMap((call) => call[1] as number[]);
    expect(deleted.sort((a, b) => a - b)).toEqual([10, 12]);
  });

  describe("delete from disk after backup", () => {
    const FOLDER = "/TeleDrive Backups/Test Mac/root";
    const deleteCalls = () =>
      vi
        .mocked(h.backend!.invoke)
        .mock.calls.filter(([command]) => command === "delete_backed_up_files");

    async function seedBackedUp() {
      await seed({
        [`${ROOT}/same.txt`]: { mtimeMs: 1000, size: 10, messageId: 10, folderPath: FOLDER, uploadedAt: new Date(1).toISOString() },
        [`${ROOT}/edited.txt`]: { mtimeMs: 1, size: 10, messageId: 11, folderPath: FOLDER, uploadedAt: new Date(1).toISOString() },
        [`${ROOT}/gone.txt`]: { mtimeMs: 1000, size: 10, messageId: 12, folderPath: FOLDER, uploadedAt: new Date(1).toISOString() },
      });
      useFileStore.setState({
        files: [10, 11, 12].map((id) =>
          makeTeleFile(`backup_${id}`, { messageId: id, channelId: CHANNEL, folderPath: FOLDER }),
        ),
      });
      walkMock.mockResolvedValue(
        walk([
          { relPath: "same.txt" },
          { relPath: "edited.txt", mtimeMs: 2000 }, // changed: uploaded this run as id 1
          { relPath: "gone.txt" },
          { relPath: "new.txt" }, // new: uploaded this run as id 2
        ]),
      );
    }

    it("is off by default", async () => {
      await seedBackedUp();
      h.liveIds = new Set([1, 2, 10, 11, 12]);

      const result = await runBackup({ triggeredBy: "manual" });

      expect(result.filesDeleted).toBe(0);
      expect(deleteCalls()).toHaveLength(0);
    });

    it("never deletes a WSL UNC source even if automatic deletion is enabled", async () => {
      await seedBackedUp();
      useLicenseStore.setState({
        backupFolders: {
          paths: ["\\\\wsl.localhost\\Ubuntu\\home\\user\\Projects"],
          excludes: [],
        },
        autoDeleteAfterBackup: true,
      });
      h.liveIds = new Set([1, 2, 10, 11, 12]);

      const result = await runBackup({ triggeredBy: "manual" });

      expect(deleteCalls()).toHaveLength(0);
      expect(result.filesDeleted).toBe(0);
    });

    it("deletes only files whose current content is confirmed in Telegram", async () => {
      useLicenseStore.setState({ autoDeleteAfterBackup: true });
      await seedBackedUp();
      // Message 12 no longer exists in the channel.
      h.liveIds = new Set([1, 2, 10, 11]);

      const result = await runBackup({ triggeredBy: "manual" });

      const [[, args]] = deleteCalls() as unknown as [[string, { roots: string[]; files: { path: string }[] }]];
      expect(args.roots).toEqual([ROOT]);
      expect(args.files.map((f) => f.path).sort()).toEqual(
        [`${ROOT}/edited.txt`, `${ROOT}/new.txt`, `${ROOT}/same.txt`],
      );
      expect(result.filesDeleted).toBe(3);
    });

    it("deletes nothing when the index could not be saved to Telegram", async () => {
      useLicenseStore.setState({ autoDeleteAfterBackup: true });
      await seedBackedUp();
      h.liveIds = new Set([1, 2, 10, 11, 12]);
      saveMock.mockRejectedValue(new Error("network down"));

      const result = await runBackup({ triggeredBy: "manual" });

      expect(deleteCalls()).toHaveLength(0);
      expect(result.filesDeleted).toBe(0);
    });

    it("deletes nothing when Telegram cannot confirm the copies", async () => {
      useLicenseStore.setState({ autoDeleteAfterBackup: true });
      await seedBackedUp();
      h.liveIds = null;

      await runBackup({ triggeredBy: "manual" });

      expect(deleteCalls()).toHaveLength(0);
    });
  });

  describe("walk failure diagnostics and Android storage access", () => {
    it("surfaces permission error details when every configured folder is unreadable", async () => {
      walkMock.mockResolvedValue(
        walk([], {
          roots: [{ path: ROOT, status: "unreadable", skipped: 0 }],
          complete: false,
          errors: [{ path: ROOT, code: "permission_denied" }],
        }),
      );

      const result = await runBackup({ triggeredBy: "manual" });

      expect(result.status).toBe("failed");
      expect(result.missingFolders).toEqual([ROOT]);
      expect(result.error).toBe("messages:backup.errors.permissionDenied");
    });

    it("fails fast on Android when shared storage access has not been granted", async () => {
      h.platform = "android";
      vi.stubGlobal("window", {
        TeleDriveAndroidStorage: {
          hasBackupStoragePermission: () => false,
        },
      });
      useLicenseStore.setState({
        backupFolders: { paths: ["/storage/emulated/0/DCIM/Camera"], excludes: [] },
      });

      const result = await runBackup({ triggeredBy: "manual" });

      expect(result.status).toBe("failed");
      expect(result.error).toBe("messages:backup.errors.androidStoragePermission");
      expect(result.missingFolders).toEqual(["/storage/emulated/0/DCIM/Camera"]);
      expect(walkMock).not.toHaveBeenCalled();
    });

    it("proceeds with folder walk on Android once storage access is granted", async () => {
      h.platform = "android";
      vi.stubGlobal("window", {
        TeleDriveAndroidStorage: {
          hasBackupStoragePermission: () => true,
        },
      });
      const androidFolder = "/storage/emulated/0/DCIM/Camera";
      useLicenseStore.setState({
        backupFolders: { paths: [androidFolder], excludes: [] },
      });
      walkMock.mockResolvedValue({
        files: [
          {
            absPath: `${androidFolder}/IMG_001.jpg`,
            relPath: "IMG_001.jpg",
            size: 1024,
            mtimeMs: 1000,
          },
        ],
        roots: [{ path: androidFolder, status: "ok", skipped: 0 }],
        cancelled: false,
        complete: true,
        errors: [],
      } as any);

      const result = await runBackup({ triggeredBy: "manual" });

      expect(walkMock).toHaveBeenCalledTimes(1);
      expect(result.status).toBe("success");
      expect(result.filesUploaded).toBe(1);
    });
  });
});
