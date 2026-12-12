import { beforeEach, describe, expect, it, vi } from "vitest";
import { useAuthStore } from "@/stores/authStore";
import { useFileStore } from "@/stores/fileStore";

const h = vi.hoisted(() => ({
  invoke: vi.fn(),
  getSecret: vi.fn(async () => "-100123456"),
  toastError: vi.fn(),
  toastWarning: vi.fn(),
  toastInfo: vi.fn(),
  toastLoading: vi.fn(() => "toast-id"),
  toastDismiss: vi.fn(),
}));

vi.mock("@tauri-apps/api/core", () => ({
  invoke: h.invoke,
}));

vi.mock("@/lib/secure/vault", () => ({
  VAULT_KEY_CHANNEL_ID: "teledrive_channel_id",
  channelIdKey: (phone: string) => `teledrive_channel_id:${phone}`,
  getSecret: h.getSecret,
}));

vi.mock("sonner", () => ({
  toast: {
    error: h.toastError,
    warning: h.toastWarning,
    info: h.toastInfo,
    loading: h.toastLoading,
    dismiss: h.toastDismiss,
    success: vi.fn(),
  },
}));

import {
  addFilesToUploadQueue,
  beginWinFspStageEdit,
  enqueueWinFspStagedWrite,
  enqueueNativePathsForUpload,
  endWinFspStageEdit,
  recoverPendingWinFspWrites,
  registerWinFspStageRenameReconciler,
  retryAllFailedUploads,
} from "../uploadManager";

describe("folder upload & native drop batch queue", () => {
  beforeEach(() => {
    h.invoke.mockReset();
    h.toastError.mockClear();
    h.toastWarning.mockClear();
    h.toastInfo.mockClear();
    useAuthStore.setState({
      isAuthenticated: true,
      phoneNumber: "+911234567890",
    });
    useFileStore.setState({
      files: [],
      currentFolder: "/Work",
      uploadQueue: [],
      bootstrapComplete: false,
      indexLoadState: "loading",
    });
  });

  it("collects native dropped CJK folder hierarchies, creates empty subfolders, and queues path uploads", async () => {
    h.invoke.mockImplementation(async (cmd: string) => {
      if (cmd === "collect_upload_paths") {
        return {
          files: [
            {
              abs_path: "C:\\Data\\日本語フォルダ\\中文目录\\レポート.pdf",
              name: "レポート.pdf",
              size: 2048,
              relative_path: "日本語フォルダ/中文目录/レポート.pdf",
            },
            {
              abs_path: "C:\\Data\\日本語フォルダ\\empty_marker.txt",
              name: "empty_marker.txt",
              size: 0,
              relative_path: "日本語フォルダ/empty_marker.txt",
            },
            {
              abs_path: "C:\\Data\\single.png",
              name: "single.png",
              size: 512,
              relative_path: null,
            },
          ],
          empty_folder_paths: ["/日本語フォルダ/空サブ"],
          skipped_errors: [],
          truncated: false,
        };
      }
      return null;
    });

    await enqueueNativePathsForUpload(["C:\\Data\\日本語フォルダ", "C:\\Data\\single.png"]);

    const { files, uploadQueue } = useFileStore.getState();

    // Empty subfolder tree created relative to current folder ("/Work")
    const folderNames = files
      .filter((f) => f.mime === "inode/directory")
      .map((f) => `${f.folderPath === "/" ? "" : f.folderPath}/${f.name}`);
    expect(folderNames).toContain("/Work");
    expect(folderNames).toContain("/Work/日本語フォルダ");
    expect(folderNames).toContain("/Work/日本語フォルダ/空サブ");

    // Non-empty files queued with preserved relative destinations and native disk paths
    expect(uploadQueue).toHaveLength(2);
    expect(uploadQueue[0]).toMatchObject({
      name: "レポート.pdf",
      size: 2048,
      folderPath: "/Work/日本語フォルダ/中文目录",
      status: "pending",
    });
    expect(uploadQueue[1]).toMatchObject({
      name: "single.png",
      size: 512,
      folderPath: "/Work",
      status: "pending",
    });

    // Single 0-byte file showed error toast without blocking valid files
    expect(h.toastError).toHaveBeenCalledTimes(1);
  });

  it("coalesces concurrent T: recovery and places each durable stage in the shared upload queue once", async () => {
    const stage = {
      stageId: "stage-test-42",
      relativePath: "Projects/TRACEVEIL-X/src/index.ts",
      localPath: "C:\\TeleDrive\\winfsp-staging\\stage-test-42.stage",
      size: 4096,
      updatedAt: 1_797_086_000_000,
      channelId: "-100123456",
    };
    let listCalls = 0;
    h.invoke.mockImplementation(async (command: string) => {
      if (command === "list_winfsp_pending_writes") {
        listCalls += 1;
        return [stage];
      }
      return null;
    });

    const [first, second] = await Promise.all([
      recoverPendingWinFspWrites(),
      recoverPendingWinFspWrites(),
    ]);

    expect(first).toBe(1);
    expect(second).toBe(1);
    expect(listCalls).toBe(1);
    expect(useFileStore.getState().uploadQueue).toHaveLength(1);
    expect(useFileStore.getState().uploadQueue[0]).toMatchObject({
      id: "winfsp-stage-test-42",
      name: "index.ts",
      folderPath: "/Projects/TRACEVEIL-X/src",
      status: "pending",
      priority: "foreground",
      winfspStageId: "stage-test-42",
      telegramChannelId: "-100123456",
    });
  });

  it("preserves unbound and other-account T: stages instead of uploading them to the active channel", async () => {
    const active = {
      stageId: "stage-active",
      relativePath: "Projects/TRACEVEIL-X/active.txt",
      localPath: "C:\\TeleDrive\\winfsp-staging\\stage-active.stage",
      size: 10,
      channelId: "-100123456",
    };
    const otherAccount = {
      ...active,
      stageId: "stage-other",
      relativePath: "Projects/MULTIVERSE/private.txt",
      channelId: "-100999999",
    };
    const legacyUnbound = {
      ...active,
      stageId: "stage-legacy",
      relativePath: "Projects/OMNIMESH/legacy.txt",
      channelId: undefined,
    };
    h.invoke.mockImplementation(async (command: string) => {
      if (command === "list_winfsp_pending_writes") {
        return [active, otherAccount, legacyUnbound];
      }
      return null;
    });

    const recovered = await recoverPendingWinFspWrites();

    expect(recovered).toBe(1);
    expect(useFileStore.getState().uploadQueue).toHaveLength(1);
    expect(useFileStore.getState().uploadQueue[0]).toMatchObject({
      id: "winfsp-stage-active",
      telegramChannelId: "-100123456",
    });
    expect(useFileStore.getState().uploadQueue.some((item) => item.id === "winfsp-stage-other")).toBe(false);
    expect(useFileStore.getState().uploadQueue.some((item) => item.id === "winfsp-stage-legacy")).toBe(false);
  });

  it("reconciles a durable staged rename before requeueing the T: upload", async () => {
    const stage = {
      stageId: "stage-rename-42",
      relativePath: "Projects/TRACEVEIL-X/new-name.ts",
      remotePath: "Projects/TRACEVEIL-X/old-name.ts",
      renameReplaceIfExists: true,
      readyForUpload: true,
      localPath: "C:\\TeleDrive\\winfsp-staging\\stage-rename-42.stage",
      size: 2048,
      updatedAt: 1_797_086_000_000,
      channelId: "-100123456",
    };
    const reconcile = vi.fn(async () => undefined);
    const unregister = registerWinFspStageRenameReconciler(reconcile);
    const calls: Array<{ command: string; args?: Record<string, unknown> }> = [];
    h.invoke.mockImplementation(async (command: string, args?: Record<string, unknown>) => {
      calls.push({ command, args });
      if (command === "list_winfsp_pending_writes") return [stage];
      return null;
    });

    try {
      const recovered = await recoverPendingWinFspWrites();

      expect(recovered).toBe(1);
      expect(reconcile).toHaveBeenCalledWith(stage);
      const completeIndex = calls.findIndex((call) => call.command === "complete_winfsp_staged_rename");
      expect(completeIndex).toBeGreaterThanOrEqual(0);
      expect(calls[completeIndex].args).toEqual({
        stageId: "stage-rename-42",
        expectedRemotePath: "Projects/TRACEVEIL-X/old-name.ts",
      });
      expect(useFileStore.getState().uploadQueue).toHaveLength(1);
      expect(useFileStore.getState().uploadQueue[0]).toMatchObject({
        id: "winfsp-stage-rename-42",
        name: "new-name.ts",
        folderPath: "/Projects/TRACEVEIL-X",
        telegramChannelId: "-100123456",
        status: "pending",
      });
    } finally {
      unregister();
    }
  });

  it("keeps a staged rename on disk and out of the queue when catalog reconciliation fails", async () => {
    const stage = {
      stageId: "stage-rename-fail",
      relativePath: "Projects/MULTIVERSE/new.txt",
      remotePath: "Projects/MULTIVERSE/old.txt",
      renameReplaceIfExists: false,
      readyForUpload: true,
      localPath: "C:\\TeleDrive\\winfsp-staging\\stage-rename-fail.stage",
      size: 512,
      channelId: "-100123456",
    };
    const reconcile = vi.fn(async () => {
      throw new Error("Telegram catalog is temporarily unavailable");
    });
    const unregister = registerWinFspStageRenameReconciler(reconcile);
    h.invoke.mockImplementation(async (command: string) => {
      if (command === "list_winfsp_pending_writes") return [stage];
      return null;
    });

    try {
      const recovered = await recoverPendingWinFspWrites();
      expect(recovered).toBe(0);
      expect(reconcile).toHaveBeenCalledTimes(1);
      expect(useFileStore.getState().uploadQueue).toHaveLength(0);
    } finally {
      unregister();
    }
  });

  it("reconciles a durable staged rename before requeueing the T: upload", async () => {
    const stage = {
      stageId: "stage-rename-42",
      relativePath: "Projects/TRACEVEIL-X/new-name.ts",
      remotePath: "Projects/TRACEVEIL-X/old-name.ts",
      renameReplaceIfExists: true,
      readyForUpload: true,
      localPath: "C:\\TeleDrive\\winfsp-staging\\stage-rename-42.stage",
      size: 2048,
      updatedAt: 1_797_086_000_000,
      channelId: "-100123456",
    };
    const reconcile = vi.fn(async () => undefined);
    const unregister = registerWinFspStageRenameReconciler(reconcile);
    const calls: Array<{ command: string; args?: Record<string, unknown> }> = [];
    h.invoke.mockImplementation(async (command: string, args?: Record<string, unknown>) => {
      calls.push({ command, args });
      if (command === "list_winfsp_pending_writes") return [stage];
      return null;
    });

    try {
      const recovered = await recoverPendingWinFspWrites();
      expect(recovered).toBe(1);
      expect(reconcile).toHaveBeenCalledWith(stage);
      const completeIndex = calls.findIndex((call) => call.command === "complete_winfsp_staged_rename");
      expect(completeIndex).toBeGreaterThanOrEqual(0);
      expect(calls[completeIndex].args).toEqual({
        stageId: "stage-rename-42",
        expectedRemotePath: "Projects/TRACEVEIL-X/old-name.ts",
      });
      expect(useFileStore.getState().uploadQueue).toHaveLength(1);
      expect(useFileStore.getState().uploadQueue[0]).toMatchObject({
        id: "winfsp-stage-rename-42",
        name: "new-name.ts",
        folderPath: "/Projects/TRACEVEIL-X",
        telegramChannelId: "-100123456",
        status: "pending",
      });
    } finally {
      unregister();
    }
  });

  it("preserves a staged rename when catalog reconciliation fails", async () => {
    const stage = {
      stageId: "stage-rename-fail",
      relativePath: "Projects/MULTIVERSE/new.txt",
      remotePath: "Projects/MULTIVERSE/old.txt",
      renameReplaceIfExists: false,
      readyForUpload: true,
      localPath: "C:\\TeleDrive\\winfsp-staging\\stage-rename-fail.stage",
      size: 512,
      channelId: "-100123456",
    };
    const reconcile = vi.fn(async () => {
      throw new Error("Telegram catalog is temporarily unavailable");
    });
    const unregister = registerWinFspStageRenameReconciler(reconcile);
    h.invoke.mockImplementation(async (command: string) => {
      if (command === "list_winfsp_pending_writes") return [stage];
      return null;
    });

    try {
      const recovered = await recoverPendingWinFspWrites();
      expect(recovered).toBe(0);
      expect(reconcile).toHaveBeenCalledTimes(1);
      expect(useFileStore.getState().uploadQueue).toHaveLength(0);
    } finally {
      unregister();
    }
  });

  it("does not enqueue a staged file whose initial remote materialization is incomplete", async () => {
    const stage = {
      stageId: "stage-incomplete-1",
      relativePath: "Projects/OMNIMESH/source.bin",
      localPath: "C:\\TeleDrive\\winfsp-staging\\stage-incomplete-1.stage",
      size: 1024,
      channelId: "-100123456",
      readyForUpload: false,
    };
    h.invoke.mockImplementation(async (command: string) => {
      if (command === "list_winfsp_pending_writes") return [stage];
      return null;
    });

    const recovered = await recoverPendingWinFspWrites();

    expect(recovered).toBe(0);
    expect(useFileStore.getState().uploadQueue).toHaveLength(0);
  });

  it("withdraws a pending T: upload while Explorer edits, then requeues on close", () => {
    const stage = {
      stageId: "stage-edit-lock",
      relativePath: "Projects/TRACEVEIL-X/active.ts",
      localPath: "C:\\TeleDrive\\winfsp-staging\\stage-edit-lock.stage",
      size: 1024,
      channelId: "-100123456",
      readyForUpload: true,
    };

    enqueueWinFspStagedWrite(stage);
    expect(useFileStore.getState().uploadQueue).toHaveLength(1);

    beginWinFspStageEdit(stage.stageId);
    expect(useFileStore.getState().uploadQueue).toHaveLength(0);

    // WinFsp cleanup publishes the final, closed-file version.
    enqueueWinFspStagedWrite({ ...stage, size: 2048 });
    expect(useFileStore.getState().uploadQueue).toHaveLength(1);
    expect(useFileStore.getState().uploadQueue[0]).toMatchObject({
      id: "winfsp-stage-edit-lock",
      size: 2048,
      status: "pending",
      telegramChannelId: "-100123456",
    });
    endWinFspStageEdit(stage.stageId);
  });

  it("refuses to open a T: stage whose upload has already started", () => {
    const stage = {
      stageId: "stage-uploading-lock",
      relativePath: "Projects/MULTIVERSE/active.json",
      localPath: "C:\\TeleDrive\\winfsp-staging\\stage-uploading-lock.stage",
      size: 1024,
      channelId: "-100123456",
      readyForUpload: true,
    };

    enqueueWinFspStagedWrite(stage);
    useFileStore.getState().updateQueueItem("winfsp-stage-uploading-lock", {
      status: "uploading",
    });

    expect(() => beginWinFspStageEdit(stage.stageId)).toThrow(/already uploading/i);
    expect(useFileStore.getState().uploadQueue[0].status).toBe("uploading");
  });

  it("summarizes multiple 0-byte skipped files into a single toast and retries failed batch items", () => {
    const emptyA = new File([], "a.keep");
    const emptyB = new File([], "b.keep");
    const valid = new File(["ok"], "ok.txt");

    addFilesToUploadQueue([emptyA, emptyB, valid]);

    expect(h.toastError).toHaveBeenCalledTimes(1);
    const { uploadQueue } = useFileStore.getState();
    expect(uploadQueue).toHaveLength(1);

    useFileStore.setState({
      uploadQueue: [
        { id: "1", name: "one.bin", size: 100, progress: 40, status: "error", error: "network" },
        { id: "2", name: "two.bin", size: 200, progress: 100, status: "done" },
        { id: "3", name: "three.bin", size: 300, progress: 10, status: "error", error: "timeout" },
      ],
    });

    const retriedCount = retryAllFailedUploads();
    expect(retriedCount).toBe(2);

    const updated = useFileStore.getState().uploadQueue;
    expect(updated.find((i) => i.id === "1")?.status).toBe("pending");
    expect(updated.find((i) => i.id === "1")?.progress).toBe(0);
    expect(updated.find((i) => i.id === "2")?.status).toBe("done");
    expect(updated.find((i) => i.id === "3")?.status).toBe("pending");
  });
});
