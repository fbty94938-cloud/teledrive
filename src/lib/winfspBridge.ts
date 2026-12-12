import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import { logger } from "@/lib/logger";
import { toast } from "sonner";
import { useFileStore } from "@/stores/fileStore";
import type { TeleFile } from "@/lib/types";
import { normalizeFolderFullPath, normalizeFolderPath } from "@/lib/utils";
import { resolveDownloadSegments } from "@/lib/telegram/downloader";
import { getClient } from "@/lib/telegram/client";
import { iteratePipelinedDownloadParts } from "@/lib/telegram/pipelinedDownload";
import {
  computeE2eeSeekPlan,
  E2EE_HEADER_BYTES,
  requireEncryptionKey,
  StreamDecryptor,
} from "@/lib/secure/e2ee";
import { isWebRuntime } from "@/lib/runtime/bridge";
import {
  enqueueWinFspStagedWrite,
  createWinFspDirectory,
  registerWinFspStageRenameReconciler,
  type WinFspStagedWriteInput,
} from "@/lib/upload/uploadManager";
import { enqueueSave } from "@/lib/storage/indexQueue";
import { useAuthStore } from "@/stores/authStore";
import { getStorageChannelId } from "@/lib/telegram/channelManager";

interface WinFspRequest {
  requestId: number;
  operation: "stat" | "list" | "read" | "bind_stage" | "stage" | "mkdir" | "rename" | "delete";
  path: string;
  offset?: number;
  length?: number;
  stageId?: string;
  localPath?: string;
  size?: number;
  newPath?: string;
  replaceIfExists?: boolean;
  remotePath?: string;
  renameReplaceIfExists?: boolean;
  readyForUpload?: boolean;
}

interface WinFspEntry {
  name: string;
  isDirectory: boolean;
  size: number;
}

const READ_CHUNK_BYTES = 512 * 1024;

function catalogPath(relativePath: string): string {
  if (!relativePath || relativePath === ".") return "/";
  return normalizeFolderPath(`/${relativePath.replace(/^\/+/, "")}`);
}

function isFolder(file: TeleFile): boolean {
  return file.mime === "inode/directory" || file.mime === "application/x-directory";
}

function pathKey(path: string): string {
  return normalizeFolderPath(path).normalize("NFC").toLocaleLowerCase("en-US");
}

interface CatalogIndex {
  byPath: Map<string, TeleFile>;
  children: Map<string, WinFspEntry[]>;
}

let indexedFiles: TeleFile[] | null = null;
let catalogIndex: CatalogIndex | null = null;
const pendingStagesByPath = new Map<string, WinFspStagedWriteInput>();

function stagedPathEntry(relativePath: string): WinFspStagedWriteInput | undefined {
  return pendingStagesByPath.get(pathKey(catalogPath(relativePath)));
}

async function activeStorageChannelId(): Promise<string> {
  // Resolve the channel from the authenticated account first. A cached file
  // array may briefly belong to the previous account during account switching.
  const phoneNumber = useAuthStore.getState().phoneNumber;
  if (phoneNumber) {
    const activeChannelId = await getStorageChannelId(phoneNumber);
    if (!activeChannelId) {
      throw new Error("The active account has no configured Telegram storage channel.");
    }
    return activeChannelId;
  }

  // Only use catalog metadata as a fallback when no authenticated phone exists.
  const existing = useFileStore.getState().files.find((file) => file.channelId)?.channelId;
  if (existing) return existing;
  throw new Error("Telegram storage channel is not configured.");
}

function splitVirtualPath(fullPath: string): { name: string; folderPath: string } {
  const parts = fullPath.replace(/^\/+/, "").split("/").filter(Boolean);
  const name = parts.pop();
  if (!name) throw new Error("The destination path must name a file or folder.");
  return {
    name,
    folderPath: normalizeFolderPath(parts.length ? `/${parts.join("/")}` : "/"),
  };
}

async function scheduleCatalogSnapshot(files: TeleFile[], channelId: string): Promise<void> {
  useFileStore.getState().setFiles(files);
  // A filesystem rename/delete is acknowledged only after the shared durable
  // IndexQueue has committed the new snapshot. The store remains optimistic
  // while the request is pending, but WinFsp receives an error if commit fails.
  await enqueueSave(channelId, files);
}

async function renameCatalogPath(
  oldRelativePath: string,
  newRelativePath: string,
  replaceIfExists: boolean,
): Promise<void> {
  const state = useFileStore.getState();
  if (state.indexLoadState !== "ready" || !state.bootstrapComplete) {
    throw new Error("TeleDrive index is not ready for rename.");
  }
  const oldPath = catalogPath(oldRelativePath);
  const newPath = catalogPath(newRelativePath);
  if (oldPath === "/" || newPath === "/") throw new Error("Renaming the drive root is not allowed.");
  const oldKey = pathKey(oldPath);
  const newKey = pathKey(newPath);
  if (oldKey === newKey) return;
  const source = state.files.find((file) =>
    pathKey(normalizeFolderFullPath(file.folderPath, file.name)) === oldKey && !file.trashed
  );
  // Startup reconciliation is idempotent: if the old path is already gone
  // and the new path exists, the remote rename committed before the previous
  // process stopped, so do not attempt to rename it a second time.
  if (!source) {
    const destination = state.files.find((file) =>
      pathKey(normalizeFolderFullPath(file.folderPath, file.name)) === newKey && !file.trashed
    );
    if (destination) return;
    throw new Error("source not found");
  }
  const isDirectory = isFolder(source);
  const sourcePrefix = oldKey + "/";
  const destinationExists = state.files.some((file) => {
    const key = pathKey(normalizeFolderFullPath(file.folderPath, file.name));
    return !file.trashed && (key === newKey || (isDirectory && key.startsWith(newKey + "/")));
  });
  const oldPathFiles = state.files.filter((file) => {
    const key = pathKey(normalizeFolderFullPath(file.folderPath, file.name));
    return key === oldKey || (isDirectory && key.startsWith(sourcePrefix));
  });
  if (destinationExists && !replaceIfExists) {
    throw new Error("destination already exists");
  }
  const movingIds = new Set(oldPathFiles.map((file) => file.id));
  const channelId = await activeStorageChannelId();
  const { name: destinationName, folderPath: destinationParent } = splitVirtualPath(newPath);
  const next = state.files
    .filter((file) => {
      if (movingIds.has(file.id)) return true;
      const key = pathKey(normalizeFolderFullPath(file.folderPath, file.name));
      return !(key === newKey || (isDirectory && key.startsWith(newKey + "/")));
    })
    .map((file) => {
      if (!movingIds.has(file.id)) return file;
      const currentPath = normalizeFolderFullPath(file.folderPath, file.name);
      const suffix = currentPath.slice(oldPath.length);
      const target = normalizeFolderPath(newPath + suffix);
      const parts = target.replace(/^\/+/, "").split("/").filter(Boolean);
      const name = parts.pop()!;
      return {
        ...file,
        name: currentPath === oldPath ? destinationName : name,
        folderPath: currentPath === oldPath
          ? destinationParent
          : normalizeFolderPath(parts.length ? `/${parts.join("/")}` : "/"),
      };
    });
  await scheduleCatalogSnapshot(next, channelId);
}

// Reconcile a rename journal left between durable local path update and
// Telegram catalog commit. If the old path is already gone, renameCatalogPath
// recognizes the committed destination and returns successfully.
registerWinFspStageRenameReconciler(async (write) => {
  if (!write.remotePath || write.remotePath === write.relativePath) return;
  await renameCatalogPath(
    write.remotePath,
    write.relativePath,
    write.renameReplaceIfExists === true,
  );
});

// Startup recovery uses the same catalog mutation path as live Explorer
// renames. The upload manager invokes this before requeueing a journaled stage.
registerWinFspStageRenameReconciler(async (write) => {
  if (!write.remotePath || write.remotePath === write.relativePath) return;
  await renameCatalogPath(
    write.remotePath,
    write.relativePath,
    write.renameReplaceIfExists === true,
  );
});

async function trashCatalogPath(relativePath: string): Promise<void> {
  const state = useFileStore.getState();
  if (state.indexLoadState !== "ready" || !state.bootstrapComplete) {
    throw new Error("TeleDrive index is not ready for deletion.");
  }
  const target = catalogPath(relativePath);
  if (target === "/") throw new Error("Deleting the T: root is not allowed.");
  const targetKey = pathKey(target);
  const source = state.files.find((file) =>
    pathKey(normalizeFolderFullPath(file.folderPath, file.name)) === targetKey && !file.trashed
  );
  if (!source) throw new Error("file not found");
  const recursive = isFolder(source);
  const next = state.files.map((file) => {
    const key = pathKey(normalizeFolderFullPath(file.folderPath, file.name));
    return key === targetKey || (recursive && key.startsWith(targetKey + "/"))
      ? { ...file, trashed: true }
      : file;
  });
  const channelId = await activeStorageChannelId();
  await scheduleCatalogSnapshot(next, channelId);
}

function getCatalogIndex(): CatalogIndex {
  const state = useFileStore.getState();
  if (state.indexLoadState !== "ready" || !state.bootstrapComplete) {
    throw new Error("TeleDrive catalog is not ready yet. Wait for the initial Telegram index sync.");
  }

  if (indexedFiles !== state.files || !catalogIndex) {
    const byPath = new Map<string, TeleFile>();
    const childrenByParent = new Map<string, Map<string, { entry: WinFspEntry; uploadedAt: number }>>();

    for (const file of state.files) {
      if (file.trashed || file.archived) continue;

      const fullPathKey = pathKey(normalizeFolderFullPath(file.folderPath, file.name));
      const previous = byPath.get(fullPathKey);
      if (!previous || (file.uploadedAt ?? 0) >= (previous.uploadedAt ?? 0)) {
        byPath.set(fullPathKey, file);
      }

      const parentKey = pathKey(file.folderPath);
      let childMap = childrenByParent.get(parentKey);
      if (!childMap) {
        childMap = new Map();
        childrenByParent.set(parentKey, childMap);
      }
      const nameKey = file.name.normalize("NFC").toLocaleLowerCase("en-US");
      const previousChild = childMap.get(nameKey);
      if (!previousChild || (file.uploadedAt ?? 0) >= previousChild.uploadedAt) {
        childMap.set(nameKey, {
          entry: {
            name: file.name,
            isDirectory: isFolder(file),
            size: isFolder(file) ? 0 : Math.max(0, Number(file.size) || 0),
          },
          uploadedAt: file.uploadedAt ?? 0,
        });
      }
    }

    const children = new Map<string, WinFspEntry[]>();
    for (const [parentKey, items] of childrenByParent) {
      children.set(
        parentKey,
        Array.from(items.values())
          .map((item) => item.entry)
          .sort((a, b) => a.name.localeCompare(b.name, "en", { sensitivity: "base" })),
      );
    }

    indexedFiles = state.files;
    catalogIndex = { byPath, children };
  }

  return catalogIndex;
}

function findEntry(relativePath: string): TeleFile | undefined {
  const fullPath = catalogPath(relativePath);
  if (fullPath === "/") return undefined;
  return getCatalogIndex().byPath.get(pathKey(fullPath));
}

function statEntry(relativePath: string) {
  const fullPath = catalogPath(relativePath);
  if (fullPath === "/") {
    return { exists: true, isDirectory: true, size: 0, indexNumber: 1 };
  }
  const staged = stagedPathEntry(relativePath);
  if (staged) {
    return { exists: true, isDirectory: false, size: staged.size, indexNumber: 0, staged: true };
  }
  const file = findEntry(relativePath);
  if (!file) return { exists: false, isDirectory: false, size: 0 };
  return {
    exists: true,
    isDirectory: isFolder(file),
    size: isFolder(file) ? 0 : Math.max(0, Number(file.size) || 0),
    indexNumber: Math.max(0, Number(file.messageId) || 0),
  };
}

function listDirectory(relativePath: string): { entries: WinFspEntry[] } {
  const parent = catalogPath(relativePath);
  if (parent !== "/" && !statEntry(relativePath).isDirectory) {
    throw new Error("not a directory");
  }
  const merged = new Map<string, WinFspEntry>();
  for (const entry of getCatalogIndex().children.get(pathKey(parent)) ?? []) {
    merged.set(entry.name.normalize("NFC").toLocaleLowerCase("en-US"), entry);
  }
  for (const staged of pendingStagesByPath.values()) {
    const stagedFullPath = catalogPath(staged.relativePath);
    const parts = stagedFullPath.replace(/^\/+/, "").split("/").filter(Boolean);
    const name = parts.pop();
    if (!name) continue;
    const stagedParent = normalizeFolderPath(parts.length ? `/${parts.join("/")}` : "/");
    if (pathKey(stagedParent) === pathKey(parent)) {
      merged.set(name.normalize("NFC").toLocaleLowerCase("en-US"), {
        name,
        isDirectory: false,
        size: staged.size,
      });
    }
  }
  const entries = Array.from(merged.values()).sort((a, b) =>
    a.name.localeCompare(b.name, "en", { sensitivity: "base" })
  );
  return { entries };
}

function concatBytes(chunks: Uint8Array[], expectedLength: number): Uint8Array {
  const total = chunks.reduce((sum, chunk) => sum + chunk.length, 0);
  const output = new Uint8Array(Math.min(total, expectedLength));
  let cursor = 0;
  for (const chunk of chunks) {
    const count = Math.min(chunk.length, output.length - cursor);
    if (count <= 0) break;
    output.set(chunk.subarray(0, count), cursor);
    cursor += count;
  }
  return cursor === output.length ? output : output.subarray(0, cursor);
}

function bytesToBase64(bytes: Uint8Array): string {
  let binary = "";
  const step = 0x8000;
  for (let offset = 0; offset < bytes.length; offset += step) {
    const part = bytes.subarray(offset, Math.min(offset + step, bytes.length));
    binary += String.fromCharCode(...part);
  }
  return btoa(binary);
}

async function readWireRange(
  peer: unknown,
  segments: Array<{ messageId: number; media: unknown; size: number }>,
  rangeStart: number,
  rangeEnd: number,
): Promise<Uint8Array> {
  if (rangeEnd < rangeStart) return new Uint8Array(0);
  const client = getClient();
  const chunks: Uint8Array[] = [];
  const expectedLength = rangeEnd - rangeStart + 1;
  let segmentBase = 0;

  for (const segment of segments) {
    const segmentEnd = segmentBase + Math.max(0, segment.size) - 1;
    const overlapStart = Math.max(rangeStart, segmentBase);
    const overlapEnd = Math.min(rangeEnd, segmentEnd);

    if (overlapStart <= overlapEnd) {
      const iterator = iteratePipelinedDownloadParts({
        client,
        media: segment.media,
        peer,
        messageId: segment.messageId,
        fileSize: segment.size,
        startOffset: overlapStart - segmentBase,
        endOffset: overlapEnd - segmentBase,
        requestSize: READ_CHUNK_BYTES,
        concurrency: 3,
      });
      for await (const chunk of iterator) chunks.push(chunk);
    }

    segmentBase += Math.max(0, segment.size);
    if (segmentBase > rangeEnd) break;
  }

  const result = concatBytes(chunks, expectedLength);
  if (result.length !== expectedLength) {
    throw new Error(`Incomplete Telegram range read: expected ${expectedLength} bytes, received ${result.length}.`);
  }
  return result;
}

async function readFileRange(file: TeleFile, offset: number, requestedLength: number): Promise<Uint8Array> {
  const plainSize = Math.max(0, Number(file.size) || 0);
  if (plainSize === 0 || offset >= plainSize || requestedLength <= 0) return new Uint8Array(0);
  if (file.messageId <= 0) throw new Error("This catalog entry has no Telegram file message.");
  const length = Math.min(requestedLength, READ_CHUNK_BYTES, plainSize - offset);
  const { peer, segments } = await resolveDownloadSegments(file.channelId, file.messageId, {
    segments: file.segments,
    enc: file.enc,
    plainSize,
  });

  if (!file.enc) {
    return readWireRange(peer, segments, offset, offset + length - 1);
  }

  // TDE1 uses independently authenticated 512 KiB plaintext blocks. Fetch the
  // small stream header, calculate the exact encrypted byte range, then decrypt
  // only the blocks that overlap the requested Windows read.
  const header = await readWireRange(peer, segments, 0, E2EE_HEADER_BYTES - 1);
  const seek = computeE2eeSeekPlan(header, plainSize, offset, offset + length - 1);
  const encryptionKey = await requireEncryptionKey(file.enc.s);
  const encryptedRange = await readWireRange(
    peer,
    segments,
    seek.wireStartOffset,
    seek.wireEndOffset,
  );
  const decryptor = new StreamDecryptor(encryptionKey);
  decryptor.initSeekState(seek.fileSalt, seek.blockSize, seek.startBlock);
  const decrypted = await decryptor.pushChunk(encryptedRange);
  const start = seek.firstBlockSkipBytes;
  const end = start + seek.plainLengthNeeded;
  if (decrypted.length < end) {
    throw new Error("TDE1 random-access read returned an incomplete plaintext range.");
  }
  return decrypted.subarray(start, end);
}

async function handleRequest(request: WinFspRequest): Promise<unknown> {
  switch (request.operation) {
    case "stat":
      return statEntry(request.path);
    case "list":
      return listDirectory(request.path);
    case "read": {
      const entry = findEntry(request.path);
      if (!entry) throw new Error("file not found");
      if (isFolder(entry)) throw new Error("not a file");
      const offset = Math.max(0, Number(request.offset) || 0);
      const length = Math.max(0, Math.min(READ_CHUNK_BYTES, Number(request.length) || READ_CHUNK_BYTES));
      const bytes = await readFileRange(entry, offset, length);
      return { dataBase64: bytesToBase64(bytes), bytesRead: bytes.length };
    }
    case "bind_stage": {
      if (!request.stageId) throw new Error("T: write-back stage identifier is missing.");
      const queueId = `winfsp-${request.stageId}`;
      const queued = useFileStore.getState().uploadQueue.find((item) => item.id === queueId);
      if (queued?.status === "uploading") {
        throw new Error("This T: file is already uploading. Wait for write-back to finish before editing it.");
      }
      if (queued && queued.status !== "done") {
        // Withdraw a merely pending retry while Explorer has the file open.
        // cleanup() will enqueue the final, closed-file contents again.
        useFileStore.getState().removeFromQueue(queueId);
      }
      const channelId = await activeStorageChannelId();
      await invoke("bind_winfsp_staged_write_channel", {
        stageId: request.stageId,
        channelId,
      });
      return { bound: true, channelId };
    }
    case "stage": {
      if (!request.stageId || !request.localPath || !Number.isFinite(request.size)) {
        throw new Error("T: write-back stage metadata is incomplete.");
      }
      const channelId = await activeStorageChannelId();
      // Persist the account/channel association before the stage can enter the
      // retry queue. Startup recovery will only replay it into this channel.
      await invoke("bind_winfsp_staged_write_channel", {
        stageId: request.stageId,
        channelId,
      });
      const stage: WinFspStagedWriteInput = {
        stageId: request.stageId,
        relativePath: request.path,
        localPath: request.localPath,
        size: Math.max(0, Number(request.size)),
        channelId,
        remotePath: request.remotePath,
        renameReplaceIfExists: request.renameReplaceIfExists === true,
        readyForUpload: request.readyForUpload !== false,
      };
      // A stage can be renamed while its Windows handle is open. Remove any
      // previous in-memory key for this stable stage ID before installing its
      // latest path, then queue only the newest closed-stage snapshot.
      for (const [key, existing] of pendingStagesByPath) {
        if (existing.stageId === stage.stageId) pendingStagesByPath.delete(key);
      }
      pendingStagesByPath.set(pathKey(catalogPath(stage.relativePath)), stage);
      enqueueWinFspStagedWrite(stage);
      return { queued: true, stageId: stage.stageId };
    }
    case "mkdir":
      await createWinFspDirectory(request.path);
      return { created: true };
    case "rename":
      if (!request.newPath) throw new Error("T: rename destination is missing.");
      if (request.stageId) {
        const channelId = await activeStorageChannelId();
        // Bind the durable stage before the remote rename is committed. If the
        // process exits after the catalog change, startup recovery can safely
        // finish the local journal in this same account.
        await invoke("bind_winfsp_staged_write_channel", {
          stageId: request.stageId,
          channelId,
        });
      }
      await renameCatalogPath(request.path, request.newPath, request.replaceIfExists === true);
      return { renamed: true };
    case "delete": {
      if (request.stageId) {
        const stageQueueId = `winfsp-${request.stageId}`;
        const queueItem = useFileStore.getState().uploadQueue.find((item) => item.id === stageQueueId);
        if (queueItem?.status === "uploading") {
          throw new Error("This T: file is currently uploading. Wait for write-back to finish before deleting it.");
        }
        if (queueItem && queueItem.status !== "done") {
          useFileStore.getState().removeFromQueue(stageQueueId);
        }

        // A newly-created staged file has no remote catalog row yet. An edit
        // of an existing file does, and must commit its tombstone before the
        // local stage is removed.
        if (findEntry(request.path)) {
          await trashCatalogPath(request.path);
        }

        for (const [key, stage] of pendingStagesByPath) {
          if (stage.stageId === request.stageId) pendingStagesByPath.delete(key);
        }
        await invoke("complete_winfsp_staged_write", { stageId: request.stageId });
        return { deleted: true, staged: true };
      }

      await trashCatalogPath(request.path);
      return { deleted: true };
    }
    default:
      throw new Error(`Unsupported WinFsp operation: ${request.operation}`);
  }
}

let requestListenerPromise: Promise<() => void> | null = null;

export function listenForWinFspRequests(): Promise<() => void> {
  if (isWebRuntime()) return Promise.resolve(() => undefined);
  if (requestListenerPromise) return requestListenerPromise;

  requestListenerPromise = Promise.all([
    listen<WinFspRequest>("winfsp-request", (event) => {
      const request = event.payload;
      void (async () => {
        try {
          const result = await handleRequest(request);
          // requestId 0 is a best-effort notification (currently WinFsp cleanup
          // after delete); the filesystem callback must never wait for it.
          if (request.requestId !== 0) {
            await invoke("respond_winfsp_request", {
              requestId: request.requestId,
              result,
              error: null,
            });
          }
        } catch (error) {
          const message = error instanceof Error ? error.message : String(error);
          logger.warn("[WinFsp] Remote request failed:", request.operation, request.path, message);
          if (request.requestId !== 0) {
            await invoke("respond_winfsp_request", {
              requestId: request.requestId,
              result: null,
              error: message,
            }).catch((respondError) => {
              logger.warn("[WinFsp] Could not return request error:", respondError);
            });
          }
        }
      })();
    }),
    listen<string>("winfsp-writeback-complete", (event) => {
      for (const [key, stage] of pendingStagesByPath) {
        if (stage.stageId === event.payload) pendingStagesByPath.delete(key);
      }
    }),
    listen<{ stageId: string; path: string; error: string }>("winfsp-writeback-error", (event) => {
      logger.error(
        "[WinFsp] Durable write-back retained for retry:",
        event.payload.path,
        event.payload.error,
      );
      toast.error(
        `T: kept ${event.payload.path} locally; write-back will retry. ${event.payload.error}`,
      );
      void invoke("log_vault_state", {
        state: `WINFSP_WRITEBACK_RETAINED stage=${event.payload.stageId} path=${event.payload.path} error=${event.payload.error}`,
      }).catch(() => {});
    }),
  ]).then(([requestUnlisten, completeUnlisten, errorUnlisten]) => () => {
    requestUnlisten();
    completeUnlisten();
    errorUnlisten();
    requestListenerPromise = null;
  }).catch((error) => {
    requestListenerPromise = null;
    throw error;
  });
  return requestListenerPromise;
}
