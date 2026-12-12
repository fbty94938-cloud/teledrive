import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import { logger } from "@/lib/logger";
import { useFileStore } from "@/stores/fileStore";
import type { TeleFile } from "@/lib/types";
import { normalizeFolderFullPath, normalizeFolderPath } from "@/lib/utils";
import { resolveDownloadSegments } from "@/lib/telegram/downloader";
import { getReadyTelegramClient } from "@/lib/telegram/readyClient";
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
  prepareWinFspStagedDelete,
  type WinFspStagedWriteInput,
} from "@/lib/upload/uploadManager";
import { enqueueSave } from "@/lib/storage/indexQueue";
import { useAuthStore } from "@/stores/authStore";
import { getStorageChannelId } from "@/lib/telegram/channelManager";

interface WinFspRequest {
  requestId: number;
  operation: "stat" | "list" | "read" | "stage" | "mkdir" | "rename" | "delete";
  path: string;
  offset?: number;
  length?: number;
  stageId?: string;
  operationId?: string;
  localPath?: string;
  size?: number;
  updatedAt?: number;
  wasRemote?: boolean;
  readyToUpload?: boolean;
  newPath?: string;
  replaceIfExists?: boolean;
}

interface WinFspPendingOperation {
  operationId: string;
  operation: "mkdir" | "rename" | "delete";
  relativePath: string;
  newPath?: string;
  replaceIfExists: boolean;
  stageId?: string;
  stageWasRemote: boolean;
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
const pendingDeletePaths = new Set<string>();
const pendingDirectoriesByPath = new Map<string, string>();
const pendingRenamesBySource = new Map<string, { oldPath: string; newPath: string }>();
let pendingOperationRetryTimer: ReturnType<typeof setTimeout> | null = null;
let pendingOperationRetryDelayMs = 2_000;

function schedulePendingOperationRetry(): void {
  if (pendingOperationRetryTimer || isWebRuntime()) return;
  const delay = pendingOperationRetryDelayMs;
  pendingOperationRetryDelayMs = Math.min(120_000, Math.ceil(pendingOperationRetryDelayMs * 1.8));
  pendingOperationRetryTimer = setTimeout(() => {
    pendingOperationRetryTimer = null;
    void recoverPendingWinFspOperations();
  }, delay);
}

function clearPendingOperationRetry(): void {
  if (pendingOperationRetryTimer) clearTimeout(pendingOperationRetryTimer);
  pendingOperationRetryTimer = null;
  pendingOperationRetryDelayMs = 2_000;
}

function isPendingDeletedPath(fullPathKey: string): boolean {
  for (const deletedPath of pendingDeletePaths) {
    if (fullPathKey === deletedPath || fullPathKey.startsWith(deletedPath + "/")) return true;
  }
  return false;
}

function stagedPathEntry(relativePath: string): WinFspStagedWriteInput | undefined {
  return pendingStagesByPath.get(pathKey(catalogPath(relativePath)));
}

async function activeStorageChannelId(): Promise<string> {
  const existing = useFileStore.getState().files.find((file) => file.channelId)?.channelId;
  if (existing) return existing;
  const phoneNumber = useAuthStore.getState().phoneNumber;
  const channelId = await getStorageChannelId(phoneNumber);
  if (!channelId) throw new Error("Telegram storage channel is not configured.");
  return channelId;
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
  const previous = useFileStore.getState().files;
  useFileStore.getState().setFiles(files);
  try {
    // enqueueSave resolves only after the index transaction is durably committed.
    // The native operation journal remains on disk until this promise succeeds.
    await enqueueSave(channelId, files);
  } catch (error) {
    useFileStore.getState().setFiles(previous);
    indexedFiles = null;
    catalogIndex = null;
    throw error;
  }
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
  if (!source) {
    // A previous attempt may have committed the rename and lost its response
    // before the local operation journal was cleared. Treat that state as
    // success so recovery is idempotent.
    const alreadyMoved = state.files.some((file) =>
      pathKey(normalizeFolderFullPath(file.folderPath, file.name)) === newKey && !file.trashed
    );
    if (alreadyMoved) return;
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
  const overwrittenIds = new Set(state.files.filter((file) => {
    if (movingIds.has(file.id) || file.trashed) return false;
    const key = pathKey(normalizeFolderFullPath(file.folderPath, file.name));
    return key === newKey || (isDirectory && key.startsWith(newKey + "/"));
  }).map((file) => file.id));
  const channelId = await activeStorageChannelId();
  const { name: destinationName, folderPath: destinationParent } = splitVirtualPath(newPath);
  const next = state.files.map((file) => {
    if (overwrittenIds.has(file.id)) return { ...file, trashed: true };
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
  if (!source) {
    // A retry after a successful Trash commit must be a no-op, not a permanent
    // "file not found" that leaves the durable T: operation journal behind.
    const alreadyTrashed = state.files.some((file) =>
      pathKey(normalizeFolderFullPath(file.folderPath, file.name)) === targetKey && file.trashed
    );
    if (alreadyTrashed) return;
    throw new Error("file not found");
  }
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
  // Keep the last complete in-memory snapshot browseable while a later remote
  // refresh is incomplete. Mutations remain gated on indexLoadState === ready.
  if (!state.files.length || !state.bootstrapComplete) {
    throw new Error("TeleDrive catalog has no usable cached snapshot yet.");
  }

  if (indexedFiles !== state.files || !catalogIndex) {
    const byPath = new Map<string, TeleFile>();
    const childrenByParent = new Map<string, Map<string, { entry: WinFspEntry; uploadedAt: number }>>();

    for (const file of state.files) {
      if (file.trashed || file.archived) continue;

      const sourcePath = normalizeFolderFullPath(file.folderPath, file.name);
      const sourcePathKey = pathKey(sourcePath);
      if (isPendingDeletedPath(sourcePathKey)) continue;

      // Project a journaled rename onto the cached catalog immediately. The
      // remote metadata transaction can retry in the background without making
      // Explorer show the old name or lose access to the file.
      let visiblePath = sourcePath;
      for (const [oldPathKey, rename] of pendingRenamesBySource) {
        if (sourcePathKey === oldPathKey) {
          visiblePath = rename.newPath;
          break;
        }
        if (sourcePathKey.startsWith(oldPathKey + "/")) {
          visiblePath = normalizeFolderPath(rename.newPath + sourcePath.slice(rename.oldPath.length));
          break;
        }
      }

      const visibleParts = visiblePath.replace(/^\/+/, "").split("/").filter(Boolean);
      const visibleName = visibleParts.pop();
      if (!visibleName) continue;
      const visibleParent = normalizeFolderPath(
        visibleParts.length ? `/${visibleParts.join("/")}` : "/",
      );
      const visibleFile = { ...file, name: visibleName, folderPath: visibleParent };
      const visiblePathKey = pathKey(visiblePath);
      const previous = byPath.get(visiblePathKey);
      if (!previous || (file.uploadedAt ?? 0) >= (previous.uploadedAt ?? 0)) {
        byPath.set(visiblePathKey, visibleFile);
      }

      const parentKey = pathKey(visibleParent);
      let childMap = childrenByParent.get(parentKey);
      if (!childMap) {
        childMap = new Map();
        childrenByParent.set(parentKey, childMap);
      }
      const nameKey = visibleName.normalize("NFC").toLocaleLowerCase("en-US");
      const previousChild = childMap.get(nameKey);
      if (!previousChild || (file.uploadedAt ?? 0) >= previousChild.uploadedAt) {
        childMap.set(nameKey, {
          entry: {
            name: visibleName,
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
  const pendingDirectory = pendingDirectoriesByPath.get(pathKey(fullPath));
  if (pendingDirectory) {
    return { exists: true, isDirectory: true, size: 0, indexNumber: 0, pending: true };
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
  for (const pendingDirectory of pendingDirectoriesByPath.values()) {
    const parts = pendingDirectory.replace(/^\/+/, "").split("/").filter(Boolean);
    const name = parts.pop();
    if (!name) continue;
    const directoryParent = normalizeFolderPath(parts.length ? `/${parts.join("/")}` : "/");
    if (pathKey(directoryParent) === pathKey(parent)) {
      merged.set(name.normalize("NFC").toLocaleLowerCase("en-US"), {
        name,
        isDirectory: true,
        size: 0,
      });
    }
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
  channelId: string,
  peer: unknown,
  segments: Array<{ messageId: number; media: unknown; size: number }>,
  rangeStart: number,
  rangeEnd: number,
): Promise<Uint8Array> {
  if (rangeEnd < rangeStart) return new Uint8Array(0);
  const client = await getReadyTelegramClient();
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
        channelId,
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
    return readWireRange(file.channelId, peer, segments, offset, offset + length - 1);
  }

  // TDE1 uses independently authenticated 512 KiB plaintext blocks. Fetch the
  // small stream header, calculate the exact encrypted byte range, then decrypt
  // only the blocks that overlap the requested Windows read.
  const header = await readWireRange(file.channelId, peer, segments, 0, E2EE_HEADER_BYTES - 1);
  const seek = computeE2eeSeekPlan(header, plainSize, offset, offset + length - 1);
  const encryptionKey = await requireEncryptionKey(file.enc.s);
  const encryptedRange = await readWireRange(
    file.channelId,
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
    case "stage": {
      if (!request.stageId || !request.localPath || !Number.isFinite(request.size)) {
        throw new Error("T: write-back stage metadata is incomplete.");
      }
      const stage: WinFspStagedWriteInput = {
        stageId: request.stageId,
        relativePath: request.path,
        localPath: request.localPath,
        size: Math.max(0, Number(request.size)),
        updatedAt: Math.max(0, Number(request.updatedAt) || Date.now()),
        wasRemote: request.wasRemote === true,
        readyToUpload: request.readyToUpload !== false,
      };
      for (const [oldKey, pending] of pendingStagesByPath) {
        if (pending.stageId === stage.stageId) pendingStagesByPath.delete(oldKey);
      }
      pendingStagesByPath.set(pathKey(catalogPath(stage.relativePath)), stage);
      enqueueWinFspStagedWrite(stage);
      return { queued: true, stageId: stage.stageId };
    }
    case "mkdir": {
      const directoryPath = catalogPath(request.path);
      const key = pathKey(directoryPath);
      pendingDirectoriesByPath.set(key, directoryPath);
      try {
        await createWinFspDirectory(request.path);
        if (request.operationId) {
          await invoke("complete_winfsp_pending_operation", {
            operationId: request.operationId,
          });
        }
        pendingDirectoriesByPath.delete(key);
        indexedFiles = null;
        catalogIndex = null;
        clearPendingOperationRetry();
        return { created: true };
      } catch (error) {
        // The native operation journal remains durable. Keep the directory
        // visible in the mounted T: overlay and retry when the index/network
        // becomes available again.
        schedulePendingOperationRetry();
        throw error;
      }
    }
    case "rename": {
      if (!request.newPath) throw new Error("T: rename destination is missing.");
      const existingRemote = request.wasRemote === true ? findEntry(request.path) : undefined;
      const remoteBacked = request.wasRemote === true || Boolean(existingRemote);
      const staged = request.stageId
        ? [...pendingStagesByPath.values()].find((entry) => entry.stageId === request.stageId)
        : undefined;

      // Move a dirty local stage immediately. Its durable native sidecar has
      // already been renamed, so Explorer and the shared foreground queue
      // must show the new path even if the cloud catalog is offline.
      if (request.stageId && staged) {
        for (const [key, pending] of pendingStagesByPath) {
          if (pending.stageId === request.stageId) pendingStagesByPath.delete(key);
        }
        const movedStage = {
          ...staged,
          relativePath: request.newPath,
          updatedAt: Date.now(),
        };
        pendingStagesByPath.set(pathKey(catalogPath(request.newPath)), movedStage);
        enqueueWinFspStagedWrite(movedStage);
      }

      if (remoteBacked) {
        const oldPath = catalogPath(request.path);
        pendingRenamesBySource.set(pathKey(oldPath), {
          oldPath,
          newPath: catalogPath(request.newPath),
        });
        indexedFiles = null;
        catalogIndex = null;
        try {
          await renameCatalogPath(request.path, request.newPath, request.replaceIfExists === true);
        } catch (error) {
          // Keep the pending rename and relocated stage visible while its
          // durable journal retries against the cloud catalog.
          schedulePendingOperationRetry();
          throw error;
        }
      } else {
        // A newly-created local T: file may be renamed before its first
        // Telegram upload. Its native sidecar + upload-queue path are the
        // source of truth until the first remote message exists.
        if (!request.stageId || !request.operationId) {
          throw new Error("A local-only T: rename requires its durable stage and operation IDs.");
        }
        await invoke("complete_winfsp_pending_operation", {
          operationId: request.operationId,
        });
      }

      if (remoteBacked && request.operationId) {
        await invoke("complete_winfsp_pending_operation", {
          operationId: request.operationId,
        });
      }
      if (remoteBacked) {
        pendingRenamesBySource.delete(pathKey(catalogPath(request.path)));
      }
      const oldPendingDirectoryKey = pathKey(catalogPath(request.path));
      const pendingDirectory = pendingDirectoriesByPath.get(oldPendingDirectoryKey);
      if (pendingDirectory) {
        pendingDirectoriesByPath.delete(oldPendingDirectoryKey);
        pendingDirectoriesByPath.set(pathKey(catalogPath(request.newPath)), catalogPath(request.newPath));
      }
      indexedFiles = null;
      catalogIndex = null;
      return { renamed: true };
    }
    case "delete": {
      const operationId = request.operationId;
      const deletePathKey = pathKey(catalogPath(request.path));
      pendingDeletePaths.add(deletePathKey);
      if (request.stageId && operationId) {
        const preparation = prepareWinFspStagedDelete(request.stageId, operationId);
        pendingStagesByPath.delete(pathKey(catalogPath(request.path)));

        if (preparation === "deferred") {
          // Keep both the sidecar and operation journal until the in-flight
          // upload commits. Its final index entry will be written directly to Trash.
          if (request.wasRemote || findEntry(request.path)) {
            await trashCatalogPath(request.path);
          }
          return { deleted: true, pendingUpload: true };
        }

        const remoteEntryExists = Boolean(findEntry(request.path));
        if (request.wasRemote || preparation === "uploaded" || remoteEntryExists) {
          await trashCatalogPath(request.path);
        }
        // A crash can leave a not-yet-uploadable local stage that therefore has
        // no upload-queue item. A cancelled pending stage also has no remote
        // message. Once any required remote Trash commit succeeds, remove the
        // local stage as well as its operation journal to avoid orphaned cache
        // files and stale T: overlays.
        if (request.stageId) {
          await invoke("complete_winfsp_staged_write", { stageId: request.stageId });
        }
        await invoke("complete_winfsp_pending_operation", { operationId });
        pendingDeletePaths.delete(deletePathKey);
        pendingDirectoriesByPath.delete(deletePathKey);
        clearPendingOperationRetry();
        return { deleted: true };
      }

      await trashCatalogPath(request.path);
      if (operationId) {
        await invoke("complete_winfsp_pending_operation", { operationId });
      }
      pendingDeletePaths.delete(deletePathKey);
      pendingDirectoriesByPath.delete(deletePathKey);
      clearPendingOperationRetry();
      return { deleted: true };
    }
    default:
      throw new Error(`Unsupported WinFsp operation: ${request.operation}`);
  }
}

/**
 * Replay T: rename/delete intents left by a process or network interruption.
 * The native side removes each journal entry only after this function commits
 * the matching catalog operation.
 */
export async function recoverPendingWinFspOperations(): Promise<number> {
  const operations = await invoke<WinFspPendingOperation[]>("list_winfsp_pending_operations");
  let recovered = 0;
  let failed = 0;
  for (const operation of operations) {
    try {
      await handleRequest({
        requestId: 0,
        operation: operation.operation,
        path: operation.relativePath,
        operationId: operation.operationId,
        stageId: operation.stageId,
        wasRemote: operation.stageWasRemote,
        newPath: operation.newPath,
        replaceIfExists: operation.replaceIfExists,
      });
      recovered++;
    } catch (error) {
      failed++;
      logger.info("[WinFsp] Durable filesystem operation remains queued:", operation.operation, operation.relativePath, error);
      if (operation.operation === "mkdir") {
        pendingDirectoriesByPath.set(
          pathKey(catalogPath(operation.relativePath)),
          catalogPath(operation.relativePath),
        );
      } else if (operation.operation === "rename" && operation.newPath) {
        const oldPath = catalogPath(operation.relativePath);
        pendingRenamesBySource.set(pathKey(oldPath), {
          oldPath,
          newPath: catalogPath(operation.newPath),
        });
        indexedFiles = null;
        catalogIndex = null;
      } else if (operation.operation === "delete") {
        pendingDeletePaths.add(pathKey(catalogPath(operation.relativePath)));
        indexedFiles = null;
        catalogIndex = null;
      }
    }
  }
  if (failed > 0) schedulePendingOperationRetry();
  else clearPendingOperationRetry();
  return recovered;
}

/** Recover durable local writes left by a previous process. The native
 * side marks only those stages whose old Windows write handles cannot exist
 * anymore; the regular upload queue then resumes them after journal replay. */
export async function recoverWinFspInterruptedStages(): Promise<number> {
  const report = await invoke<{
    recovered: WinFspStagedWriteInput[];
    failures: string[];
  }>("recover_winfsp_interrupted_stages");

  for (const staged of report.recovered) {
    pendingStagesByPath.set(pathKey(catalogPath(staged.relativePath)), staged);
  }
  if (report.recovered.length > 0) {
    await invoke("log_vault_state", {
      state: `WINFSP_INTERRUPTED_STAGES_RECOVERED count=${report.recovered.length}`,
    }).catch(() => {});
  }
  if (report.failures.length > 0) {
    logger.warn("[WinFsp] Some interrupted local stages remain on disk for a later retry:", report.failures);
    await invoke("log_vault_state", {
      state: `WINFSP_INTERRUPTED_STAGE_RECOVERY_PARTIAL recovered=${report.recovered.length} failed=${report.failures.length}`,
    }).catch(() => {});
  }
  return report.recovered.length;
}

let requestListenerPromise: Promise<() => void> | null = null;

export function listenForWinFspRequests(): Promise<() => void> {
  if (isWebRuntime()) return Promise.resolve(() => undefined);
  if (requestListenerPromise) return requestListenerPromise;

  requestListenerPromise = (async () => {
    // Rehydrate every durable stage for T: stat/list/read overlays. Only the
    // native list_winfsp_pending_writes command returns ready stages to the
    // uploader; unfinished open-writer stages stay visible but are not queued.
    const stagedWrites = await invoke<WinFspStagedWriteInput[]>(
      "list_winfsp_staged_writes",
    ).catch((error) => {
      logger.warn("[WinFsp] Could not rehydrate local staged-write overlay:", error);
      return [];
    });
    pendingStagesByPath.clear();
    for (const staged of stagedWrites) {
      pendingStagesByPath.set(pathKey(catalogPath(staged.relativePath)), staged);
    }

    const [requestUnlisten, completeUnlisten, operationUnlisten] = await Promise.all([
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
          if (request.operation === "mkdir" || request.operation === "rename" || request.operation === "delete") {
            schedulePendingOperationRetry();
          }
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
    listen<WinFspPendingOperation>("winfsp-operation-complete", (event) => {
      const key = pathKey(catalogPath(event.payload.relativePath));
      if (event.payload.operation === "delete") pendingDeletePaths.delete(key);
      if (event.payload.operation === "mkdir") pendingDirectoriesByPath.delete(key);
    }),
    ]);
    return () => {
      requestUnlisten();
      completeUnlisten();
      operationUnlisten();
      requestListenerPromise = null;
    };
  })().catch((error) => {
    requestListenerPromise = null;
    throw error;
  });
  return requestListenerPromise;
}
