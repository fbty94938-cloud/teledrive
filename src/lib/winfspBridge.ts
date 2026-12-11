import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import { logger } from "@/lib/logger";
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

interface WinFspRequest {
  requestId: number;
  operation: "stat" | "list" | "read";
  path: string;
  offset?: number;
  length?: number;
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
  const entries = getCatalogIndex().children.get(pathKey(parent)) ?? [];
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
  if (file.messageId <= 0) throw new Error("This catalog entry has no Telegram file message.");
  const plainSize = Math.max(0, Number(file.size) || 0);
  if (offset >= plainSize || requestedLength <= 0) return new Uint8Array(0);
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
    default:
      throw new Error(`Unsupported WinFsp operation: ${request.operation}`);
  }
}

let requestListenerPromise: Promise<() => void> | null = null;

export function listenForWinFspRequests(): Promise<() => void> {
  if (isWebRuntime()) return Promise.resolve(() => undefined);
  if (requestListenerPromise) return requestListenerPromise;

  requestListenerPromise = listen<WinFspRequest>("winfsp-request", (event) => {
    const request = event.payload;
    void (async () => {
      try {
        const result = await handleRequest(request);
        await invoke("respond_winfsp_request", {
          requestId: request.requestId,
          result,
          error: null,
        });
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        logger.warn("[WinFsp] Remote request failed:", request.operation, request.path, message);
        await invoke("respond_winfsp_request", {
          requestId: request.requestId,
          result: null,
          error: message,
        }).catch((respondError) => {
          logger.warn("[WinFsp] Could not return request error:", respondError);
        });
      }
    })();
  }).catch((error) => {
    requestListenerPromise = null;
    throw error;
  });
  return requestListenerPromise;
}
