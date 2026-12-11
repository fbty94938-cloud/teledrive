import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { telegramNetworkTuner } from "../networkTuning";

const { reconnectMock } = vi.hoisted(() => ({
  reconnectMock: vi.fn(),
}));

vi.mock("../client", () => ({
  reconnectAfterTransportError: reconnectMock,
}));
import { Api } from "telegram";
import { errors } from "telegram";
import bigInt from "big-integer";
import {
  DEFAULT_DOWNLOAD_CONCURRENCY,
  iteratePipelinedDownloadParts,
} from "../pipelinedDownload";

function makeFakeDocMedia(size: number, dcId = 2): Api.MessageMediaDocument {
  return new Api.MessageMediaDocument({
    document: new Api.Document({
      id: bigInt(987654),
      accessHash: bigInt(111222),
      fileReference: Buffer.from([1, 2, 3, 4]),
      date: 1700000000,
      mimeType: "application/octet-stream",
      size: bigInt(size),
      dcId,
      attributes: [],
    }),
  });
}

describe("iteratePipelinedDownloadParts", () => {
  beforeEach(() => {
    telegramNetworkTuner.reset();
    reconnectMock.mockReset();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("pipelines up to 3 concurrent GetFile requests and emits bytes strictly in order", async () => {
    const partSize = 512 * 1024;
    const totalSize = partSize * 3 + 100_000;
    const payload = new Uint8Array(totalSize);
    for (let i = 0; i < totalSize; i += 997) {
      payload[i] = (i * 13) & 0xff;
    }

    let inFlight = 0;
    let maxInFlight = 0;
    const delaysByPart = new Map<number, number>([
      [0, 45], // part 0 finishes slower than parts 1 & 2!
      [1, 15],
      [2, 5],
      [3, 5],
    ]);

    const client = {
      getSender: vi.fn(async (dcId: number) => ({ dcId })),
      invokeWithSender: vi.fn(async (req: Api.upload.GetFile) => {
        const offset = Number(req.offset.toString());
        const limit = Number(req.limit);
        const partIdx = Math.floor(offset / partSize);
        inFlight++;
        maxInFlight = Math.max(maxInFlight, inFlight);
        await new Promise((r) => setTimeout(r, delaysByPart.get(partIdx) ?? 1));
        inFlight--;
        const end = Math.min(offset + limit, totalSize);
        return new Api.upload.File({
          type: new Api.storage.FileUnknown(),
          mtime: 1700000000,
          bytes: Buffer.from(payload.subarray(offset, end)),
        });
      }),
    };

    const collected: Uint8Array[] = [];
    for await (const chunk of iteratePipelinedDownloadParts({
      client,
      media: makeFakeDocMedia(totalSize),
      fileSize: totalSize,
      concurrency: 3,
      requestSize: partSize,
    })) {
      collected.push(chunk);
    }

    expect(maxInFlight).toBe(3);
    const out = Buffer.concat(collected);
    expect(out.length).toBe(totalSize);
    expect(new Uint8Array(out)).toEqual(payload);
  }, 15_000);

  it("reacquires the replacement Telegram client after a dead transport", async () => {
    const partSize = 512 * 1024;
    const payload = new Uint8Array(partSize).fill(42);
    const oldClient = {
      getSender: vi.fn(async (dcId: number) => ({ dcId, from: "old" })),
      invokeWithSender: vi.fn(async () => { throw new Error("socket hang up"); }),
    };
    const replacementClient = {
      getSender: vi.fn(async (dcId: number) => ({ dcId, from: "new" })),
      invokeWithSender: vi.fn(async (req: Api.upload.GetFile) => new Api.upload.File({
        type: new Api.storage.FileUnknown(),
        mtime: 1700000000,
        bytes: Buffer.from(payload.subarray(0, Number(req.limit))),
      })),
    };
    reconnectMock.mockResolvedValue(replacementClient);
    const chunks: Uint8Array[] = [];

    for await (const chunk of iteratePipelinedDownloadParts({
      client: oldClient,
      media: makeFakeDocMedia(partSize),
      fileSize: partSize,
      requestSize: partSize,
      concurrency: 1,
    })) chunks.push(chunk);

    expect(reconnectMock).toHaveBeenCalledTimes(1);
    expect(oldClient.invokeWithSender).toHaveBeenCalledTimes(1);
    expect(replacementClient.getSender).toHaveBeenCalledTimes(1);
    expect(replacementClient.invokeWithSender).toHaveBeenCalledTimes(1);
    expect(new Uint8Array(Buffer.concat(chunks.map((x) => Buffer.from(x))))).toEqual(payload);
  });

  it("releases the shared Telegram request slot while sleeping through FLOOD_WAIT", async () => {
    vi.useFakeTimers();
    const partSize = 512 * 1024;
    const payload = Buffer.alloc(partSize, 5);
    let calls = 0;
    const client = {
      getSender: vi.fn(async (dcId: number) => ({ dcId })),
      invokeWithSender: vi.fn(async (req: Api.upload.GetFile) => {
        calls++;
        if (calls === 1) {
          throw new Error("A wait of 596 seconds is required");
        }
        return new Api.upload.File({
          type: new Api.storage.FileUnknown(),
          mtime: 1700000000,
          bytes: payload.subarray(0, Number(req.limit)),
        });
      }),
    };

    const iterator = iteratePipelinedDownloadParts({
      client,
      media: makeFakeDocMedia(partSize),
      fileSize: partSize,
      requestSize: partSize,
      concurrency: 1,
    });
    const pending = iterator.next();
    await vi.advanceTimersByTimeAsync(0);

    expect(calls).toBe(1);
    // The download is asleep for Telegram's wait, but it must not own one of
    // the shared scheduler slots while unrelated requests need them.
    expect(telegramNetworkTuner.diagnostics().activeRequests).toBe(0);

    await vi.advanceTimersByTimeAsync(597_000);
    const first = await pending;
    expect(first.done).toBe(false);
    expect(first.value).toEqual(new Uint8Array(payload));
    expect(calls).toBe(2);
    expect(telegramNetworkTuner.diagnostics().activeRequests).toBe(0);
    await iterator.return(undefined);
    vi.useRealTimers();
  });

  it("ramps download concurrency back up after a transient FLOOD_WAIT", async () => {
    const partSize = 512 * 1024;
    const totalSize = partSize * 24;
    let inFlight = 0;
    let maxAfterRecovery = 0;
    let flooded = false;
    const client = {
      getSender: vi.fn(async (dcId: number) => ({ dcId })),
      invokeWithSender: vi.fn(async (req: Api.upload.GetFile) => {
        const partIndex = Math.floor(Number(req.offset.toString()) / partSize);
        if (!flooded) {
          flooded = true;
          const error = new Error("A wait of 1 seconds is required");
          (error as any).seconds = 1;
          throw error;
        }
        inFlight++;
        if (partIndex >= 6) maxAfterRecovery = Math.max(maxAfterRecovery, inFlight);
        await new Promise((resolve) => setTimeout(resolve, 5));
        inFlight--;
        return new Api.upload.File({
          type: new Api.storage.FileUnknown(),
          mtime: 1700000000,
          bytes: Buffer.alloc(Number(req.limit), 3),
        });
      }),
    };

    let yielded = 0;
    for await (const _chunk of iteratePipelinedDownloadParts({
      client,
      media: makeFakeDocMedia(totalSize),
      fileSize: totalSize,
      requestSize: partSize,
      concurrency: 4,
    })) yielded++;

    expect(yielded).toBeGreaterThan(8);
    expect(maxAfterRecovery).toBeGreaterThan(1);
    expect(maxAfterRecovery).toBeLessThanOrEqual(4);
  }, 15_000);

  it("switches DC on FileMigrateError and preserves exact byte-range slices across part boundaries", async () => {
    const partSize = 512 * 1024;
    const totalSize = partSize * 2 + 50_000;
    const payload = new Uint8Array(totalSize);
    for (let i = 0; i < totalSize; i++) {
      payload[i] = i & 0xff;
    }

    let migrated = false;
    const dcsSeen: number[] = [];
    const client = {
      getSender: vi.fn(async (dcId: number) => ({ dcId })),
      invokeWithSender: vi.fn(async (req: Api.upload.GetFile, sender: { dcId: number }) => {
        dcsSeen.push(sender.dcId);
        if (!migrated && sender.dcId === 2) {
          migrated = true;
          throw new errors.FileMigrateError({ capture: 4 });
        }
        const offset = Number(req.offset.toString());
        const limit = Number(req.limit);
        const end = Math.min(offset + limit, totalSize);
        return new Api.upload.File({
          type: new Api.storage.FileUnknown(),
          mtime: 1700000000,
          bytes: Buffer.from(payload.subarray(offset, end)),
        });
      }),
    };

    // Range spanning end of part 0 into middle of part 1
    const startOffset = partSize - 1024;
    const endOffset = partSize + 2047;
    const chunks: Uint8Array[] = [];
    for await (const c of iteratePipelinedDownloadParts({
      client,
      media: makeFakeDocMedia(totalSize, 2),
      fileSize: totalSize,
      startOffset,
      endOffset,
      concurrency: 2,
      requestSize: partSize,
    })) {
      chunks.push(c);
    }

    const out = new Uint8Array(Buffer.concat(chunks));
    expect(out.length).toBe(endOffset - startOffset + 1);
    expect(out).toEqual(payload.subarray(startOffset, endOffset + 1));
    expect(dcsSeen).toContain(4);
  });

  it("drops concurrency to 1 after FLOOD_WAIT and stops scheduling on early abort", async () => {
    const partSize = 512 * 1024;
    const totalSize = partSize * 8;
    let calls = 0;
    let sawFlood = false;
    let maxInFlightAfterFlood = 0;
    let inFlightLaterParts = 0;

    const ac = new AbortController();

    const client = {
      getSender: vi.fn(async (dcId: number) => ({ dcId })),
      invokeWithSender: vi.fn(async (req: Api.upload.GetFile) => {
        calls++;
        const offset = Number(req.offset.toString());
        const partIdx = Math.floor(offset / partSize);
        if (calls === 1 && !sawFlood) {
          sawFlood = true;
          throw new errors.FloodWaitError({ capture: 0 });
        }
        if (partIdx >= 3) {
          inFlightLaterParts++;
          maxInFlightAfterFlood = Math.max(maxInFlightAfterFlood, inFlightLaterParts);
        }
        await new Promise((r) => setTimeout(r, 8));
        if (partIdx >= 3) {
          inFlightLaterParts--;
        }
        return new Api.upload.File({
          type: new Api.storage.FileUnknown(),
          mtime: 1700000000,
          bytes: Buffer.alloc(partSize, 7),
        });
      }),
    };

    const got: Uint8Array[] = [];
    for await (const chunk of iteratePipelinedDownloadParts({
      client,
      media: makeFakeDocMedia(totalSize),
      fileSize: totalSize,
      concurrency: 3,
      requestSize: partSize,
      signal: ac.signal,
    })) {
      got.push(chunk);
      if (got.length === 5) {
        ac.abort();
        break;
      }
    }

    expect(got).toHaveLength(5);
    expect(calls).toBeLessThan(8);
    expect(maxInFlightAfterFlood).toBe(1);
  });

  it("starts with four requests and adaptively grows to six when the caller permits it", async () => {
    const partSize = 512 * 1024;
    const totalSize = partSize * 24;
    let inFlight = 0;
    let maxInFlight = 0;
    const client = {
      getSender: vi.fn(async (dcId: number) => ({ dcId })),
      invokeWithSender: vi.fn(async (req: Api.upload.GetFile) => {
        inFlight++;
        maxInFlight = Math.max(maxInFlight, inFlight);
        await new Promise((resolve) => setTimeout(resolve, 5));
        inFlight--;
        return new Api.upload.File({
          type: new Api.storage.FileUnknown(),
          mtime: 1700000000,
          bytes: Buffer.alloc(Number(req.limit), 1),
        });
      }),
    };
    let yielded = 0;
    for await (const _chunk of iteratePipelinedDownloadParts({
      client,
      media: makeFakeDocMedia(totalSize),
      fileSize: totalSize,
      concurrency: 4,
      maxConcurrency: 6,
      requestSize: partSize,
    })) yielded++;

    expect(yielded).toBe(24);
    expect(maxInFlight).toBe(6);
  }, 15_000);

  it("defaults to 4 concurrent GetFile requests and allows up to 6 when requested", async () => {
    expect(DEFAULT_DOWNLOAD_CONCURRENCY).toBe(4);

    const partSize = 512 * 1024;
    const totalSize = partSize * 6;
    const runWithConcurrency = async (concurrency?: number) => {
      telegramNetworkTuner.reset();
      let inFlight = 0;
      let maxInFlight = 0;
      const client = {
        getSender: vi.fn(async (dcId: number) => ({ dcId })),
        invokeWithSender: vi.fn(async (req: Api.upload.GetFile) => {
          inFlight++;
          maxInFlight = Math.max(maxInFlight, inFlight);
          await new Promise((r) => setTimeout(r, 12));
          inFlight--;
          return new Api.upload.File({
            type: new Api.storage.FileUnknown(),
            mtime: 1700000000,
            bytes: Buffer.alloc(Number(req.limit), 1),
          });
        }),
      };
      for await (const _chunk of iteratePipelinedDownloadParts({
        client,
        media: makeFakeDocMedia(totalSize),
        fileSize: totalSize,
        concurrency,
        requestSize: partSize,
      })) {
        // consume
      }
      return maxInFlight;
    };

    expect(await runWithConcurrency(undefined)).toBe(4);
    expect(await runWithConcurrency(6)).toBe(6);
  }, 15_000);
});
