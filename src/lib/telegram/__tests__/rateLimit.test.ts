import { describe, expect, it, vi } from "vitest";

vi.mock("../client", () => ({
  reconnectAfterTransportError: vi.fn(),
}));

import { reconnectAfterTransportError } from "../client";
import {
  clampFloodWait,
  computeRetryDelay,
  isHardError,
  isTransientError,
  parseFloodWaitSeconds,
  withTelegramRetry,
} from "../rateLimit";

describe("Telegram server FloodWait duration", () => {
  it("never shortens a server-requested wait longer than five minutes", () => {
    const floodError = new Error("A wait of 596 seconds is required (caused by messages.SendMedia)");
    expect(parseFloodWaitSeconds(floodError)).toBe(596);
    expect(clampFloodWait(596)).toBe(596);
    expect(computeRetryDelay(1, floodError)).toBeGreaterThanOrEqual(596_000);
    expect(computeRetryDelay(1, floodError)).toBeLessThan(596_250);
  });

  it("does not retry an upload before a 596-second Telegram deadline", async () => {
    vi.useFakeTimers();
    const operation = vi.fn()
      .mockRejectedValueOnce(new Error("A wait of 596 seconds is required"))
      .mockResolvedValueOnce("uploaded");

    const pending = withTelegramRetry(operation, "long flood wait", 3);
    await vi.advanceTimersByTimeAsync(0);
    expect(operation).toHaveBeenCalledTimes(1);

    await vi.advanceTimersByTimeAsync(300_000);
    expect(operation).toHaveBeenCalledTimes(1);

    await vi.advanceTimersByTimeAsync(297_000);
    await expect(pending).resolves.toBe("uploaded");
    expect(operation).toHaveBeenCalledTimes(2);
    vi.useRealTimers();
  });
});

describe("Telegram retry cancellation", () => {
  it("treats AbortError as terminal and never retries it", async () => {
    const abortError = new DOMException("Upload cancelled", "AbortError");
    const operation = vi.fn().mockRejectedValue(abortError);

    await expect(
      withTelegramRetry(operation, "cancelled upload", 5),
    ).rejects.toBe(abortError);

    expect(isHardError(abortError)).toBe(true);
    expect(operation).toHaveBeenCalledTimes(1);
  });

  it("does not start a reconnect or another retry after cancellation", async () => {
    const controller = new AbortController();
    const operation = vi.fn().mockRejectedValue(new Error("network timeout"));
    const onRetry = vi.fn(() => controller.abort());

    await expect(
      withTelegramRetry(operation, "cancelled retry", 5, onRetry, controller.signal),
    ).rejects.toMatchObject({ name: "AbortError" });

    expect(operation).toHaveBeenCalledTimes(1);
    expect(reconnectAfterTransportError).not.toHaveBeenCalled();
  });

  it("does not retry errors that are neither hard-coded nor transient", async () => {
    const unexpected = new Error("unexpected protocol response");
    const operation = vi.fn().mockRejectedValue(unexpected);

    await expect(
      withTelegramRetry(operation, "unclassified failure", 5),
    ).rejects.toBe(unexpected);

    expect(operation).toHaveBeenCalledTimes(1);
  });

  it("treats Node-style ABORT_ERR as terminal too", () => {
    const abortError = Object.assign(new Error("The operation was aborted"), {
      code: "ABORT_ERR",
    });

    expect(isHardError(abortError)).toBe(true);
  });
});

describe("Telegram nested RPC error classification", () => {
  it("treats temporary Windows file-sharing locks as retryable", () => {
    const error = new Error(
      "open(C:\\Backup\\active.db) failed: The process cannot access the file because it is being used by another process",
    );

    expect(isTransientError(error)).toBe(true);
  });

  it("reconnects and retries when the network reason is nested under a generic RPC message", async () => {
    vi.useFakeTimers();
    vi.mocked(reconnectAfterTransportError).mockResolvedValue({} as any);
    const nestedNetworkError = Object.assign(new Error("RPC_CALL_FAIL"), {
      errorMessage: "network blip: connection reset",
    });
    const operation = vi.fn()
      .mockRejectedValueOnce(nestedNetworkError)
      .mockResolvedValueOnce("uploaded");

    const pending = withTelegramRetry(operation, "nested network upload", 3);
    await vi.runAllTimersAsync();

    await expect(pending).resolves.toBe("uploaded");
    expect(operation).toHaveBeenCalledTimes(2);
    expect(reconnectAfterTransportError).toHaveBeenCalledOnce();
    vi.useRealTimers();
  });

  it("classifies restore-aware transport and missing-session errors distinctly", () => {
    const transport = Object.assign(
      new Error("Telegram network transport is unavailable; the saved session is preserved."),
      { code: "TELEGRAM_TRANSPORT_UNAVAILABLE" },
    );
    const missing = Object.assign(
      new Error("No authorized Telegram session is available."),
      { code: "TELEGRAM_SESSION_UNAVAILABLE" },
    );
    expect(isTransientError(transport)).toBe(true);
    expect(isHardError(transport)).toBe(false);
    expect(isHardError(missing)).toBe(true);
    expect(isTransientError(missing)).toBe(false);
  });

  it("does not start a duplicate transport rebuild during a failed restore cooldown", async () => {
    const transport = Object.assign(new Error("Telegram network transport is unavailable"), {
      code: "TELEGRAM_TRANSPORT_UNAVAILABLE",
    });
    const operation = vi.fn().mockRejectedValue(transport);
    vi.mocked(reconnectAfterTransportError).mockClear();

    await expect(withTelegramRetry(operation, "restore cooldown", 2)).rejects.toThrow(/Failed after 2 attempts/);
    expect(reconnectAfterTransportError).not.toHaveBeenCalled();
    expect(operation).toHaveBeenCalledTimes(2);
  });

  it("recognizes a transient network reason in errorMessage when message is generic", () => {
    const error = Object.assign(new Error("RPC_CALL_FAIL"), {
      errorMessage: "network blip: connection reset",
    });

    expect(isTransientError(error)).toBe(true);
  });

  it("extracts FLOOD_WAIT seconds from a nested RPC error", () => {
    const error = {
      message: "RPC_CALL_FAIL",
      error: { errorMessage: "A wait of 42 seconds is required", seconds: 42 },
    };

    expect(parseFloodWaitSeconds(error)).toBe(42);
    expect(isTransientError(error)).toBe(true);
  });

  it("recognizes nested file-specific hard errors", () => {
    const error = {
      message: "RPC_ERROR",
      error: { errorMessage: "FILE_PARTS_INVALID" },
    };

    expect(isHardError(error)).toBe(true);
  });
});
