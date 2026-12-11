import { describe, expect, it, vi } from "vitest";

vi.mock("../client", () => ({
  reconnectAfterTransportError: vi.fn(),
}));

import { reconnectAfterTransportError } from "../client";
import { isHardError, withTelegramRetry } from "../rateLimit";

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
