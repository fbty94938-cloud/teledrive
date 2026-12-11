import { describe, expect, it, vi } from "vitest";

vi.mock("../client", () => ({
  reconnectAfterTransportError: vi.fn(),
}));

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

  it("treats Node-style ABORT_ERR as terminal too", () => {
    const abortError = Object.assign(new Error("The operation was aborted"), {
      code: "ABORT_ERR",
    });

    expect(isHardError(abortError)).toBe(true);
  });
});
