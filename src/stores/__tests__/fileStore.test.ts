import { describe, expect, it } from "vitest";
import { useFileStore } from "../fileStore";

describe("fileStore.resetForAccountSwitch", () => {
  it("clears stale backup-running and index retry state", () => {
    useFileStore.setState({
      indexQueueState: "backup-running",
      indexQueueRetryInSec: 273,
      indexQueueError: "Telegram FLOOD_WAIT",
    });

    useFileStore.getState().resetForAccountSwitch();

    expect(useFileStore.getState().indexQueueState).toBe("idle");
    expect(useFileStore.getState().indexQueueRetryInSec).toBe(0);
    expect(useFileStore.getState().indexQueueError).toBeNull();
    expect(useFileStore.getState().indexLoadState).toBe("loading");
    expect(useFileStore.getState().bootstrapComplete).toBe(false);
  });
});
