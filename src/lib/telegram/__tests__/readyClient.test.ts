import { beforeEach, describe, expect, it, vi } from "vitest";

const state = vi.hoisted(() => ({
  getReadyClient: vi.fn(),
  restoreSession: vi.fn(),
  lastRestoreNetworkError: null as unknown,
}));

vi.mock("../client", () => ({
  getReadyClient: (...args: unknown[]) => state.getReadyClient(...args),
  reconnectAfterTransportError: vi.fn(),
}));
vi.mock("../restoreSession", () => ({
  restoreSession: (...args: unknown[]) => state.restoreSession(...args),
  getLastRestoreNetworkError: () => state.lastRestoreNetworkError,
}));

import { isHardError, isTransientError } from "../rateLimit";
import {
  getReadyTelegramClient,
  resetReadyClientRecoveryForTests,
  TelegramSessionUnavailableError,
} from "../readyClient";

const unavailable = () =>
  new Error("TelegramClient not initialized. Call initClient first.");
const connectedClient = { connected: true } as any;

beforeEach(() => {
  vi.clearAllMocks();
  resetReadyClientRecoveryForTests();
  state.lastRestoreNetworkError = null;
});

describe("getReadyTelegramClient recovery", () => {
  it("uses an initialized client without restoring the session", async () => {
    state.getReadyClient.mockResolvedValueOnce(connectedClient);
    await expect(getReadyTelegramClient()).resolves.toBe(connectedClient);
    expect(state.restoreSession).not.toHaveBeenCalled();
  });

  it("restores the saved session when the in-memory client is missing", async () => {
    state.getReadyClient
      .mockRejectedValueOnce(unavailable())
      .mockResolvedValueOnce(connectedClient);
    state.restoreSession.mockResolvedValueOnce(true);

    await expect(getReadyTelegramClient()).resolves.toBe(connectedClient);
    expect(state.restoreSession).toHaveBeenCalledTimes(1);
    expect(state.getReadyClient).toHaveBeenCalledTimes(2);
  });

  it("turns transient restore failure into a retryable state without clearing the session", async () => {
    state.getReadyClient.mockRejectedValue(unavailable());
    state.restoreSession.mockResolvedValue(false);
    state.lastRestoreNetworkError = new Error("Telegram transport connection timed out");

    await expect(getReadyTelegramClient()).rejects.toMatchObject({
      code: "TELEGRAM_TRANSPORT_UNAVAILABLE",
    });
    expect(state.restoreSession).toHaveBeenCalledTimes(1);
    try {
      await getReadyTelegramClient();
    } catch (error) {
      expect(isTransientError(error)).toBe(true);
      expect(isHardError(error)).toBe(false);
    }
    expect(state.restoreSession).toHaveBeenCalledTimes(1);
  });

  it("treats a missing or unauthorized session as terminal rather than a network retry", async () => {
    state.getReadyClient.mockRejectedValue(unavailable());
    state.restoreSession.mockResolvedValue(false);
    state.lastRestoreNetworkError = null;

    await expect(getReadyTelegramClient()).rejects.toMatchObject({
      code: "TELEGRAM_SESSION_UNAVAILABLE",
    });
    expect(isHardError(new TelegramSessionUnavailableError())).toBe(true);
  });

  it("shares one restore across concurrent callers", async () => {
    state.getReadyClient
      .mockRejectedValueOnce(unavailable())
      .mockRejectedValueOnce(unavailable())
      .mockResolvedValue(connectedClient);
    let resolveRestore!: (value: boolean) => void;
    state.restoreSession.mockImplementation(
      () => new Promise<boolean>((resolve) => { resolveRestore = resolve; }),
    );

    const first = getReadyTelegramClient();
    const second = getReadyTelegramClient();
    await Promise.resolve();
    resolveRestore(true);
    const [a, b] = await Promise.all([first, second]);

    expect(a).toBe(connectedClient);
    expect(b).toBe(connectedClient);
    expect(state.restoreSession).toHaveBeenCalledTimes(1);
  });
});
