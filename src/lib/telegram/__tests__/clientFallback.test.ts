import { beforeEach, describe, expect, it, vi } from "vitest";

const connectAttempts: Array<{ useWSS: boolean; hasSocket: boolean; hasProxy: boolean }> = [];
let holdNextConnect = false;
let hangDisconnect = false;
let blockedConnectGate: Promise<void> | null = null;
let connectStartedCallback: (() => void) | null = null;
let failWss = false;
let failDirectTcp = false;
let discoveredRoute: any = null;
let discoveredRouteLatencyMs = 100;
let savedProxy: any = {
  enabled: false,
  proxyType: "mtproxy",
  host: "",
  port: 443,
  secret: "",
  username: "",
  password: "",
};

vi.mock("@tauri-apps/api/core", () => ({
  Channel: class MockChannel<T> {
    onmessage?: (msg: T) => void;
  },
  invoke: vi.fn(async (cmd: string, args?: any) => {
    if (cmd === "get_proxy_settings") return savedProxy;
    if (cmd === "save_proxy_settings") {
      savedProxy = { ...args.settings };
      return savedProxy;
    }
    if (cmd === "discover_telegram_route") return discoveredRoute;
    if (cmd === "test_proxy_connection") {
      return { ok: true, latencyMs: discoveredRouteLatencyMs, message: "ok" };
    }
    return undefined;
  }),
}));

vi.mock("@/lib/runtime/bridge", () => ({
  isTauriRuntime: () => true,
}));

vi.mock("telegram", () => {
  class MockTelegramClient {
    connected = false;
    private params: Record<string, any>;
    private transportUsable = true;
    session: any;

    constructor(session: any, _apiId: number, _apiHash: string, params: Record<string, any>) {
      this.session = session;
      this.params = params;
    }

    setLogLevel() {}

    async connect() {
      const useWSS = Boolean(this.params.useWSS);
      const hasSocket = Boolean(this.params.networkSocket);
      const hasProxy = Boolean(this.params.proxy);
      connectAttempts.push({ useWSS, hasSocket, hasProxy });

      if (useWSS && failWss) {
        throw new Error("WebSocket connect failed (blocked)");
      }
      if (!useWSS && hasSocket && !hasProxy && failDirectTcp) {
        throw new Error("Direct TCP connect failed");
      }
      if (holdNextConnect) {
        holdNextConnect = false;
        connectStartedCallback?.();
        await blockedConnectGate;
      }
      this.connected = true;
      this.transportUsable = true;
    }

    async invoke(_request: any) {
      if (!this.transportUsable) throw new Error("socket hang up");
      return "ok";
    }

    simulateDeadTransport() {
      // GramJS can still report connected=true after the underlying socket is dead.
      this.transportUsable = false;
    }

    async disconnect() {
      if (hangDisconnect) {
        await new Promise<void>(() => {});
      }
      this.connected = false;
    }
  }

  return {
    Api: { help: { GetConfig: class {} } },
    TelegramClient: MockTelegramClient,
  };
});

import { Api } from "telegram";
import {
  disconnectClient,
  ensureConnected,
  getClient,
  getReadyClient,
  initClient,
  isClientConnected,
  reconnectAfterTransportError,
  resetClient,
} from "../client";
import { withTelegramRetry } from "../rateLimit";
import { clearProxySettings, saveProxySettings } from "../proxy";

describe("initClient silent automatic route fallback", () => {
  beforeEach(() => {
    resetClient();
    connectAttempts.length = 0;
    holdNextConnect = false;
    hangDisconnect = false;
    blockedConnectGate = null;
    connectStartedCallback = null;
    failWss = false;
    failDirectTcp = false;
    discoveredRoute = null;
    discoveredRouteLatencyMs = 100;
    savedProxy = {
      enabled: false,
      proxyType: "mtproxy",
      host: "",
      port: 443,
      secret: "",
      username: "",
      password: "",
    };
  });

  it("uses standard direct WSS when unrestricted without extra probing", async () => {
    await initClient(12345, "hash", "");
    expect(isClientConnected()).toBe(true);
    expect(connectAttempts).toEqual([{ useWSS: true, hasSocket: false, hasProxy: false }]);
  });

  it("surfaces a failed reconnect instead of returning a disconnected client", async () => {
    await initClient(12345, "hash", "");
    const client = getClient() as any;
    client.connected = false;
    failWss = true;

    await expect(ensureConnected()).rejects.toThrow(/WebSocket connect failed/);
    expect(isClientConnected()).toBe(false);
  });

  it("proactively moves off slow WSS only when native route is materially faster", async () => {
    await initClient(12345, "hash", "");
    const staleClient = getClient() as any;
    discoveredRoute = {
      enabled: true, proxyType: "direct", host: "", port: 443,
      secret: "", username: "", password: "",
    };

    const switched = await (await import("../client")).maybeOptimizeActiveTransport(2_000);

    expect(switched).toBe(true);
    expect(connectAttempts).toHaveLength(2);
    expect(connectAttempts[0].useWSS).toBe(true);
    expect(connectAttempts[1].useWSS).toBe(false);
    expect(getClient()).not.toBe(staleClient);
  });

  it("keeps WSS when native route is not materially faster", async () => {
    await initClient(12345, "hash", "");
    discoveredRoute = {
      enabled: true, proxyType: "direct", host: "", port: 443,
      secret: "", username: "", password: "",
    };
    discoveredRouteLatencyMs = 1_750;

    const switched = await (await import("../client")).maybeOptimizeActiveTransport(2_000);

    expect(switched).toBe(false);
    expect(connectAttempts).toHaveLength(1);
    expect(getClient().connected).toBe(true);
  });

  it("switches from failed direct WSS to the verified native route during recovery", async () => {
    await initClient(12345, "hash", "");
    const staleClient = getClient() as any;
    staleClient.simulateDeadTransport();
    discoveredRoute = {
      enabled: true,
      proxyType: "direct",
      host: "",
      port: 443,
      secret: "",
      username: "",
      password: "",
    };

    const replacement = await reconnectAfterTransportError();

    expect(replacement).not.toBe(staleClient);
    expect(replacement.connected).toBe(true);
    expect(connectAttempts).toHaveLength(2);
    expect(connectAttempts[0].useWSS).toBe(true);
    expect(connectAttempts[1].useWSS).toBe(false);
    expect(connectAttempts[1].hasSocket).toBe(true);
  });

  it("retries failed RPCs through one replacement client when connected is true but the socket is dead", async () => {
    await initClient(12345, "hash", "");
    const staleClient = getClient() as any;
    expect(staleClient.connected).toBe(true);
    staleClient.simulateDeadTransport();

    const [first, second] = await Promise.all([
      withTelegramRetry(
        () => getClient().invoke(new Api.help.GetConfig()),
        "parallel upload part A",
        2
      ),
      withTelegramRetry(
        () => getClient().invoke(new Api.help.GetConfig()),
        "parallel upload part B",
        2
      ),
    ]);

    expect(first).toBe("ok");
    expect(second).toBe("ok");
    expect(getClient()).not.toBe(staleClient);
    expect(staleClient.connected).toBe(false);
    // One initial connection plus exactly one shared reconstruction.
    expect(connectAttempts).toHaveLength(2);
    expect(isClientConnected()).toBe(true);
  });

  it("waits for the replacement client during transport recovery instead of exposing an uninitialized gap", async () => {
    await initClient(12345, "hash", "");
    const staleClient = getClient() as any;
    staleClient.simulateDeadTransport();

    let releaseConnect!: () => void;
    blockedConnectGate = new Promise<void>((resolve) => {
      releaseConnect = resolve;
    });
    const connectStarted = new Promise<void>((resolve) => {
      connectStartedCallback = resolve;
    });
    holdNextConnect = true;

    const recovery = reconnectAfterTransportError();
    await connectStarted;

    let readySettled = false;
    const readyPromise = getReadyClient().then((client) => {
      readySettled = true;
      return client;
    });
    await Promise.resolve();
    await Promise.resolve();
    expect(readySettled).toBe(false);

    releaseConnect();
    const replacement = await recovery;
    expect(await readyPromise).toBe(replacement);
    expect(replacement).not.toBe(staleClient);
    expect(replacement.connected).toBe(true);
  });

  it("rebuilds the Telegram transport when the stale socket never finishes disconnecting", async () => {
    await initClient(12345, "hash", "");
    const staleClient = getClient() as any;
    staleClient.simulateDeadTransport();
    hangDisconnect = true;
    vi.useFakeTimers();

    try {
      const recovery = reconnectAfterTransportError();
      await vi.advanceTimersByTimeAsync(1_500);
      const replacement = await recovery;

      expect(replacement).not.toBe(staleClient);
      expect(replacement.connected).toBe(true);
      expect(connectAttempts).toHaveLength(2);
      expect(getClient()).toBe(replacement);
    } finally {
      hangDisconnect = false;
      vi.useRealTimers();
    }
  });

  it("does not resurrect a Telegram client when logout races with transport recovery", async () => {
    await initClient(12345, "hash", "");

    let announceConnectStarted!: () => void;
    const connectStarted = new Promise<void>((resolve) => {
      announceConnectStarted = resolve;
    });
    let releaseConnect!: () => void;
    blockedConnectGate = new Promise<void>((resolve) => {
      releaseConnect = resolve;
    });
    connectStartedCallback = announceConnectStarted;
    holdNextConnect = true;

    const recovery = reconnectAfterTransportError();
    await connectStarted;
    await disconnectClient();
    releaseConnect();

    await expect(recovery).rejects.toThrow(/superseded by a newer session lifecycle/);
    expect(isClientConnected()).toBe(false);
    expect(() => getClient()).toThrow(/not initialized/);
  });

  it("falls back automatically to Direct Native TCP when WSS is blocked", async () => {
    failWss = true;
    discoveredRoute = {
      enabled: true,
      proxyType: "direct",
      host: "",
      port: 443,
      secret: "",
      username: "",
      password: "",
    };

    await initClient(12345, "hash", "");
    expect(isClientConnected()).toBe(true);
    expect(connectAttempts).toEqual([
      { useWSS: true, hasSocket: false, hasProxy: false },
      { useWSS: false, hasSocket: true, hasProxy: false },
    ]);

    // Subsequent init reuses cached working route immediately instead of re-failing WSS
    await initClient(12345, "hash", "", true);
    expect(connectAttempts[2]).toEqual({ useWSS: false, hasSocket: true, hasProxy: false });
  });

  it("falls back automatically to OS-discovered SOCKS5 when direct transports fail", async () => {
    failWss = true;
    discoveredRoute = {
      enabled: true,
      proxyType: "socks5",
      host: "127.0.0.1",
      port: 7891,
      secret: "",
      username: "",
      password: "",
    };

    await initClient(12345, "hash", "");
    expect(isClientConnected()).toBe(true);
    expect(connectAttempts).toHaveLength(2);
    expect(connectAttempts[1]).toEqual({ useWSS: false, hasSocket: true, hasProxy: false });
  });

  it("falls back to direct WSS if a previously saved proxy stops working", async () => {
    savedProxy = {
      enabled: true,
      proxyType: "socks5",
      host: "127.0.0.1",
      port: 9999,
      secret: "",
      username: "",
      password: "",
    };
    failDirectTcp = true; // simulate dead saved proxy socket failure
    discoveredRoute = null;

    await initClient(12345, "hash", "");
    expect(isClientConnected()).toBe(true);
    expect(connectAttempts).toEqual([
      { useWSS: false, hasSocket: true, hasProxy: false },
      { useWSS: true, hasSocket: false, hasProxy: false },
    ]);
  });

  it("invalidates cached direct route when saving MTProxy settings and restores direct on clear", async () => {
    await initClient(12345, "hash", "");
    expect(connectAttempts[0]).toEqual({ useWSS: true, hasSocket: false, hasProxy: false });

    await saveProxySettings({
      enabled: true,
      proxyType: "mtproxy",
      host: "1.2.3.4",
      port: 443,
      secret: "0123456789abcdef0123456789abcdef",
      username: "",
      password: "",
    });

    await initClient(12345, "hash", "");
    expect(connectAttempts[1]).toEqual({ useWSS: false, hasSocket: true, hasProxy: true });

    await clearProxySettings();
    await initClient(12345, "hash", "");
    expect(connectAttempts[2]).toEqual({ useWSS: true, hasSocket: false, hasProxy: false });
  });
});
