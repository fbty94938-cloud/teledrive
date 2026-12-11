import { Api, TelegramClient } from "telegram";
import { ConnectionTCPObfuscated } from "telegram/network";
import { logger } from "@/lib/logger";
import { StringSession } from "telegram/sessions";
import { getPlatform } from "../platform";
import { APP_VERSION } from "./config";
import {
  discoverTelegramRoute,
  getProxySettings,
  isProxySupported,
  normalizeMtproxySecretForGramJs,
  normalizeStringSessionTransport,
  resolveTelegramDcEndpoint,
  subscribeProxySettings,
  testProxyConnection,
  validateProxySettings,
  type ProxySettings,
} from "./proxy";
import { createTauriProxySocketClass } from "./proxySocket";

let clientInstance: TelegramClient | null = null;
let isConnectedStatus = false;
let activeApiId: number | null = null;
let activeApiHash: string | null = null;
let activeSessionString: string | null = null;
let activeRouteSignature: string | null = null;
/** Remembers the last working native route in this session so subsequent connects avoid probing delay. */
let sessionPreferredRoute: ProxySettings | null | undefined = undefined;
/** Shared transport rebuild so parallel upload-part failures don't race client replacement. */
let transportRecoveryInFlight: Promise<TelegramClient> | null = null;
let routeOptimizationInFlight: Promise<boolean> | null = null;
let lastRouteOptimizationAt = 0;
/** Invalidates reconnects that finish after logout, reset, or a newer login. */
let clientLifecycleEpoch = 0;
/** Current async init/reconnect barrier for requests that arrive during client replacement. */
let clientInitializationInFlight: Promise<void> | null = null;

/** A dead Telegram socket must never block transport replacement or logout. */
export const CLIENT_DISCONNECT_TIMEOUT_MS = 1_500;
export const CLIENT_CONNECT_TIMEOUT_MS = 15_000;

async function disconnectClientBounded(
  client: TelegramClient,
  label: string,
): Promise<void> {
  let timeout: ReturnType<typeof setTimeout> | undefined;
  let timedOut = false;
  const closing = Promise.resolve()
    .then(() => client.disconnect())
    .then(() => undefined)
    .catch((err) => {
      logger.warn(`[TelegramClient] ${label} disconnect failed:`, err);
    });

  await Promise.race([
    closing,
    new Promise<void>((resolve) => {
      timeout = setTimeout(() => {
        timedOut = true;
        resolve();
      }, CLIENT_DISCONNECT_TIMEOUT_MS);
    }),
  ]);
  if (timeout !== undefined) clearTimeout(timeout);
  if (timedOut) {
    logger.warn(
      `[TelegramClient] ${label} disconnect exceeded ${CLIENT_DISCONNECT_TIMEOUT_MS}ms; continuing recovery.`,
    );
  }
}

async function connectClientBounded(
  client: TelegramClient,
  label: string,
): Promise<void> {
  let timeout: ReturnType<typeof setTimeout> | undefined;
  let timedOut = false;
  const connecting = Promise.resolve().then(() => client.connect());

  // A connect implementation may settle after our deadline. Close that late
  // socket too, so it cannot linger beside the replacement transport.
  void connecting.then(
    () => {
      if (timedOut) void disconnectClientBounded(client, `late ${label}`);
    },
    () => undefined,
  );

  try {
    await Promise.race([
      connecting,
      new Promise<never>((_, reject) => {
        timeout = setTimeout(() => {
          timedOut = true;
          reject(new Error(`${label} timed out after ${CLIENT_CONNECT_TIMEOUT_MS}ms`));
        }, CLIENT_CONNECT_TIMEOUT_MS);
      }),
    ]);
  } catch (err) {
    await disconnectClientBounded(client, `${label} failure`);
    throw err;
  } finally {
    if (timeout !== undefined) clearTimeout(timeout);
  }
}

subscribeProxySettings(() => {
  sessionPreferredRoute = undefined;
});

function routeSignature(route: ProxySettings | null): string {
  return route ? JSON.stringify(route) : "wss-direct";
}

async function resolveInitialRoute(): Promise<ProxySettings | null> {
  if (!isProxySupported()) {
    return null;
  }
  if (sessionPreferredRoute !== undefined) {
    return sessionPreferredRoute;
  }
  try {
    const settings = await getProxySettings();
    if (!settings.enabled) {
      return null;
    }
    const validationError = validateProxySettings(settings);
    if (validationError) {
      logger.warn("Ignoring invalid enabled proxy settings:", validationError);
      return null;
    }
    return settings;
  } catch (err) {
    logger.warn("Failed to load proxy settings; using direct connection:", err);
    return null;
  }
}

/**
 * Instantiates and connects a `TelegramClient` over either standard WSS (`route === null`)
 * or a native Rust socket route (`Direct` raw MTProto TCP, `MTProxy`, `SOCKS5`, or `HTTP`).
 */
async function connectWithRoute(
  apiId: number,
  apiHash: string,
  sessionString: string,
  route: ProxySettings | null,
  fastAttempt: boolean = false
): Promise<TelegramClient> {
  const stringSession = new StringSession(sessionString);
  const useNativeTcp = route !== null;
  normalizeStringSessionTransport(stringSession, useNativeTcp);

  const platform = getPlatform();
  const deviceModel =
    platform === "android"
      ? "TeleDrive Android"
      : platform === "ios"
      ? "TeleDrive iOS"
      : "TeleDrive Desktop";

  const clientParams: Record<string, any> = {
    connectionRetries: useNativeTcp || fastAttempt ? 2 : 5,
    retryDelay: useNativeTcp || fastAttempt ? 500 : 1000,
    useWSS: !useNativeTcp,
    deviceModel,
    systemVersion: "1.0.0",
    appVersion: APP_VERSION,
    langCode: "en",
    systemLangCode: "en",
  };

  if (route) {
    clientParams.networkSocket = createTauriProxySocketClass(route);
    if (route.proxyType === "mtproxy") {
      clientParams.proxy = {
        ip: route.host,
        port: route.port,
        secret: normalizeMtproxySecretForGramJs(route.secret),
        MTProxy: true,
      };
    } else {
      clientParams.connection = ConnectionTCPObfuscated;
    }
  }

  const client = new TelegramClient(stringSession, apiId, apiHash, clientParams);

  if (useNativeTcp) {
    // Route DC lookups and exported upload/download DCs to raw IPv4 endpoints over TCP
    (client as any).getDC = async (dcId: number) => {
      if (!(client as any)._config) {
        try {
          (client as any)._config = await client.invoke(new Api.help.GetConfig());
        } catch {
          // Fall back to canonical production DC map when initial config is unavailable
        }
      }
      return resolveTelegramDcEndpoint(
        dcId,
        (client as any)._config?.dcOptions,
        Boolean((client as any)._useIPV6)
      );
    };
  }

  client.setLogLevel("warn" as any);

  await connectClientBounded(client, "Telegram transport connection");
  return client;
}

async function initClientInner(
  apiId: number,
  apiHash: string,
  sessionString: string = "",
  forceNew: boolean = false,
  expectedLifecycleEpoch?: number
): Promise<void> {
  if (expectedLifecycleEpoch !== undefined && expectedLifecycleEpoch !== clientLifecycleEpoch) {
    throw new Error("Telegram client initialization superseded by a newer session lifecycle");
  }
  const lifecycleEpoch = expectedLifecycleEpoch ?? ++clientLifecycleEpoch;
  // A new explicit login supersedes any recovery started for the previous session.
  if (expectedLifecycleEpoch === undefined) {
    transportRecoveryInFlight = null;
  }
  const assertCurrentLifecycle = () => {
    if (lifecycleEpoch !== clientLifecycleEpoch) {
      throw new Error("Telegram client initialization superseded by a newer session lifecycle");
    }
  };

  const initialRoute = await resolveInitialRoute();
  assertCurrentLifecycle();
  const initialSig = routeSignature(initialRoute);

  // If already instantiated with the SAME credentials, session, route, and no force-new requested, reuse or reconnect
  if (
    !forceNew &&
    clientInstance &&
    activeApiId === apiId &&
    activeApiHash === apiHash &&
    activeSessionString === sessionString &&
    activeRouteSignature === initialSig
  ) {
    if (!clientInstance.connected) {
      try {
        await connectClientBounded(clientInstance, "existing Telegram client connection");
        assertCurrentLifecycle();
        isConnectedStatus = true;
      } catch (err) {
        logger.warn("Reconnection failed, creating fresh client with automatic fallback:", err);
      }
    }
    if (isConnectedStatus && clientInstance?.connected) {
      return;
    }
  }

  // Detach the stale client before closing it. A half-dead socket can leave
  // disconnect() pending forever; recovery must still be able to install a
  // fresh client while the old transport is being abandoned.
  if (clientInstance) {
    const staleClient = clientInstance;
    clientInstance = null;
    isConnectedStatus = false;
    activeApiId = null;
    activeApiHash = null;
    activeSessionString = null;
    activeRouteSignature = null;
    await disconnectClientBounded(staleClient, "replaced Telegram client");
    assertCurrentLifecycle();
  }

  const nativeFallbackAvailable = isProxySupported();
  let connectedClient: TelegramClient | null = null;
  let usedRoute: ProxySettings | null = initialRoute;
  let primaryError: unknown;

  try {
    connectedClient = await connectWithRoute(
      apiId,
      apiHash,
      sessionString,
      initialRoute,
      nativeFallbackAvailable
    );
  } catch (err) {
    primaryError = err;
    if (!nativeFallbackAvailable) {
      throw err;
    }

    logger.warn(
      `Primary Telegram transport (${initialSig}) failed; probing fallback routes automatically:`,
      err
    );

    // 1. Discover any reachable native route in Rust (saved proxy -> Direct TCP -> OS SOCKS5 -> OS HTTP)
    const discovered = await discoverTelegramRoute();
    assertCurrentLifecycle();
    if (discovered && routeSignature(discovered) !== initialSig) {
      try {
        connectedClient = await connectWithRoute(apiId, apiHash, sessionString, discovered, true);
        usedRoute = discovered;
        logger.info(`Connected seamlessly via fallback route: ${discovered.proxyType}`);
      } catch (fallbackErr) {
        logger.warn(`Discovered fallback route (${discovered.proxyType}) failed to connect:`, fallbackErr);
      }
    }

    // 2. If primary wasn't WSS direct (e.g. cached proxy went offline on a new Wi-Fi), also try WSS direct
    if (!connectedClient && initialRoute !== null) {
      try {
        connectedClient = await connectWithRoute(apiId, apiHash, sessionString, null, true);
        usedRoute = null;
        logger.info("Connected seamlessly via direct WSS fallback.");
      } catch (wssErr) {
        logger.warn("Direct WSS fallback also failed:", wssErr);
      }
    }

    if (!connectedClient) {
      // Clear stale cached route so next attempt starts fresh, then surface error to caller/restoreSession
      sessionPreferredRoute = undefined;
      throw primaryError;
    }
  }

  if (nativeFallbackAvailable) {
    sessionPreferredRoute = usedRoute;
  }

  if (lifecycleEpoch !== clientLifecycleEpoch) {
    if (connectedClient) {
      await disconnectClientBounded(connectedClient, "superseded Telegram client");
    }
    throw new Error("Telegram client initialization superseded by a newer session lifecycle");
  }

  clientInstance = connectedClient;
  isConnectedStatus = true;
  activeApiId = apiId;
  activeApiHash = apiHash;
  activeSessionString = sessionString;
  activeRouteSignature = routeSignature(usedRoute);
}


/**
 * Public initializer that exposes its in-flight lifecycle to request paths.
 * Telegram calls arriving while the transport is being replaced must wait
 * for this promise instead of observing the brief no-client transition.
 */
export function initClient(
  apiId: number,
  apiHash: string,
  sessionString: string = "",
  forceNew: boolean = false,
  expectedLifecycleEpoch?: number
): Promise<void> {
  const pending = initClientInner(
    apiId,
    apiHash,
    sessionString,
    forceNew,
    expectedLifecycleEpoch
  );
  clientInitializationInFlight = pending;
  void pending.then(
    () => {
      if (clientInitializationInFlight === pending) clientInitializationInFlight = null;
    },
    () => {
      if (clientInitializationInFlight === pending) clientInitializationInFlight = null;
    }
  );
  return pending;
}

/**
 * Rebuilds and reconnects the active `TelegramClient` in place (e.g. after network/Wi-Fi changes)
 * while preserving the current API credentials and session authKey.
 */
export async function reconnectActiveClient(
  fallbackCredentials?: { apiId: number; apiHash: string; sessionString?: string },
  expectedLifecycleEpoch: number = clientLifecycleEpoch
): Promise<boolean> {
  if (expectedLifecycleEpoch !== clientLifecycleEpoch) {
    throw new Error("Telegram reconnect superseded by a newer session lifecycle");
  }
  const apiId = activeApiId ?? fallbackCredentials?.apiId ?? null;
  const apiHash = activeApiHash ?? fallbackCredentials?.apiHash ?? null;
  if (!apiId || !apiHash) {
    return false;
  }
  const savedSession =
    (typeof clientInstance?.session?.save === "function"
      ? (clientInstance.session.save() as unknown as string)
      : null) ||
    activeSessionString ||
    fallbackCredentials?.sessionString ||
    "";

  await initClient(apiId, apiHash, savedSession, true, expectedLifecycleEpoch);
  return true;
}

export function getClient(): TelegramClient {
  if (!clientInstance) {
    throw new Error("TelegramClient not initialized. Call initClient first.");
  }
  return clientInstance;
}


/**
 * Async request accessor for operations that may overlap login restoration or
 * transport recovery. Unlike getClient(), it waits for the in-flight init /
 * recovery before exposing the connected replacement instance.
 */
export async function getReadyClient(): Promise<TelegramClient> {
  const recovery = routeOptimizationInFlight ?? transportRecoveryInFlight;
  if (recovery) {
    await recovery;
  }

  const initialization = clientInitializationInFlight;
  if (initialization) {
    await initialization;
  }

  const current = clientInstance;
  if (!current) {
    throw new Error("TelegramClient not initialized. Call initClient first.");
  }
  if (!current.connected) {
    return ensureConnected();
  }
  return current;
}

/**
 * Ensures the client instance is connected. If the connection was dropped or the network changed,
 * attempts to reconnect — falling back across transports automatically if direct reconnect fails.
 */
/**
 * Rebuild the active Telegram transport after an RPC-level network failure.
 *
 * GramJS can leave client.connected === true after Wi-Fi drops while its
 * underlying socket is unusable. ensureConnected() cannot detect that case.
 * This path deliberately creates a fresh client from the current session and
 * shares one in-flight rebuild across concurrent upload-part failures.
 */
/**
 * Move away from a slow-but-not-dead automatic WSS route.
 *
 * The caller supplies measured Telegram RPC latency (excluding local queue
 * wait). We only switch when a real MTProto probe proves a native route is
 * at least 250ms and 35% faster. Explicit proxy settings are never overridden;
 * optimization is rate-limited to avoid transport flapping.
 */
export async function maybeOptimizeActiveTransport(
  observedLatencyMs: number,
): Promise<boolean> {
  const MIN_OBSERVED_LATENCY_MS = 900;
  const MIN_IMPROVEMENT_MS = 250;
  const MIN_IMPROVEMENT_RATIO = 0.65;
  const ROUTE_OPTIMIZATION_COOLDOWN_MS = 120_000;

  if (
    !Number.isFinite(observedLatencyMs) ||
    observedLatencyMs < MIN_OBSERVED_LATENCY_MS ||
    !isProxySupported() ||
    activeRouteSignature !== "wss-direct" ||
    !clientInstance?.connected ||
    transportRecoveryInFlight
  ) return false;

  if (routeOptimizationInFlight) return routeOptimizationInFlight;
  if (Date.now() - lastRouteOptimizationAt < ROUTE_OPTIMIZATION_COOLDOWN_MS) return false;

  const optimizationEpoch = clientLifecycleEpoch;
  lastRouteOptimizationAt = Date.now();
  const optimization = (async () => {
    try {
      const configuredProxy = await getProxySettings();
      if (configuredProxy.enabled) return false;
      if (
        optimizationEpoch !== clientLifecycleEpoch ||
        activeRouteSignature !== "wss-direct" ||
        !clientInstance?.connected ||
        transportRecoveryInFlight
      ) return false;

      const candidate = await discoverTelegramRoute();
      if (!candidate || routeSignature(candidate) === activeRouteSignature) return false;

      const measured = await testProxyConnection(candidate);
      if (
        !measured.ok ||
        measured.latencyMs >= observedLatencyMs * MIN_IMPROVEMENT_RATIO ||
        observedLatencyMs - measured.latencyMs < MIN_IMPROVEMENT_MS
      ) {
        logger.info(
          `[TelegramClient] Keeping WSS route: native candidate latency ${measured.latencyMs}ms did not materially beat observed ${observedLatencyMs}ms.`,
        );
        return false;
      }

      if (
        optimizationEpoch !== clientLifecycleEpoch ||
        activeRouteSignature !== "wss-direct" ||
        transportRecoveryInFlight
      ) return false;

      sessionPreferredRoute = candidate;
      const switched = await reconnectActiveClient(undefined, optimizationEpoch);
      if (!switched || !clientInstance?.connected) return false;
      logger.warn(
        `[TelegramClient] Switched from slow WSS (${observedLatencyMs}ms) to faster ${candidate.proxyType} route (${measured.latencyMs}ms).`,
      );
      return true;
    } catch (err) {
      logger.warn("[TelegramClient] Adaptive route optimization failed; retaining current connection:", err);
      return false;
    }
  })();

  routeOptimizationInFlight = optimization;
  try {
    return await optimization;
  } finally {
    if (routeOptimizationInFlight === optimization) routeOptimizationInFlight = null;
  }
}

export async function reconnectAfterTransportError(): Promise<TelegramClient> {
  const recoveryEpoch = clientLifecycleEpoch;
  if (routeOptimizationInFlight) {
    try {
      await routeOptimizationInFlight;
      const active = clientInstance;
      if (active?.connected && recoveryEpoch === clientLifecycleEpoch) return active;
    } catch {
      // Continue with standard recovery if optimization did not complete.
    }
  }
  if (transportRecoveryInFlight) return transportRecoveryInFlight;

  const recovery = (async () => {
    if (recoveryEpoch !== clientLifecycleEpoch) {
      throw new Error("Telegram transport recovery superseded by a newer session lifecycle");
    }

    // A direct WSS connection can remain technically connected yet be
    // unreliable or throttled on some networks. On an RPC-level transport
    // failure, measure native routes with a real Telegram handshake and
    // prefer the fastest reachable route for the rebuild. Respect any
    // explicitly selected proxy/native route by only doing this from WSS.
    if (activeRouteSignature === "wss-direct" && isProxySupported()) {
      try {
        const fastestNativeRoute = await discoverTelegramRoute();
        if (fastestNativeRoute) {
          sessionPreferredRoute = fastestNativeRoute;
          logger.warn(
            `[TelegramClient] WSS transport failed; recovering over fastest verified native route: ${fastestNativeRoute.proxyType}`,
          );
        }
      } catch (routeProbeError) {
        logger.warn("[TelegramClient] Native route benchmark failed; retaining current route:", routeProbeError);
      }
    }

    const restored = await reconnectActiveClient(undefined, recoveryEpoch);
    if (recoveryEpoch !== clientLifecycleEpoch) {
      throw new Error("Telegram transport recovery superseded by a newer session lifecycle");
    }
    if (!restored) {
      throw new Error("Telegram transport recovery unavailable: no active session credentials");
    }
    const next = getClient();
    if (!next.connected) {
      throw new Error("Telegram transport recovery did not establish a connected client");
    }
    isConnectedStatus = true;
    logger.info("[TelegramClient] Rebuilt Telegram transport after a transient RPC failure.");
    return next;
  })();

  transportRecoveryInFlight = recovery;
  try {
    return await recovery;
  } finally {
    if (transportRecoveryInFlight === recovery) {
      transportRecoveryInFlight = null;
    }
  }
}

export async function ensureConnected(): Promise<TelegramClient> {
  const client = getClient();
  if (!client.connected) {
    try {
      await connectClientBounded(client, "Telegram reconnect");
      isConnectedStatus = true;
      return client;
    } catch (err) {
      logger.warn("[TelegramClient] Direct reconnection failed, trying route fallback:", err);
      sessionPreferredRoute = undefined;
      try {
        const restored = await reconnectActiveClient();
        if (!restored) {
          throw new Error("Telegram reconnect is unavailable: no active session credentials");
        }
        const replacement = getClient();
        if (!replacement.connected) {
          throw new Error("Telegram fallback reconnect returned a disconnected client");
        }
        return replacement;
      } catch (fallbackErr) {
        logger.warn("[TelegramClient] Fallback reconnection attempt failed:", fallbackErr);
        // Do not hide the actual failure. The caller can distinguish a
        // transient transport problem from revoked/invalid session errors.
        throw fallbackErr;
      }
    }
  }
  return client;
}

export async function disconnectClient(): Promise<void> {
  clientLifecycleEpoch += 1;
  transportRecoveryInFlight = null;
  routeOptimizationInFlight = null;
  clientInitializationInFlight = null;
  lastRouteOptimizationAt = 0;
  const client = clientInstance;
  clientInstance = null;
  isConnectedStatus = false;
  activeApiId = null;
  activeApiHash = null;
  activeSessionString = null;
  activeRouteSignature = null;
  if (client) {
    await disconnectClientBounded(client, "Telegram client");
  }
}

/** Alias used during logout to ensure the next initClient creates a fresh client */
export function resetClient(): void {
  clientLifecycleEpoch += 1;
  transportRecoveryInFlight = null;
  routeOptimizationInFlight = null;
  clientInitializationInFlight = null;
  lastRouteOptimizationAt = 0;
  clientInstance = null;
  isConnectedStatus = false;
  activeApiId = null;
  activeApiHash = null;
  activeSessionString = null;
  activeRouteSignature = null;
  sessionPreferredRoute = undefined;
}

export function isClientConnected(): boolean {
  return isConnectedStatus && clientInstance !== null;
}
