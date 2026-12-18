// Copyright 2026 Brainwires. MIT OR Apache-2.0.
// MV3 Service Worker: manages Native Messaging host lifecycle, Dev WS override,
// per-origin enablement state, emerald "RTCI" tab badges, and popup RPCs.

const NATIVE_HOST_NAME = "dev.rtci.bridge";
const DEFAULT_DEV_WS_URL = "ws://127.0.0.1:9477/ws";
const DEFAULT_DEV_TOKEN = "dev-token";

let nativePort = null;
let nativeState = {
  connected: false,
  wsUrl: null,
  token: null,
  version: null,
  engine: "rtci",
  error: null,
};
let nativeReadyPromise = null;
let nativeReadyResolve = null;

function originFromUrl(url) {
  if (!url) return null;
  try {
    const parsed = new URL(url);
    if (parsed.protocol === "file:") return "file://";
    if (parsed.protocol === "http:" || parsed.protocol === "https:") {
      return parsed.origin;
    }
    return null;
  } catch {
    return null;
  }
}

async function loadSettings() {
  const raw = await chrome.storage.local.get({
    globalEnabled: false,
    enabledOrigins: {},
    bridgeMode: "native",
    devWsUrl: DEFAULT_DEV_WS_URL,
    devToken: DEFAULT_DEV_TOKEN,
  });
  return raw;
}

function isOriginEnabled(settings, origin) {
  if (!origin) return false;
  if (Object.prototype.hasOwnProperty.call(settings.enabledOrigins, origin)) {
    return Boolean(settings.enabledOrigins[origin]);
  }
  return Boolean(settings.globalEnabled);
}

function disconnectNative() {
  if (nativePort) {
    try {
      nativePort.disconnect();
    } catch {
      // ignore
    }
    nativePort = null;
  }
  nativeState = {
    connected: false,
    wsUrl: null,
    token: null,
    version: null,
    engine: "rtci",
    error: null,
  };
  nativeReadyPromise = null;
  nativeReadyResolve = null;
}

function ensureNativeConnected() {
  if (nativeState.connected && nativeState.wsUrl && nativePort) {
    return Promise.resolve({ ...nativeState });
  }
  if (nativeReadyPromise) {
    return nativeReadyPromise;
  }

  nativeReadyPromise = new Promise((resolve) => {
    let settled = false;
    const finish = (state) => {
      if (settled) return;
      settled = true;
      nativeReadyResolve = null;
      if (!state.connected) {
        nativeReadyPromise = null;
      }
      resolve({ ...state });
    };
    nativeReadyResolve = finish;

    const timer = setTimeout(() => {
      nativeState.error = nativeState.error || "Timed out waiting for native host handshake";
      finish(nativeState);
    }, 3000);

    try {
      const port = chrome.runtime.connectNative(NATIVE_HOST_NAME);
      nativePort = port;
      nativeState.error = null;

      port.onMessage.addListener((msg) => {
        if (!msg || typeof msg !== "object") return;
        if (msg.type === "ready" || msg.type === "pong") {
          clearTimeout(timer);
          nativeState = {
            connected: true,
            wsUrl: msg.wsUrl || null,
            token: msg.token || null,
            version: msg.version || null,
            engine: msg.engine || "rtci",
            error: null,
          };
          finish(nativeState);
        }
      });

      port.onDisconnect.addListener(() => {
        clearTimeout(timer);
        const err = chrome.runtime.lastError
          ? chrome.runtime.lastError.message
          : "Native host disconnected";
        nativePort = null;
        nativeState = {
          connected: false,
          wsUrl: null,
          token: null,
          version: null,
          engine: "rtci",
          error: err,
        };
        nativeReadyPromise = null;
        finish(nativeState);
      });
    } catch (e) {
      clearTimeout(timer);
      nativeState = {
        connected: false,
        wsUrl: null,
        token: null,
        version: null,
        engine: "rtci",
        error: String(e && e.message ? e.message : e),
      };
      nativeReadyPromise = null;
      finish(nativeState);
    }
  });

  return nativeReadyPromise;
}

async function resolveBridgeConfig(settings) {
  if (settings.bridgeMode === "dev") {
    const wsUrl = (settings.devWsUrl || DEFAULT_DEV_WS_URL).trim();
    const token = (settings.devToken || "").trim();
    return {
      mode: "dev",
      wsUrl,
      token,
      connected: Boolean(wsUrl),
      version: "dev",
      engine: "rtci",
      error: wsUrl ? null : "Dev WebSocket URL is empty",
    };
  }

  const native = await ensureNativeConnected();
  return {
    mode: "native",
    wsUrl: native.wsUrl,
    token: native.token,
    connected: native.connected,
    version: native.version,
    engine: native.engine,
    error: native.error,
  };
}

async function updateTabBadge(tabId, url) {
  if (typeof tabId !== "number" || tabId < 0) return;
  const origin = originFromUrl(url);
  const settings = await loadSettings();
  const active = isOriginEnabled(settings, origin);
  try {
    if (active) {
      await chrome.action.setBadgeText({ tabId, text: "RTCI" });
      await chrome.action.setBadgeBackgroundColor({ tabId, color: "#10b981" });
      if (chrome.action.setBadgeTextColor) {
        await chrome.action.setBadgeTextColor({ tabId, color: "#031510" });
      }
    } else {
      await chrome.action.setBadgeText({ tabId, text: "" });
    }
  } catch {
    // Tab may have closed mid-update.
  }
}

async function refreshAllTabBadges() {
  try {
    const tabs = await chrome.tabs.query({});
    await Promise.all(tabs.map((t) => updateTabBadge(t.id, t.url)));
  } catch {
    // ignore
  }
}

chrome.tabs.onUpdated.addListener((tabId, changeInfo, tab) => {
  if (changeInfo.url || changeInfo.status === "loading") {
    updateTabBadge(tabId, changeInfo.url || tab.url);
  }
});

chrome.tabs.onActivated.addListener(async ({ tabId }) => {
  try {
    const tab = await chrome.tabs.get(tabId);
    updateTabBadge(tabId, tab.url);
  } catch {
    // ignore
  }
});

function queryLivePeers(wsUrl, token) {
  return new Promise((resolve) => {
    if (!wsUrl) {
      resolve({ ok: false, peers: [], error: "Bridge not connected" });
      return;
    }
    let finished = false;
    const done = (result) => {
      if (finished) return;
      finished = true;
      clearTimeout(timer);
      try {
        ws.close();
      } catch {
        // ignore
      }
      resolve(result);
    };

    const sep = wsUrl.includes("?") ? "&" : "?";
    const fullUrl = token
      ? `${wsUrl}${sep}token=${encodeURIComponent(token)}&origin=chrome-extension-popup`
      : wsUrl;

    let ws;
    try {
      ws = new WebSocket(fullUrl);
    } catch (e) {
      resolve({ ok: false, peers: [], error: String(e) });
      return;
    }

    const timer = setTimeout(() => {
      done({ ok: false, peers: [], error: "Bridge WebSocket timeout" });
    }, 2500);

    ws.onopen = () => {
      ws.send(JSON.stringify({ reqId: 1, type: "listPeers" }));
    };

    ws.onmessage = (ev) => {
      if (typeof ev.data !== "string") return;
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "response" && msg.reqId === 1) {
          if (msg.ok) {
            done({ ok: true, peers: msg.result?.peers || [], error: null });
          } else {
            done({
              ok: false,
              peers: [],
              error: msg.error?.message || "listPeers failed",
            });
          }
        }
      } catch {
        // ignore
      }
    };

    ws.onerror = () => {
      done({ ok: false, peers: [], error: `Cannot reach ${wsUrl}` });
    };

    ws.onclose = () => {
      if (!finished) {
        done({ ok: false, peers: [], error: "Bridge connection closed" });
      }
    };
  });
}

chrome.runtime.onMessage.addListener((message, sender, sendResponse) => {
  if (!message || typeof message !== "object") return false;

  (async () => {
    try {
      switch (message.type) {
        case "getOriginConfig": {
          const settings = await loadSettings();
          const origin =
            message.origin || originFromUrl(sender.tab?.url) || null;
          const enabled = isOriginEnabled(settings, origin);
          if (sender.tab?.id != null) {
            updateTabBadge(sender.tab.id, sender.tab.url);
          }
          if (!enabled) {
            sendResponse({
              enabled: false,
              origin,
              tabId: sender.tab?.id ?? null,
              bridge: null,
            });
            return;
          }
          const bridge = await resolveBridgeConfig(settings);
          sendResponse({
            enabled: true,
            origin,
            tabId: sender.tab?.id ?? null,
            bridge,
          });
          return;
        }

        case "getStatus": {
          const settings = await loadSettings();
          const origin = message.origin || null;
          const originEnabled = isOriginEnabled(settings, origin);
          const bridge = await resolveBridgeConfig(settings);
          sendResponse({
            origin,
            originEnabled,
            globalEnabled: Boolean(settings.globalEnabled),
            bridgeMode: settings.bridgeMode,
            devWsUrl: settings.devWsUrl,
            devToken: settings.devToken,
            bridge,
          });
          return;
        }

        case "toggleOrigin": {
          const settings = await loadSettings();
          const origin = message.origin;
          if (origin) {
            settings.enabledOrigins[origin] = Boolean(message.enabled);
            await chrome.storage.local.set({
              enabledOrigins: settings.enabledOrigins,
            });
          }
          await refreshAllTabBadges();
          sendResponse({ ok: true, enabled: Boolean(message.enabled) });
          return;
        }

        case "setGlobalEnabled": {
          await chrome.storage.local.set({
            globalEnabled: Boolean(message.enabled),
          });
          await refreshAllTabBadges();
          sendResponse({ ok: true });
          return;
        }

        case "setBridgeConfig": {
          const mode = message.bridgeMode === "dev" ? "dev" : "native";
          await chrome.storage.local.set({
            bridgeMode: mode,
            devWsUrl: (message.devWsUrl || DEFAULT_DEV_WS_URL).trim(),
            devToken: (message.devToken || "").trim(),
          });
          if (mode === "native") {
            disconnectNative();
          }
          const settings = await loadSettings();
          const bridge = await resolveBridgeConfig(settings);
          sendResponse({ ok: true, bridge });
          return;
        }

        case "reconnectNative": {
          disconnectNative();
          const settings = await loadSettings();
          const bridge = await resolveBridgeConfig(settings);
          sendResponse({ ok: true, bridge });
          return;
        }

        case "getLivePeers": {
          const settings = await loadSettings();
          const bridge = await resolveBridgeConfig(settings);
          if (!bridge.wsUrl) {
            sendResponse({
              ok: false,
              peers: [],
              bridge,
              error: bridge.error || "Bridge not connected",
            });
            return;
          }
          const res = await queryLivePeers(bridge.wsUrl, bridge.token);
          sendResponse({
            ...res,
            bridge: {
              ...bridge,
              connected: res.ok,
              error: res.ok ? null : res.error || bridge.error,
            },
          });
          return;
        }

        case "reloadTab": {
          if (typeof message.tabId === "number") {
            await chrome.tabs.reload(message.tabId);
          }
          sendResponse({ ok: true });
          return;
        }

        default:
          sendResponse({ ok: false, error: `Unknown message type: ${message.type}` });
      }
    } catch (e) {
      sendResponse({
        ok: false,
        error: String(e && e.message ? e.message : e),
      });
    }
  })();

  return true;
});
