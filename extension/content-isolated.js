// Copyright 2026 Brainwires. MIT OR Apache-2.0.
// ISOLATED-world content script (document_start, all_frames):
// Checks whether the current origin has rtci enabled, connects to the native
// bridge WebSocket with the bearer token, and relays JSON control messages +
// zero-copy binary ArrayBuffer media frames to content-main.js over a private
// MessageChannel.

(() => {
  const SESSION_HINT_KEY = "__rtci_ext_enabled__";
  const HANDSHAKE_SOURCE = "rtci-ext-isolated";

  const currentOrigin =
    location.protocol === "file:" ? "file://" : location.origin;

  function setSessionHint(enabled) {
    try {
      if (enabled) {
        sessionStorage.setItem(SESSION_HINT_KEY, "1");
      } else {
        sessionStorage.removeItem(SESSION_HINT_KEY);
      }
    } catch {
      // Sandboxed iframe or opaque origin.
    }
  }

  let ws = null;
  let port = null;
  let bridgeUrl = null;
  let bridgeToken = null;
  let tabId = null;
  let outboundQueue = [];
  let reconnectTimer = null;
  let reconnectDelayMs = 300;
  let closed = false;

  function buildWsUrl() {
    if (!bridgeUrl) return null;
    const sep = bridgeUrl.includes("?") ? "&" : "?";
    const params = new URLSearchParams();
    if (bridgeToken) params.set("token", bridgeToken);
    if (currentOrigin) params.set("origin", currentOrigin);
    if (tabId != null) params.set("tabId", String(tabId));
    return `${bridgeUrl}${sep}${params.toString()}`;
  }

  function flushOutbound() {
    if (!ws || ws.readyState !== WebSocket.OPEN) return;
    while (outboundQueue.length > 0) {
      const item = outboundQueue.shift();
      try {
        ws.send(item);
      } catch {
        break;
      }
    }
  }

  function sendToBridge(item) {
    if (ws && ws.readyState === WebSocket.OPEN) {
      try {
        ws.send(item);
        return;
      } catch {
        // fall through to queue
      }
    }
    if (outboundQueue.length < 512) {
      outboundQueue.push(item);
    }
  }

  function connectBridge() {
    if (closed) return;
    const url = buildWsUrl();
    if (!url) {
      if (port) {
        port.postMessage({
          type: "bridgeStatus",
          connected: false,
          error: "Bridge WebSocket URL unavailable",
        });
      }
      return;
    }

    try {
      ws = new WebSocket(url);
      ws.binaryType = "arraybuffer";
    } catch (e) {
      if (port) {
        port.postMessage({
          type: "bridgeStatus",
          connected: false,
          error: String(e && e.message ? e.message : e),
        });
      }
      scheduleReconnect();
      return;
    }

    ws.onopen = () => {
      reconnectDelayMs = 300;
      if (port) {
        port.postMessage({ type: "bridgeStatus", connected: true, error: null });
      }
      flushOutbound();
    };

    ws.onmessage = (ev) => {
      if (!port) return;
      if (ev.data instanceof ArrayBuffer) {
        // Zero-copy transfer of encoded media frames to MAIN world.
        port.postMessage(ev.data, [ev.data]);
      } else if (typeof ev.data === "string") {
        try {
          const parsed = JSON.parse(ev.data);
          port.postMessage(parsed);
        } catch {
          // ignore malformed JSON
        }
      }
    };

    ws.onerror = () => {
      // onclose handles status & reconnect.
    };

    ws.onclose = () => {
      ws = null;
      if (port) {
        port.postMessage({
          type: "bridgeStatus",
          connected: false,
          error: "Disconnected from rtci bridge",
        });
      }
      scheduleReconnect();
    };
  }

  function scheduleReconnect() {
    if (closed || reconnectTimer) return;
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      reconnectDelayMs = Math.min(reconnectDelayMs * 2, 5000);
      chrome.runtime.sendMessage(
        { type: "getOriginConfig", origin: currentOrigin },
        (resp) => {
          if (chrome.runtime.lastError || !resp || !resp.enabled) return;
          if (resp.bridge && resp.bridge.wsUrl) {
            bridgeUrl = resp.bridge.wsUrl;
            bridgeToken = resp.bridge.token || "";
            connectBridge();
          }
        }
      );
    }, reconnectDelayMs);
  }

  function initRelay(config) {
    setSessionHint(true);
    tabId = config.tabId ?? null;
    bridgeUrl = config.bridge?.wsUrl || null;
    bridgeToken = config.bridge?.token || "";

    const channel = new MessageChannel();
    port = channel.port1;
    port.onmessage = (ev) => {
      const data = ev.data;
      if (data instanceof ArrayBuffer) {
        sendToBridge(data);
      } else if (data && typeof data === "object") {
        sendToBridge(JSON.stringify(data));
      }
    };
    port.start();

    window.postMessage(
      {
        source: HANDSHAKE_SOURCE,
        type: "init",
        enabled: true,
        origin: currentOrigin,
        tabId,
        bridgeMode: config.bridge?.mode || "native",
        bridgeError: config.bridge?.error || null,
      },
      "*",
      [channel.port2]
    );

    if (bridgeUrl) {
      connectBridge();
    } else if (config.bridge?.error) {
      port.postMessage({
        type: "bridgeStatus",
        connected: false,
        error: config.bridge.error,
      });
    }
  }

  window.addEventListener("pagehide", () => {
    closed = true;
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    if (ws) {
      try {
        ws.close();
      } catch {
        // ignore
      }
      ws = null;
    }
  });

  chrome.runtime.sendMessage(
    { type: "getOriginConfig", origin: currentOrigin },
    (response) => {
      if (chrome.runtime.lastError) {
        setSessionHint(false);
        window.postMessage(
          { source: HANDSHAKE_SOURCE, type: "init", enabled: false },
          "*"
        );
        return;
      }
      if (response && response.enabled) {
        initRelay(response);
      } else {
        setSessionHint(false);
        window.postMessage(
          { source: HANDSHAKE_SOURCE, type: "init", enabled: false },
          "*"
        );
      }
    }
  );
})();
