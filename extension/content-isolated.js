// Copyright 2026 Brainwires. MIT OR Apache-2.0.
// ISOLATED-world content script (document_start, all_frames):
// Checks whether the current origin has rtci enabled, connects to the native
// bridge WebSocket with the bearer token, and relays JSON control messages +
// zero-copy binary ArrayBuffer media frames to content-main.js over a private
// MessageChannel.

(() => {
  const SESSION_HINT_KEY = "__rtci_ext_enabled__";
  const HANDSHAKE_SOURCE = "rtci-ext-isolated";
  const MEDIA_MAGIC = 0x52; // 'R'
  const MEDIA_KIND_VIDEO = 1;
  const MEDIA_FLAG_KEYFRAME = 1;
  const WS_BUFFERED_AMOUNT_HIGH_WATER = 256 * 1024; // 256 KiB
  const WS_BUFFERED_AMOUNT_LOW_WATER = 128 * 1024;  // 128 KiB
  const MAX_OUTBOUND_QUEUE = 512;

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
  let mediaCongested = false;
  let backpressureTimer = null;
  let closed = false;

  function isMediaFrame(item) {
    return (
      item instanceof ArrayBuffer &&
      item.byteLength >= 3 &&
      new Uint8Array(item, 0, 1)[0] === MEDIA_MAGIC
    );
  }

  function isDroppableVideoFrame(item) {
    if (!(item instanceof ArrayBuffer) || item.byteLength < 3) return false;
    const header = new Uint8Array(item, 0, 3);
    return (
      header[0] === MEDIA_MAGIC &&
      header[1] === MEDIA_KIND_VIDEO &&
      (header[2] & MEDIA_FLAG_KEYFRAME) === 0
    );
  }

  function clearBackpressureTimer() {
    if (backpressureTimer) {
      clearInterval(backpressureTimer);
      backpressureTimer = null;
    }
  }

  function setMediaCongested(congested) {
    if (mediaCongested === congested) return;
    mediaCongested = congested;
    if (port) {
      port.postMessage({
        type: "bridgeBackpressure",
        congested,
        bufferedAmount: ws ? ws.bufferedAmount : 0,
      });
    }
    if (congested) {
      if (!backpressureTimer) {
        backpressureTimer = setInterval(() => {
          if (
            closed ||
            !ws ||
            ws.readyState !== WebSocket.OPEN ||
            ws.bufferedAmount <= WS_BUFFERED_AMOUNT_LOW_WATER
          ) {
            clearBackpressureTimer();
            setMediaCongested(false);
          }
        }, 50);
      }
    } else {
      clearBackpressureTimer();
    }
  }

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
      if (
        isDroppableVideoFrame(item) &&
        ws.bufferedAmount > WS_BUFFERED_AMOUNT_HIGH_WATER
      ) {
        setMediaCongested(true);
        continue;
      }
      try {
        ws.send(item);
      } catch {
        break;
      }
    }
  }

  function sendToBridge(item) {
    if (ws && ws.readyState === WebSocket.OPEN) {
      if (
        isDroppableVideoFrame(item) &&
        ws.bufferedAmount > WS_BUFFERED_AMOUNT_HIGH_WATER
      ) {
        setMediaCongested(true);
        return false;
      }
      if (mediaCongested && ws.bufferedAmount <= WS_BUFFERED_AMOUNT_LOW_WATER) {
        setMediaCongested(false);
      }
      try {
        ws.send(item);
        if (ws.bufferedAmount > WS_BUFFERED_AMOUNT_HIGH_WATER) {
          setMediaCongested(true);
        }
        return true;
      } catch {
        // fall through to queue for non-media control/DC frames
      }
    }
    // Never queue stale media frames while disconnected; reserve queue for
    // control JSON and reliable binary DataChannel frames.
    if (isMediaFrame(item)) {
      return false;
    }
    if (outboundQueue.length < MAX_OUTBOUND_QUEUE) {
      outboundQueue.push(item);
      return true;
    }
    return false;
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
      setMediaCongested(false);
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
    clearBackpressureTimer();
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

  if (typeof globalThis.__RTCI_ISOLATED_TEST_HOOK__ === "function") {
    globalThis.__RTCI_ISOLATED_TEST_HOOK__({
      isMediaFrame,
      isDroppableVideoFrame,
      sendToBridge,
      flushOutbound,
      getOutboundQueue: () => outboundQueue,
      getWs: () => ws,
      setWs: (mockWs) => {
        ws = mockWs;
      },
      isMediaCongested: () => mediaCongested,
      WS_BUFFERED_AMOUNT_HIGH_WATER,
      WS_BUFFERED_AMOUNT_LOW_WATER,
    });
  }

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
