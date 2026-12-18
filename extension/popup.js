// Copyright 2026 Brainwires. MIT OR Apache-2.0.
// Popup HUD controller: site toggle, bridge mode/config, live rtci peer list.

const $ = (id) => document.getElementById(id);

let activeTabId = null;
let activeOrigin = null;
let currentMode = "native";
let pollTimer = null;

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

function sendMsg(msg) {
  return new Promise((resolve) => {
    chrome.runtime.sendMessage(msg, (resp) => {
      if (chrome.runtime.lastError) {
        resolve({ ok: false, error: chrome.runtime.lastError.message });
      } else {
        resolve(resp || {});
      }
    });
  });
}

function setBridgePill(bridge) {
  const pill = $("bridgePill");
  const errBox = $("bridgeError");
  const nativeDetail = $("nativeDetail");

  if (bridge && bridge.connected) {
    pill.className = "pill pill-ok";
    pill.textContent =
      bridge.mode === "dev" ? "Dev WS • Live" : `Native • v${bridge.version || "0.1"}`;
    errBox.classList.add("hidden");
    errBox.textContent = "";
    if (bridge.mode === "native" && bridge.wsUrl) {
      nativeDetail.textContent = bridge.wsUrl;
    }
  } else {
    pill.className = "pill pill-err";
    pill.textContent = "Disconnected";
    if (bridge && bridge.error) {
      errBox.textContent = bridge.error;
      errBox.classList.remove("hidden");
    } else {
      errBox.classList.add("hidden");
    }
  }
}

function setModeUI(mode) {
  currentMode = mode === "dev" ? "dev" : "native";
  $("modeNativeBtn").classList.toggle("active", currentMode === "native");
  $("modeDevBtn").classList.toggle("active", currentMode === "dev");
  $("nativePanel").classList.toggle("hidden", currentMode !== "native");
  $("devPanel").classList.toggle("hidden", currentMode !== "dev");
}

function statePillClass(state) {
  if (state === "connected" || state === "completed") return "pill pill-ok";
  if (state === "connecting" || state === "checking" || state === "new") {
    return "pill pill-warn";
  }
  return "pill pill-err";
}

function escapeHtml(str) {
  return String(str ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function renderPeers(peers) {
  const list = $("peersList");
  const count = $("peerCount");
  count.textContent = String(peers.length);

  if (!peers.length) {
    list.innerHTML = '<div class="empty">No active rtci peers.</div>';
    return;
  }

  list.innerHTML = peers
    .map((p) => {
      const origin = p.origin || "unknown origin";
      const pairHtml = p.selectedPair
        ? `<div class="peer-pair" title="${escapeHtml(p.selectedPair)}">${escapeHtml(
            p.selectedPair
          )}</div>`
        : "";
      return `
        <div class="peer-item">
          <div class="peer-top">
            <span class="peer-id">Peer #${p.peerId}</span>
            <span class="${statePillClass(p.connectionState)}">${escapeHtml(
        p.connectionState
      )}</span>
          </div>
          <div class="peer-origin" title="${escapeHtml(origin)}">${escapeHtml(origin)}</div>
          <div class="peer-grid">
            <span>ICE: <strong>${escapeHtml(p.iceConnectionState)}</strong></span>
            <span>Signal: <strong>${escapeHtml(p.signalingState)}</strong></span>
            <span>DTLS: <strong>${escapeHtml(p.dtlsState)}</strong></span>
            <span>DC/Tr: <strong>${p.dataChannels} / ${p.transceivers}</strong></span>
          </div>
          ${pairHtml}
        </div>
      `;
    })
    .join("");
}

async function refreshPeers() {
  const res = await sendMsg({ type: "getLivePeers" });
  if (res.bridge) {
    setBridgePill(res.bridge);
  }
  renderPeers(Array.isArray(res.peers) ? res.peers : []);
}

async function init() {
  const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
  activeTabId = tab?.id ?? null;
  activeOrigin = originFromUrl(tab?.url);

  if (activeOrigin) {
    $("currentOrigin").textContent = activeOrigin;
    $("siteToggle").disabled = false;
  } else {
    $("currentOrigin").textContent = "Unsupported page";
    $("siteToggle").disabled = true;
  }

  const status = await sendMsg({
    type: "getStatus",
    tabId: activeTabId,
    origin: activeOrigin,
  });

  $("siteToggle").checked = Boolean(status.originEnabled);
  $("globalToggle").checked = Boolean(status.globalEnabled);
  $("devWsUrl").value = status.devWsUrl || "ws://127.0.0.1:9477/ws";
  $("devToken").value = status.devToken || "dev-token";
  setModeUI(status.bridgeMode || "native");
  setBridgePill(status.bridge);

  await refreshPeers();
  pollTimer = setInterval(refreshPeers, 1500);
}

$("siteToggle").addEventListener("change", async (ev) => {
  if (!activeOrigin) return;
  await sendMsg({
    type: "toggleOrigin",
    origin: activeOrigin,
    enabled: ev.target.checked,
    tabId: activeTabId,
  });
});

$("globalToggle").addEventListener("change", async (ev) => {
  await sendMsg({
    type: "setGlobalEnabled",
    enabled: ev.target.checked,
    tabId: activeTabId,
  });
});

$("reloadBtn").addEventListener("click", async () => {
  if (activeTabId != null) {
    await sendMsg({ type: "reloadTab", tabId: activeTabId });
    window.close();
  }
});

$("modeNativeBtn").addEventListener("click", async () => {
  setModeUI("native");
  const res = await sendMsg({
    type: "setBridgeConfig",
    bridgeMode: "native",
    devWsUrl: $("devWsUrl").value,
    devToken: $("devToken").value,
  });
  setBridgePill(res.bridge);
  await refreshPeers();
});

$("modeDevBtn").addEventListener("click", async () => {
  setModeUI("dev");
  const res = await sendMsg({
    type: "setBridgeConfig",
    bridgeMode: "dev",
    devWsUrl: $("devWsUrl").value,
    devToken: $("devToken").value,
  });
  setBridgePill(res.bridge);
  await refreshPeers();
});

$("reconnectBtn").addEventListener("click", async () => {
  const res = await sendMsg({ type: "reconnectNative" });
  setBridgePill(res.bridge);
  await refreshPeers();
});

$("saveDevBtn").addEventListener("click", async () => {
  const res = await sendMsg({
    type: "setBridgeConfig",
    bridgeMode: "dev",
    devWsUrl: $("devWsUrl").value,
    devToken: $("devToken").value,
  });
  setBridgePill(res.bridge);
  await refreshPeers();
});

$("refreshPeersBtn").addEventListener("click", refreshPeers);

window.addEventListener("unload", () => {
  if (pollTimer) clearInterval(pollTimer);
});

init();
