# rtci-chrome-ext

A Manifest V3 Chrome Extension + native Rust WebSocket / Native Messaging bridge backed by **`rtci-host`** that lets you replace `window.RTCPeerConnection` on any site with real native Rust **`rtci`**!

## Architecture

```
Web Page (MAIN world: content-main.js)
  └─ window.RTCPeerConnection drop-in shim + WebCodecs (VP8/Opus) pipeline
       ▲  MessageChannel (JSON RPCs + zero-copy ArrayBuffer media frames)
       ▼
Extension Content Script (ISOLATED world: content-isolated.js)
  └─ Authenticated localhost WebSocket (ws://127.0.0.1:<port>/ws?token=...)
       ▲  JSON control protocol + 16-byte-header binary media frames
       ▼
Native Rust Bridge (native-host: rtci-chrome-bridge)
  ├─ Chrome Native Messaging stdio handshake (default) OR --listen dev mode
  └─ Single-threaded Tokio LocalSet hosting rtci_host::Peer (ICE / DTLS / SCTP / SRTP)
```

## Quickstart (Dev Mode — Zero Native Messaging Setup)

### 1. Build & run the native Rust bridge

```bash
cd native-host
CARGO_BUILD_JOBS=2 cargo run --release -- --listen 127.0.0.1:9477 --token dev-token
```

You'll see a JSON ready line on stdout:

```json
{"type":"ready","wsUrl":"ws://127.0.0.1:9477/ws","token":"dev-token","version":"0.1.0","engine":"rtci"}
```

### 2. Load the unpacked extension in Chrome

1. Open `chrome://extensions` and enable **Developer mode**.
2. Click **Load unpacked** and select the `extension/` directory.
3. Click the **rtci WebRTC Bridge** toolbar icon, switch **Bridge Transport** to **Dev WS**, and click **Save & Test Dev Bridge** (`ws://127.0.0.1:9477/ws` / `dev-token`).

### 3. Try the 2-peer loopback demo

Serve `demo/` over localhost (recommended so WebCodecs secure-context APIs are enabled):

```bash
python3 -m http.server 8080 -d demo
```

1. Visit `http://localhost:8080` in Chrome.
2. Open the **rtci WebRTC Bridge** popup, toggle **"Replace WebRTC with rtci on this site"** ON, and click **Reload tab to apply**.
3. The badge turns emerald green (`RTCI`) and the demo banner displays **`Engine: native rtci v0.1.0`**.
4. Click **Start 2-Peer Loopback** to verify real `rtci` ICE + DTLS + SCTP DataChannel messaging, WebCodecs canvas video streaming, `getStats()`, and live peers in the popup HUD.

## Production Mode (Chrome Native Messaging Auto-Launch)

Register `dev.rtci.bridge` so Chrome launches `rtci-chrome-bridge` automatically on an ephemeral port with a fresh 256-bit CSPRNG bearer token:

```bash
cd native-host
CARGO_BUILD_JOBS=2 cargo build --release
./install.sh --extension-id <YOUR_32_CHAR_EXTENSION_ID>
```

Then switch **Bridge Transport** back to **Native Host** in the extension popup. `install.sh` installs the manifest for Chrome, Chromium, Brave, and Edge on macOS and Linux.

## Running Tests & Lints

```bash
cd native-host
CARGO_BUILD_JOBS=2 cargo test
CARGO_BUILD_JOBS=2 cargo clippy --all-targets -- -D warnings
```

The integration test (`native-host/tests/ws_bridge_e2e.rs`) spawns the real bridge on `127.0.0.1:0`, verifies auth rejection, connects two simulated Chrome tabs, establishes a real `rtci` ICE + DTLS + SCTP connection, round-trips UTF-8 & binary DataChannel messages, checks `getStats` and `listPeers`, and closes cleanly.

## Repository Layout

- `native-host/` — Rust crate `rtci-chrome-bridge` (`src/protocol.rs`, `src/session.rs`, `src/lib.rs`, `src/main.rs`, `tests/ws_bridge_e2e.rs`, `install.sh`)
- `extension/` — Chrome Manifest V3 extension (`manifest.json`, `background.js`, `content-isolated.js`, `content-main.js`, `popup.html`, `popup.css`, `popup.js`)
- `demo/index.html` — Standalone 2-peer loopback demo (DataChannel + WebCodecs canvas video + `getStats()`)
