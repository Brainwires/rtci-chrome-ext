// Copyright 2026 Brainwires. MIT OR Apache-2.0.
// Focused unit tests for rtci-chrome-ext efficiency, backpressure, BWE bitrate
// adaptation, decoder recovery, RTP 32-bit wraparound, and binary DataChannel framing.

import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import vm from "node:vm";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const EXT_DIR = path.resolve(__dirname, "..");
const MAIN_SRC = fs.readFileSync(path.join(EXT_DIR, "content-main.js"), "utf8");
const ISOLATED_SRC = fs.readFileSync(
  path.join(EXT_DIR, "content-isolated.js"),
  "utf8"
);

function loadContentMain(overrides = {}) {
  let hookExports = null;
  const listeners = new Map();

  const mockWindow = {
    addEventListener(type, fn) {
      if (!listeners.has(type)) listeners.set(type, []);
      listeners.get(type).push(fn);
    },
    removeEventListener() {},
  };

  const sandbox = {
    window: mockWindow,
    globalThis: null,
    self: mockWindow,
    console,
    EventTarget,
    Event,
    MessageEvent,
    DOMException,
    Blob,
    TextEncoder,
    TextDecoder,
    ArrayBuffer,
    Uint8Array,
    DataView,
    BigInt,
    Map,
    Set,
    Symbol,
    Promise,
    Math,
    Number,
    String,
    Boolean,
    Object,
    Array,
    JSON,
    btoa,
    atob,
    queueMicrotask,
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
    performance: { now: () => Date.now() },
    sessionStorage: {
      getItem: () => null,
      setItem: () => {},
      removeItem: () => {},
    },
    __RTCI_MAIN_TEST_HOOK__: (api) => {
      hookExports = api;
    },
    ...overrides,
  };
  sandbox.globalThis = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(MAIN_SRC, sandbox, { filename: "content-main.js" });
  assert.ok(hookExports, "content-main test hook should have fired");
  return { api: hookExports, sandbox };
}

function loadContentIsolated(overrides = {}) {
  let hookExports = null;
  let initPort = null;
  const postedToPort = [];

  class MockPort {
    constructor() {
      this.onmessage = null;
      this.peer = null;
    }
    start() {}
    postMessage(data) {
      postedToPort.push(data);
    }
  }
  class MockMessageChannel {
    constructor() {
      this.port1 = new MockPort();
      this.port2 = new MockPort();
    }
  }

  class MockWebSocket {
    static CONNECTING = 0;
    static OPEN = 1;
    static CLOSING = 2;
    static CLOSED = 3;
    constructor(url) {
      this.url = url;
      this.readyState = MockWebSocket.OPEN;
      this.bufferedAmount = 0;
      this.sent = [];
    }
    send(data) {
      this.sent.push(data);
    }
    close() {
      this.readyState = MockWebSocket.CLOSED;
    }
  }

  const sandbox = {
    window: {
      addEventListener() {},
      postMessage(msg, _origin, ports) {
        if (ports && ports[0]) initPort = ports[0];
      },
    },
    globalThis: null,
    location: { protocol: "https:", origin: "https://example.test" },
    sessionStorage: {
      getItem: () => null,
      setItem: () => {},
      removeItem: () => {},
    },
    URLSearchParams,
    MessageChannel: MockMessageChannel,
    WebSocket: MockWebSocket,
    ArrayBuffer,
    Uint8Array,
    JSON,
    String,
    Boolean,
    Math,
    console,
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
    chrome: {
      runtime: {
        lastError: null,
        sendMessage(_msg, cb) {
          cb({
            enabled: true,
            tabId: 1,
            bridge: { wsUrl: "ws://127.0.0.1:9999/ws", token: "tok" },
          });
        },
      },
    },
    __RTCI_ISOLATED_TEST_HOOK__: (api) => {
      hookExports = api;
    },
    ...overrides,
  };
  sandbox.globalThis = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(ISOLATED_SRC, sandbox, { filename: "content-isolated.js" });
  assert.ok(hookExports, "content-isolated test hook should have fired");
  return { api: hookExports, postedToPort, initPort, MockWebSocket };
}

test("RTP 32-bit timestamp unwrap handles wraparound and computes real frame durations", () => {
  const { api } = loadContentMain();
  const video = new api.RtpTimestampUnwrapper(90000);

  // Start close to 32-bit wrap boundary (0xFFFF_F800)
  const start = 0xfffff800 >>> 0;
  const f0 = video.unwrap(start);
  assert.equal(f0.timestampUs, 0);
  assert.equal(f0.durationUs, undefined);

  // Advance by 3000 ticks (33.333 ms at 90 kHz) across u32 wraparound -> 0x0000_03B8
  const ts1 = (start + 3000) >>> 0;
  assert.ok(ts1 < start, "ts1 should wrap past 2^32");
  const f1 = video.unwrap(ts1);
  assert.equal(f1.timestampUs, 33333);
  assert.equal(f1.durationUs, 33333);

  // Advance by 1500 ticks (60 fps = 16.667 ms)
  const ts2 = (ts1 + 1500) >>> 0;
  const f2 = video.unwrap(ts2);
  assert.equal(f2.timestampUs, 50000);
  assert.equal(f2.durationUs, 16667);

  // Advance by 6000 ticks (15 fps = 66.667 ms)
  const ts3 = (ts2 + 6000) >>> 0;
  const f3 = video.unwrap(ts3);
  assert.equal(f3.timestampUs, 116666);
  assert.equal(f3.durationUs, 66666);

  // Simulate > 26.5 hours (2 full 32-bit wraparounds in 0x4000_0000 steps)
  let cur = ts3;
  let prevUs = f3.timestampUs;
  for (let i = 0; i < 10; i++) {
    cur = (cur + 0x40000000) >>> 0;
    const step = video.unwrap(cur);
    assert.ok(step.timestampUs > prevUs, "timestamp must remain strictly monotonic");
    assert.ok(step.durationUs > 0);
    prevUs = step.timestampUs;
  }

  // Audio 48 kHz wraparound (960 ticks = 20 ms)
  const audio = new api.RtpTimestampUnwrapper(48000);
  const a0 = 0xfffffe00 >>> 0;
  audio.unwrap(a0);
  const a1 = audio.unwrap((a0 + 960) >>> 0);
  assert.equal(a1.timestampUs, 20000);
  assert.equal(a1.durationUs, 20000);
});

test("VideoDecoder auto-recovers on error/closed state, requests keyframe, and wires codec_id", () => {
  const createdDecoders = [];
  const decodedChunks = [];

  class FakeEncodedVideoChunk {
    constructor(init) {
      Object.assign(this, init);
    }
  }
  class FakeVideoDecoder {
    constructor({ output, error }) {
      this._output = output;
      this._error = error;
      this.state = "unconfigured";
      this.decodeQueueSize = 0;
      this.configs = [];
      this.closed = false;
      createdDecoders.push(this);
    }
    configure(cfg) {
      this.configs.push(cfg);
      this.state = "configured";
    }
    decode(chunk) {
      if (this.state !== "configured") {
        throw new Error("decoder not configured");
      }
      decodedChunks.push({ decoder: this, chunk });
    }
    close() {
      this.state = "closed";
      this.closed = true;
    }
    triggerError() {
      this.state = "closed";
      this._error(new Error("decode failed"));
    }
  }
  class FakeGenerator {
    constructor() {
      this.writable = {
        getWriter() {
          return {
            desiredSize: 1,
            ready: Promise.resolve(),
            write: () => Promise.resolve(),
            close: () => Promise.resolve(),
          };
        },
      };
    }
    stop() {}
  }

  let fakeNow = 1000;
  const { api } = loadContentMain({
    VideoDecoder: FakeVideoDecoder,
    EncodedVideoChunk: FakeEncodedVideoChunk,
    MediaStreamTrackGenerator: FakeGenerator,
    performance: { now: () => fakeNow },
  });

  let keyFrameRequests = 0;
  const pipe = new api.WebCodecsReceiverPipeline("video", {
    onRequestKeyFrame: () => {
      keyFrameRequests += 1;
    },
    keyFrameRequestCooldownMs: 1000,
  });

  assert.equal(createdDecoders.length, 1);
  assert.equal(createdDecoders[0].configs[0].codec, "vp8");

  // Switch codec via codec_id = CODEC_H264 (3) on a keyframe
  const okKey = pipe.pushFrame(
    {
      keyFrame: true,
      codecId: api.CODEC_H264,
      timestamp: 90000,
      payload: new Uint8Array([0, 0, 0, 1, 0x65]),
    },
    1000
  );
  assert.equal(okKey, true);
  assert.equal(createdDecoders[0].configs.at(-1).codec, "avc1.42E01F");
  assert.equal(decodedChunks.length, 1);

  // Trigger a VideoDecoder error -> must auto-recreate decoder with H264 and request keyframe
  createdDecoders[0].triggerError();
  assert.equal(createdDecoders.length, 2, "must recreate VideoDecoder on error");
  assert.equal(createdDecoders[1].state, "configured");
  assert.equal(createdDecoders[1].configs[0].codec, "avc1.42E01F");
  assert.equal(pipe.seenKeyFrame, false);
  assert.equal(keyFrameRequests, 1);

  // Delta frame before keyframe must be dropped
  const droppedDelta = pipe.pushFrame(
    {
      keyFrame: false,
      codecId: api.CODEC_H264,
      timestamp: 93000,
      payload: new Uint8Array([1, 2, 3]),
    },
    1100
  );
  assert.equal(droppedDelta, false);
  assert.equal(decodedChunks.length, 1);

  // Next keyframe recovers playback cleanly on the new decoder
  const recoveredKey = pipe.pushFrame(
    {
      keyFrame: true,
      codecId: api.CODEC_H264,
      timestamp: 96000,
      payload: new Uint8Array([0, 0, 0, 1, 0x65]),
    },
    1200
  );
  assert.equal(recoveredKey, true);
  assert.equal(decodedChunks.length, 2);
  assert.equal(decodedChunks[1].decoder, createdDecoders[1]);

  // Verify codec_id mapping for VP9 & AV1 & Opus
  assert.equal(
    api.codecIdToWebCodecsConfig(api.CODEC_VP9, "video").codec,
    "vp09.00.10.08"
  );
  assert.equal(
    api.codecIdToWebCodecsConfig(api.CODEC_AV1, "video").codec,
    "av01.0.04M.08"
  );
  assert.equal(
    api.codecIdToWebCodecsConfig(api.CODEC_OPUS, "audio").codec,
    "opus"
  );

  // If decoder enters "closed" externally, next pushFrame auto-recovers
  createdDecoders[1].state = "closed";
  const recoveredClosed = pipe.pushFrame(
    {
      keyFrame: true,
      codecId: api.CODEC_VP9,
      timestamp: 99000,
      payload: new Uint8Array([9, 9]),
    },
    2500
  );
  assert.equal(recoveredClosed, true);
  assert.equal(createdDecoders.length, 3);
  assert.equal(createdDecoders[2].configs[0].codec, "vp09.00.10.08");
  assert.equal(keyFrameRequests, 2);
});

test("Backpressure: decodeQueueSize drops deltas & writer.desiredSize closes oldest VideoFrame", async () => {
  let decoderInstance = null;
  let resolveReady = null;
  const writtenFrames = [];

  class FakeEncodedVideoChunk {
    constructor(init) {
      Object.assign(this, init);
    }
  }
  class FakeVideoDecoder {
    constructor({ output, error }) {
      this._output = output;
      this._error = error;
      this.state = "unconfigured";
      this.decodeQueueSize = 0;
      decoderInstance = this;
    }
    configure() {
      this.state = "configured";
    }
    decode() {}
    close() {
      this.state = "closed";
    }
  }

  const fakeWriter = {
    desiredSize: 0,
    get ready() {
      return new Promise((r) => {
        resolveReady = r;
      });
    },
    write(frame) {
      writtenFrames.push(frame.id);
      return Promise.resolve();
    },
    close: () => Promise.resolve(),
  };

  class FakeGenerator {
    constructor() {
      this.writable = { getWriter: () => fakeWriter };
    }
    stop() {}
  }

  let fakeNow = 1000;
  const { api } = loadContentMain({
    VideoDecoder: FakeVideoDecoder,
    EncodedVideoChunk: FakeEncodedVideoChunk,
    MediaStreamTrackGenerator: FakeGenerator,
    performance: { now: () => fakeNow },
  });

  let keyRequests = 0;
  const pipe = new api.WebCodecsReceiverPipeline("video", {
    onRequestKeyFrame: () => {
      keyRequests += 1;
    },
  });

  // Prime with a keyframe
  assert.equal(
    pipe.pushFrame(
      { keyFrame: true, codecId: api.CODEC_VP8, timestamp: 90000, payload: new Uint8Array([1]) },
      1000
    ),
    true
  );

  // Back up decodeQueueSize > 3 -> delta must be dropped and keyframe requested
  decoderInstance.decodeQueueSize = 4;
  assert.equal(
    pipe.pushFrame(
      { keyFrame: false, codecId: api.CODEC_VP8, timestamp: 93000, payload: new Uint8Array([2]) },
      2000
    ),
    false
  );
  assert.equal(pipe.seenKeyFrame, false);
  assert.equal(keyRequests, 1);

  // Keyframe is still accepted even when decodeQueueSize > 3
  assert.equal(
    pipe.pushFrame(
      { keyFrame: true, codecId: api.CODEC_VP8, timestamp: 96000, payload: new Uint8Array([3]) },
      2100
    ),
    true
  );

  // Now test writer.desiredSize <= 0 backpressure on decoded GPU VideoFrames:
  const frames = [1, 2, 3].map((id) => ({
    id,
    closed: false,
    close() {
      this.closed = true;
    },
  }));

  decoderInstance._output(frames[0]);
  decoderInstance._output(frames[1]);
  decoderInstance._output(frames[2]);

  // frames[0] and frames[1] must have been closed (dropped oldest), only latest frames[2] held!
  assert.equal(frames[0].closed, true, "oldest frame 1 must be closed");
  assert.equal(frames[1].closed, true, "superseded frame 2 must be closed");
  assert.equal(frames[2].closed, false, "latest frame 3 must be retained");
  assert.equal(writtenFrames.length, 0);

  // Drain writer -> latest frame 3 gets written
  fakeWriter.desiredSize = 1;
  resolveReady();
  await new Promise((r) => setTimeout(r, 10));
  assert.deepEqual(writtenFrames, [3]);
});

test("content-isolated drops non-keyframe outbound video when ws.bufferedAmount > 256 KiB", () => {
  const { api, postedToPort } = loadContentIsolated();
  const ws = api.getWs();
  ws.sent.length = 0;

  const makeVideoFrame = (keyFrame) => {
    const buf = new ArrayBuffer(20);
    const u8 = new Uint8Array(buf);
    u8[0] = 0x52; // MEDIA_MAGIC
    u8[1] = 1; // VIDEO
    u8[2] = keyFrame ? 1 : 0;
    return buf;
  };
  const makeAudioFrame = () => {
    const buf = new ArrayBuffer(20);
    const u8 = new Uint8Array(buf);
    u8[0] = 0x52; // MEDIA_MAGIC
    u8[1] = 2; // AUDIO
    u8[2] = 1;
    return buf;
  };
  const makeDcFrame = () => {
    const buf = new ArrayBuffer(16);
    const u8 = new Uint8Array(buf);
    u8[0] = 0x44; // DC_MAGIC
    u8[1] = 1;
    return buf;
  };

  // Under threshold: delta video passes through
  ws.bufferedAmount = 1024;
  assert.equal(api.sendToBridge(makeVideoFrame(false)), true);
  assert.equal(ws.sent.length, 1);

  // Over 256 KiB threshold: delta video is DROPPED
  ws.bufferedAmount = api.WS_BUFFERED_AMOUNT_HIGH_WATER + 1;
  assert.equal(api.sendToBridge(makeVideoFrame(false)), false);
  assert.equal(ws.sent.length, 1);
  assert.equal(api.isMediaCongested(), true);
  assert.ok(
    postedToPort.some((m) => m.type === "bridgeBackpressure" && m.congested === true),
    "should notify MAIN world of congestion"
  );

  // Keyframe, audio, binary DC, and JSON control are ALL preserved!
  assert.equal(api.sendToBridge(makeVideoFrame(true)), true);
  assert.equal(api.sendToBridge(makeAudioFrame()), true);
  assert.equal(api.sendToBridge(makeDcFrame()), true);
  assert.equal(api.sendToBridge('{"type":"getStats","peerId":1}'), true);
  assert.equal(ws.sent.length, 5);

  // Clean up interval timer by closing ws
  ws.onclose();
});

test("BWE bitrate adaptation clamps/hysteresis/cooldown and removes forced 2s keyframes", async () => {
  const encodedOpts = [];
  const encoderConfigs = [];
  const totalFrames = 130;
  let frameIdx = 0;

  class FakeVideoEncoder {
    constructor({ output }) {
      this._output = output;
      this.state = "unconfigured";
      this.encodeQueueSize = 0;
    }
    configure(cfg) {
      encoderConfigs.push(cfg);
      this.state = "configured";
    }
    encode(_frame, opts) {
      encodedOpts.push(opts);
    }
    close() {
      this.state = "closed";
    }
  }

  class FakeTrackProcessor {
    constructor() {
      this.readable = {
        getReader() {
          return {
            async read() {
              if (frameIdx >= totalFrames) {
                return { value: undefined, done: true };
              }
              const idx = frameIdx++;
              return {
                done: false,
                value: {
                  id: idx,
                  displayWidth: 640,
                  displayHeight: 480,
                  close() {},
                },
              };
            },
            cancel: () => Promise.resolve(),
          };
        },
      };
    }
  }

  const { api } = loadContentMain({
    VideoEncoder: FakeVideoEncoder,
    MediaStreamTrackProcessor: FakeTrackProcessor,
  });

  const pipe = new api.WebCodecsSenderPipeline(1, 0, { kind: "video" });
  // Wait for all 130 frames to be processed
  await new Promise((r) => setTimeout(r, 30));

  assert.equal(encodedOpts.length, totalFrames);
  // ONLY frame 0 should be a keyframe (no forced keyframes at 10, 25, 60, 120!)
  const keyIndices = encodedOpts
    .map((o, idx) => (o.keyFrame ? idx : -1))
    .filter((idx) => idx >= 0);
  assert.deepEqual(
    keyIndices,
    [0],
    `expected only initial keyframe [0], got ${JSON.stringify(keyIndices)}`
  );

  // Now test BWE bitrate adaptation: clamp, >=10% hysteresis, >=500ms cooldown
  const initialConfigs = encoderConfigs.length;
  assert.equal(initialConfigs, 1);
  assert.equal(encoderConfigs[0].bitrate, 800_000);

  // Small (<10%) change must be ignored
  assert.equal(pipe.updateTargetBitrate(850_000, 10_000), false);
  assert.equal(encoderConfigs.length, 1);

  // Large change within 500ms cooldown of initial configure must be ignored
  const t0 = pipe.lastBitrateReconfigureMs;
  assert.equal(pipe.updateTargetBitrate(1_600_000, t0 + 200), false);
  assert.equal(encoderConfigs.length, 1);

  // After 500ms cooldown, reconfigures smoothly WITHOUT setting forceKeyFrame
  assert.equal(pipe.updateTargetBitrate(1_600_000, t0 + 600), true);
  assert.equal(encoderConfigs.length, 2);
  assert.equal(encoderConfigs[1].bitrate, 1_600_000);
  assert.equal(pipe.forceKeyFrame, false, "bitrate update should not force IDR");

  // Clamping at lower bound (150 kbps) and upper bound (4 Mbps)
  assert.equal(pipe.updateTargetBitrate(50_000, t0 + 1200), true);
  assert.equal(encoderConfigs[2].bitrate, 150_000);

  assert.equal(pipe.updateTargetBitrate(20_000_000, t0 + 1800), true);
  assert.equal(encoderConfigs[3].bitrate, 4_000_000);
});

test("Binary RTCDataChannel uses DC_MAGIC binary WS framing & fire-and-forget send", () => {
  const { api } = loadContentMain();
  const sentMessages = [];
  api.setBridgePort({
    postMessage(msg) {
      sentMessages.push(msg);
    },
  });

  const peer = new api.RtciPeerConnection();
  // Drain createPeer RPC
  assert.equal(sentMessages.length, 1);
  assert.equal(sentMessages[0].type, "createPeer");
  const basePendingRpcs = api.getPendingRpcCount();

  // Simulate inbound datachannel open event
  peer._handleBridgeEvent({
    event: "datachannel",
    channelId: 9,
    label: "bin-chan",
    ordered: true,
    id: 1,
  });

  const dc = peer._channels.get(9);
  assert.ok(dc);
  assert.equal(dc.readyState, "open");
  dc.bufferedAmountLowThreshold = 2;

  // Send binary Uint8Array -> must emit binary DC_MAGIC ArrayBuffer with ZERO pending RPCs
  const payload = new Uint8Array([0xde, 0xad, 0xbe, 0xef, 0x42]);
  dc.send(payload);
  assert.equal(api.getPendingRpcCount(), basePendingRpcs, "no RPC Promise for binary send");
  assert.equal(dc.bufferedAmount, 5);
  // Caller's buffer must NOT be detached
  assert.equal(payload.byteLength, 5);
  assert.equal(payload[0], 0xde);

  const wireBuf = sentMessages[1];
  assert.ok(wireBuf instanceof ArrayBuffer, "binary DC send must transmit ArrayBuffer");
  const decoded = api.decodeDcPacket(wireBuf);
  assert.ok(decoded);
  assert.equal(decoded.peerId, peer._peerId);
  assert.equal(decoded.channelId, 9);
  assert.equal(decoded.binary, true);
  assert.deepEqual(Array.from(new Uint8Array(decoded.payload)), [0xde, 0xad, 0xbe, 0xef, 0x42]);

  // Send string -> fire-and-forget JSON (no reqId, no pending RPC!)
  dc.send("hi");
  assert.equal(api.getPendingRpcCount(), basePendingRpcs, "no RPC Promise for text send");
  assert.equal(dc.bufferedAmount, 7);
  assert.equal(sentMessages[2].type, "sendDataChannel");
  assert.equal(sentMessages[2].reqId, undefined);
  assert.equal(sentMessages[2].data, "hi");

  // datachannelsent drains bufferedAmount and fires bufferedamountlow
  let lowFired = 0;
  dc.addEventListener("bufferedamountlow", () => {
    lowFired += 1;
  });
  peer._handleBridgeEvent({ event: "datachannelsent", channelId: 9, bytes: 6 });
  assert.equal(dc.bufferedAmount, 1);
  assert.equal(lowFired, 1);

  // Inbound binary DC_MAGIC frame delivers exact ArrayBuffer with zero Base64
  const received = [];
  dc.addEventListener("message", (ev) => received.push(ev.data));
  const inbound = api.encodeDcPacket(
    api.DC_FLAG_BINARY,
    peer._peerId,
    9,
    new Uint8Array([1, 2, 3, 4])
  );
  api.handlePortMessage({ data: inbound });
  assert.equal(received.length, 1);
  assert.ok(received[0] instanceof ArrayBuffer);
  assert.deepEqual(Array.from(new Uint8Array(received[0])), [1, 2, 3, 4]);
});
