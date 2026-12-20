// Copyright 2026 Brainwires. MIT OR Apache-2.0.
// MAIN-world content script (document_start, all_frames):
// Drop-in W3C replacement for RTCPeerConnection / RTCSessionDescription /
// RTCIceCandidate / RTCDataChannel backed by native Rust `rtci-host` via the
// private MessageChannel transferred from content-isolated.js, including a
// zero-base64 binary WebCodecs media pipeline.

(() => {
  if (window.__RTCI_CHROME_EXT_BOOTSTRAPPED__) return;
  window.__RTCI_CHROME_EXT_BOOTSTRAPPED__ = true;

  const SESSION_HINT_KEY = "__rtci_ext_enabled__";
  const HANDSHAKE_SOURCE = "rtci-ext-isolated";
  const MEDIA_MAGIC = 0x52; // 'R'
  const MEDIA_HEADER_LEN = 16;
  const MEDIA_KIND_VIDEO = 1;
  const MEDIA_KIND_AUDIO = 2;
  const MEDIA_FLAG_KEYFRAME = 1;

  const DC_MAGIC = 0x44; // 'D'
  const DC_HEADER_LEN = 12;
  const DC_FLAG_BINARY = 1;

  const CODEC_UNKNOWN = 0;
  const CODEC_VP8 = 1;
  const CODEC_VP9 = 2;
  const CODEC_H264 = 3;
  const CODEC_AV1 = 4;
  const CODEC_OPUS = 5;

  const MIN_VIDEO_BITRATE_BPS = 150_000;
  const MAX_VIDEO_BITRATE_BPS = 4_000_000;
  const DEFAULT_VIDEO_BITRATE_BPS = 800_000;
  const BITRATE_HYSTERESIS_RATIO = 0.10;
  const BITRATE_COOLDOWN_MS = 500;
  const DECODE_QUEUE_DROP_THRESHOLD = 3;
  const KEYFRAME_REQUEST_COOLDOWN_MS = 1000;

  const utf8Encoder = new TextEncoder();
  const utf8Decoder = new TextDecoder();

  const NativeRTCPeerConnection = window.RTCPeerConnection;
  const NativeRTCSessionDescription = window.RTCSessionDescription;
  const NativeRTCIceCandidate = window.RTCIceCandidate;
  const NativeRTCDataChannel = window.RTCDataChannel;

  let installed = false;
  let bridgePort = null;
  let bridgeConnected = false;
  let bridgeMediaCongested = false;
  let bridgeMode = "native";
  let bridgeError = null;
  let nextReqId = 1;
  let nextPeerId = 1;

  const prePortQueue = [];
  const pendingRpcs = new Map();
  const activePeers = new Map();

  function codecIdToWebCodecsConfig(codecId, kind) {
    switch (codecId) {
      case CODEC_VP8:
        return { codec: "vp8" };
      case CODEC_VP9:
        return { codec: "vp09.00.10.08" };
      case CODEC_H264:
        return { codec: "avc1.42E01F" };
      case CODEC_AV1:
        return { codec: "av01.0.04M.08" };
      case CODEC_OPUS:
        return { codec: "opus", sampleRate: 48000, numberOfChannels: 2 };
      default:
        return kind === "audio"
          ? { codec: "opus", sampleRate: 48000, numberOfChannels: 2 }
          : { codec: "vp8" };
    }
  }

  // --- Legacy Base64 fallback for JSON binary DataChannel events ---
  function base64ToArrayBuffer(b64) {
    const bin = atob(b64);
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) {
      out[i] = bin.charCodeAt(i);
    }
    return out.buffer;
  }

  function makeDomError(kind, message) {
    if (kind === "TypeError") return new TypeError(message);
    if (kind === "Error") return new Error(message);
    try {
      return new DOMException(message, kind || "OperationError");
    } catch {
      return new Error(`${kind || "OperationError"}: ${message}`);
    }
  }

  // --- Bridge transport ---
  function sendControl(payload) {
    if (bridgePort) {
      bridgePort.postMessage(payload);
    } else {
      prePortQueue.push({ kind: "json", data: payload });
    }
  }

  function sendBinaryMedia(buffer) {
    if (bridgePort) {
      bridgePort.postMessage(buffer, [buffer]);
    }
    // Media frames generated before bridge handshake are safe to drop.
  }

  function sendBinaryControl(buffer) {
    if (bridgePort) {
      bridgePort.postMessage(buffer, [buffer]);
    } else {
      prePortQueue.push({ kind: "binary", data: buffer });
    }
  }

  function rpc(payload) {
    const reqId = nextReqId++;
    const msg = { ...payload, reqId };
    return new Promise((resolve, reject) => {
      pendingRpcs.set(reqId, { resolve, reject });
      sendControl(msg);
    });
  }

  function handlePortMessage(ev) {
    const data = ev.data;
    if (data instanceof ArrayBuffer) {
      if (data.byteLength < 1) return;
      const magic = new Uint8Array(data, 0, 1)[0];
      if (magic === MEDIA_MAGIC) {
        handleInboundMediaFrame(data);
      } else if (magic === DC_MAGIC) {
        handleInboundDcFrame(data);
      }
      return;
    }
    if (!data || typeof data !== "object") return;

    if (data.type === "bridgeStatus") {
      bridgeConnected = Boolean(data.connected);
      bridgeError = data.error || null;
      if (window.__RTCI_CHROME_EXT__) {
        window.__RTCI_CHROME_EXT__.bridgeConnected = bridgeConnected;
        window.__RTCI_CHROME_EXT__.bridgeError = bridgeError;
      }
      return;
    }

    if (data.type === "bridgeBackpressure") {
      const wasCongested = bridgeMediaCongested;
      bridgeMediaCongested = Boolean(data.congested);
      if (wasCongested && !bridgeMediaCongested) {
        for (const peer of activePeers.values()) {
          for (const pipe of peer._senderPipelines.values()) {
            pipe.onBackpressureCleared();
          }
        }
      }
      return;
    }

    if (data.type === "response" && data.reqId != null) {
      const pending = pendingRpcs.get(data.reqId);
      if (!pending) return;
      pendingRpcs.delete(data.reqId);
      if (data.ok) {
        pending.resolve(data.result);
      } else {
        pending.reject(
          makeDomError(
            data.error?.kind || "OperationError",
            data.error?.message || "Bridge RPC error"
          )
        );
      }
      return;
    }

    if (data.type === "event" && data.peerId != null) {
      const peer = activePeers.get(data.peerId);
      if (peer) {
        peer._handleBridgeEvent(data);
      }
    }
  }

  function handleInboundMediaFrame(buffer) {
    if (buffer.byteLength < MEDIA_HEADER_LEN) return;
    const view = new DataView(buffer);
    if (view.getUint8(0) !== MEDIA_MAGIC) return;
    const kind = view.getUint8(1);
    const flags = view.getUint8(2);
    const codecId = view.getUint8(3);
    const peerId = view.getUint32(4, false);
    const transceiverIdx = view.getUint32(8, false);
    const timestamp = view.getUint32(12, false);
    const payload = new Uint8Array(buffer, MEDIA_HEADER_LEN);

    const peer = activePeers.get(peerId);
    if (peer) {
      peer._handleInboundMediaFrame({
        kind,
        keyFrame: (flags & MEDIA_FLAG_KEYFRAME) !== 0,
        codecId,
        transceiverIdx,
        timestamp,
        payload,
      });
    }
  }

  function decodeDcPacket(buffer) {
    if (!(buffer instanceof ArrayBuffer) || buffer.byteLength < DC_HEADER_LEN) {
      return null;
    }
    const view = new DataView(buffer);
    if (view.getUint8(0) !== DC_MAGIC) return null;
    const flags = view.getUint8(1);
    const peerId = view.getUint32(4, false);
    const channelId = view.getUint32(8, false);
    const payload = buffer.slice(DC_HEADER_LEN);
    return {
      flags,
      binary: (flags & DC_FLAG_BINARY) !== 0,
      peerId,
      channelId,
      payload,
    };
  }

  function handleInboundDcFrame(buffer) {
    const decoded = decodeDcPacket(buffer);
    if (!decoded) return;
    const peer = activePeers.get(decoded.peerId);
    if (peer) {
      peer._handleInboundDcFrame(decoded);
    }
  }

  function encodeMediaPacket(
    kind,
    keyFrame,
    peerId,
    transceiverIdx,
    timestamp,
    bytes,
    codecId
  ) {
    const resolvedCodecId =
      codecId != null
        ? codecId
        : kind === MEDIA_KIND_AUDIO
          ? CODEC_OPUS
          : CODEC_VP8;
    const buf = new ArrayBuffer(MEDIA_HEADER_LEN + bytes.byteLength);
    const view = new DataView(buf);
    view.setUint8(0, MEDIA_MAGIC);
    view.setUint8(1, kind);
    view.setUint8(2, keyFrame ? MEDIA_FLAG_KEYFRAME : 0);
    view.setUint8(3, resolvedCodecId & 0xff);
    view.setUint32(4, peerId >>> 0, false);
    view.setUint32(8, transceiverIdx >>> 0, false);
    view.setUint32(12, timestamp >>> 0, false);
    new Uint8Array(buf, MEDIA_HEADER_LEN).set(bytes);
    return buf;
  }

  function encodeDcPacket(flags, peerId, channelId, bytes) {
    const buf = new ArrayBuffer(DC_HEADER_LEN + bytes.byteLength);
    const view = new DataView(buf);
    view.setUint8(0, DC_MAGIC);
    view.setUint8(1, flags & 0xff);
    view.setUint16(2, 0, false);
    view.setUint32(4, peerId >>> 0, false);
    view.setUint32(8, channelId >>> 0, false);
    new Uint8Array(buf, DC_HEADER_LEN).set(bytes);
    return buf;
  }

  // --- Signed 32-bit modular RTP timestamp unwrapper ---
  class RtpTimestampUnwrapper {
    constructor(clockRate) {
      this.clockRate = clockRate;
      this.clockRateBig = BigInt(clockRate);
      this.lastRtpTs = null;
      this.unwrappedTicks = 0n;
      this.lastTimestampUs = null;
    }

    unwrap(rtpTs) {
      const u32 = rtpTs >>> 0;
      if (this.lastRtpTs === null) {
        this.lastRtpTs = u32;
        this.unwrappedTicks = 0n;
        this.lastTimestampUs = 0;
        return { timestampUs: 0, durationUs: undefined };
      }
      // Signed 32-bit modular delta handles wraparound across 0xFFFFFFFF -> 0.
      const deltaTicks = (u32 - this.lastRtpTs) | 0;
      this.lastRtpTs = u32;
      this.unwrappedTicks += BigInt(deltaTicks);
      const ticks = this.unwrappedTicks < 0n ? 0n : this.unwrappedTicks;
      const timestampUs = Number((ticks * 1_000_000n) / this.clockRateBig);
      const deltaUs =
        this.lastTimestampUs !== null ? timestampUs - this.lastTimestampUs : 0;
      this.lastTimestampUs = timestampUs;
      return {
        timestampUs,
        durationUs: deltaUs > 0 ? deltaUs : undefined,
      };
    }
  }

  // --- EventTarget helper with IDL on* attribute binding ---
  function defineOnEventProperty(proto, eventName) {
    const prop = `on${eventName}`;
    const sym = Symbol(prop);
    Object.defineProperty(proto, prop, {
      configurable: true,
      enumerable: true,
      get() {
        return this[sym] || null;
      },
      set(fn) {
        if (this[sym]) {
          this.removeEventListener(eventName, this[sym]);
        }
        if (typeof fn === "function") {
          this[sym] = fn;
          this.addEventListener(eventName, fn);
        } else {
          this[sym] = null;
        }
      },
    });
  }

  // --- Spec-compatible dictionary / value classes ---
  class RtciSessionDescription {
    constructor(init = {}) {
      this.type = init.type || "";
      this.sdp = init.sdp || "";
    }
    toJSON() {
      return { type: this.type, sdp: this.sdp };
    }
  }

  class RtciIceCandidate {
    constructor(init = {}) {
      this.candidate = init.candidate ?? "";
      this.sdpMid = init.sdpMid ?? null;
      this.sdpMLineIndex =
        init.sdpMLineIndex !== undefined ? init.sdpMLineIndex : null;
      this.usernameFragment = init.usernameFragment ?? null;
    }
    toJSON() {
      return {
        candidate: this.candidate,
        sdpMid: this.sdpMid,
        sdpMLineIndex: this.sdpMLineIndex,
        usernameFragment: this.usernameFragment,
      };
    }
  }

  // --- RTCDataChannel implementation ---
  class RtciDataChannel extends EventTarget {
    constructor(peer, opts) {
      super();
      this._peer = peer;
      this._channelId = opts.channelId ?? null;
      this._readyPromise = opts.readyPromise || Promise.resolve(this._channelId);
      this.label = opts.label || "";
      this.ordered = opts.ordered !== undefined ? Boolean(opts.ordered) : true;
      this.maxPacketLifeTime = opts.maxPacketLifeTime ?? null;
      this.maxRetransmits = opts.maxRetransmits ?? null;
      this.protocol = opts.protocol || "";
      this.negotiated = Boolean(opts.negotiated);
      this.id = opts.id ?? null;
      this.readyState = opts.initialState || "connecting";
      this.bufferedAmount = 0;
      this.bufferedAmountLowThreshold = 0;
      this.binaryType = "arraybuffer";
    }

    send(data) {
      if (this.readyState !== "open") {
        throw makeDomError(
          "InvalidStateError",
          `RTCDataChannel.readyState is '${this.readyState}', not 'open'`
        );
      }

      if (typeof Blob !== "undefined" && data instanceof Blob) {
        data.arrayBuffer().then((buf) => {
          if (this.readyState === "open") this.send(buf);
        });
        return;
      }

      if (data instanceof ArrayBuffer || ArrayBuffer.isView(data)) {
        const bytes =
          data instanceof ArrayBuffer
            ? new Uint8Array(data)
            : new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
        this.bufferedAmount += bytes.byteLength;
        if (this._channelId != null) {
          const packet = encodeDcPacket(
            DC_FLAG_BINARY,
            this._peer._peerId,
            this._channelId,
            bytes
          );
          sendBinaryControl(packet);
        } else {
          // Copy bytes before returning so caller mutations don't corrupt the
          // deferred send while channelId resolves.
          const copy = new Uint8Array(bytes);
          this._readyPromise
            .then((channelId) => {
              if (channelId == null) return;
              const packet = encodeDcPacket(
                DC_FLAG_BINARY,
                this._peer._peerId,
                channelId,
                copy
              );
              sendBinaryControl(packet);
            })
            .catch(() => {});
        }
        return;
      }

      const payload = typeof data === "string" ? data : String(data);
      const byteLen = utf8Encoder.encode(payload).byteLength;
      this.bufferedAmount += byteLen;
      if (this._channelId != null) {
        sendControl({
          type: "sendDataChannel",
          peerId: this._peer._peerId,
          channelId: this._channelId,
          data: payload,
          binary: false,
        });
      } else {
        this._readyPromise
          .then((channelId) => {
            if (channelId == null) return;
            sendControl({
              type: "sendDataChannel",
              peerId: this._peer._peerId,
              channelId,
              data: payload,
              binary: false,
            });
          })
          .catch(() => {});
      }
    }

    close() {
      if (this.readyState === "closed" || this.readyState === "closing") return;
      this.readyState = "closing";
      this._readyPromise
        .then((channelId) => {
          if (channelId == null) return;
          return rpc({
            type: "closeDataChannel",
            peerId: this._peer._peerId,
            channelId,
          });
        })
        .catch(() => {});
    }

    _onOpen(ev) {
      if (ev.id != null) this.id = ev.id;
      if (this.readyState !== "open") {
        this.readyState = "open";
        this.dispatchEvent(new Event("open"));
      }
    }

    _onClosing() {
      if (this.readyState === "open" || this.readyState === "connecting") {
        this.readyState = "closing";
        this.dispatchEvent(new Event("closing"));
      }
    }

    _onClose() {
      if (this.readyState !== "closed") {
        this.readyState = "closed";
        this.dispatchEvent(new Event("close"));
      }
    }

    _onSent(bytes) {
      const prev = this.bufferedAmount;
      this.bufferedAmount = Math.max(0, this.bufferedAmount - (bytes || 0));
      if (
        prev > this.bufferedAmountLowThreshold &&
        this.bufferedAmount <= this.bufferedAmountLowThreshold
      ) {
        this.dispatchEvent(new Event("bufferedamountlow"));
      }
    }

    _onMessage(ev) {
      let msgData;
      if (ev.binary) {
        const ab = base64ToArrayBuffer(ev.data || "");
        msgData =
          this.binaryType === "blob" && typeof Blob !== "undefined"
            ? new Blob([ab])
            : ab;
      } else {
        msgData = ev.data ?? "";
      }
      this.dispatchEvent(new MessageEvent("message", { data: msgData }));
    }

    _onBinaryMessage(arrayBuffer, isBinary = true) {
      let msgData;
      if (!isBinary) {
        msgData = utf8Decoder.decode(new Uint8Array(arrayBuffer));
      } else {
        msgData =
          this.binaryType === "blob" && typeof Blob !== "undefined"
            ? new Blob([arrayBuffer])
            : arrayBuffer;
      }
      this.dispatchEvent(new MessageEvent("message", { data: msgData }));
    }

    _onError(ev) {
      const errEv = new Event("error");
      errEv.error = makeDomError(
        "OperationError",
        ev.message || ev.errorDetail || "RTCDataChannel error"
      );
      this.dispatchEvent(errEv);
    }
  }

  for (const name of ["open", "closing", "close", "message", "error", "bufferedamountlow"]) {
    defineOnEventProperty(RtciDataChannel.prototype, name);
  }

  // --- WebCodecs Media Pipeline (graceful fallback when unavailable) ---
  class WebCodecsSenderPipeline {
    constructor(peerId, transceiverIdx, track, opts = {}) {
      this.peerId = peerId;
      this.transceiverIdx = transceiverIdx;
      this.track = track;
      this.stopped = false;
      this.forceKeyFrame = true;
      this.frameCount = 0;
      this.framesEncoded = 0;
      this.firstEncodedAtMs = null;
      this.encoder = null;
      this.reader = null;
      this.codecString = track && track.kind === "audio" ? "opus" : "vp8";
      this.codecId = track && track.kind === "audio" ? CODEC_OPUS : CODEC_VP8;
      this.configuredWidth = 0;
      this.configuredHeight = 0;
      this.targetBitrate = DEFAULT_VIDEO_BITRATE_BPS;
      this.configuredBitrate = 0;
      this.lastBitrateReconfigureMs = -Infinity;
      this.minBitrate = opts.minBitrate ?? MIN_VIDEO_BITRATE_BPS;
      this.maxBitrate = opts.maxBitrate ?? MAX_VIDEO_BITRATE_BPS;
      this.bitrateHysteresis = opts.bitrateHysteresis ?? BITRATE_HYSTERESIS_RATIO;
      this.bitrateCooldownMs = opts.bitrateCooldownMs ?? BITRATE_COOLDOWN_MS;
      this.droppedWhileCongested = false;
      this._start();
    }

    getEncodedFps() {
      if (!this.framesEncoded || this.firstEncodedAtMs == null) return 0;
      const elapsedSec = (performance.now() - this.firstEncodedAtMs) / 1000;
      return elapsedSec > 0.05 ? this.framesEncoded / elapsedSec : 0;
    }

    requestKeyFrame() {
      this.forceKeyFrame = true;
    }

    onBackpressureCleared() {
      if (this.droppedWhileCongested) {
        this.droppedWhileCongested = false;
        this.forceKeyFrame = true;
      }
    }

    /**
     * Smoothly adapts VideoEncoder bitrate from live GCC BWE estimates with
     * clamping, >=10% hysteresis, and >=500 ms cooldown.
     */
    updateTargetBitrate(bps, nowMs = performance.now()) {
      if (!Number.isFinite(bps) || bps <= 0) return false;
      const clamped = Math.round(
        Math.min(this.maxBitrate, Math.max(this.minBitrate, bps))
      );
      this.targetBitrate = clamped;

      if (
        this.stopped ||
        !this.encoder ||
        this.encoder.state !== "configured" ||
        !this.configuredWidth ||
        !this.configuredHeight
      ) {
        return false;
      }
      if (this.configuredBitrate > 0) {
        const deltaRatio =
          Math.abs(clamped - this.configuredBitrate) / this.configuredBitrate;
        if (deltaRatio < this.bitrateHysteresis) {
          return false;
        }
      }
      if (nowMs - this.lastBitrateReconfigureMs < this.bitrateCooldownMs) {
        return false;
      }

      try {
        this.encoder.configure({
          codec: this.codecString,
          width: this.configuredWidth,
          height: this.configuredHeight,
          bitrate: clamped,
          framerate: 30,
          latencyMode: "realtime",
        });
        this.configuredBitrate = clamped;
        this.lastBitrateReconfigureMs = nowMs;
        return true;
      } catch {
        return false;
      }
    }

    stop() {
      this.stopped = true;
      try {
        if (this.reader) this.reader.cancel().catch(() => {});
      } catch {
        // ignore
      }
      try {
        if (this.encoder && this.encoder.state !== "closed") {
          this.encoder.close();
        }
      } catch {
        // ignore
      }
      this.reader = null;
      this.encoder = null;
    }

    async _start() {
      if (typeof MediaStreamTrackProcessor === "undefined") {
        // WebCodecs TrackProcessor unavailable (e.g. non-secure context or older browser).
        return;
      }
      if (this.track.kind === "video") {
        await this._startVideo();
      } else if (this.track.kind === "audio") {
        await this._startAudio();
      }
    }

    async _startVideo() {
      if (typeof VideoEncoder === "undefined") return;
      try {
        const processor = new MediaStreamTrackProcessor({ track: this.track });
        this.reader = processor.readable.getReader();

        let baseChunkTsUs = null;

        this.encoder = new VideoEncoder({
          output: (chunk) => {
            if (this.stopped) return;
            this.framesEncoded += 1;
            if (this.firstEncodedAtMs == null) {
              this.firstEncodedAtMs = performance.now();
            }
            const bytes = new Uint8Array(chunk.byteLength);
            chunk.copyTo(bytes);
            // Convert WebCodecs microseconds timestamp -> 90 kHz RTP clock.
            const rawTs = typeof chunk.timestamp === "number" ? chunk.timestamp : 0;
            if (baseChunkTsUs == null) baseChunkTsUs = rawTs;
            const deltaUs = Math.max(0, rawTs - baseChunkTsUs);
            const rtpTs = (90000 + Math.floor((deltaUs * 90) / 1000)) >>> 0;
            const packet = encodeMediaPacket(
              MEDIA_KIND_VIDEO,
              chunk.type === "key",
              this.peerId,
              this.transceiverIdx,
              rtpTs,
              bytes,
              this.codecId
            );
            sendBinaryMedia(packet);
          },
          error: () => {},
        });

        while (!this.stopped) {
          const { value: frame, done } = await this.reader.read();
          if (done || !frame) break;
          try {
            const w = frame.displayWidth || frame.codedWidth || 640;
            const h = frame.displayHeight || frame.codedHeight || 480;
            if (w !== this.configuredWidth || h !== this.configuredHeight) {
              this.configuredWidth = w;
              this.configuredHeight = h;
              this.configuredBitrate = this.targetBitrate;
              this.lastBitrateReconfigureMs = performance.now();
              this.encoder.configure({
                codec: this.codecString,
                width: w,
                height: h,
                bitrate: this.targetBitrate,
                framerate: 30,
                latencyMode: "realtime",
              });
              this.forceKeyFrame = true;
            }
            if (bridgeMediaCongested && !this.forceKeyFrame) {
              this.droppedWhileCongested = true;
            } else if (this.encoder.encodeQueueSize < 4) {
              // Keyframes are sent only on initial frame, resolution reconfigure,
              // connection open, congestion recovery, or explicit PLI request.
              const keyFrame = this.forceKeyFrame;
              this.forceKeyFrame = false;
              this.frameCount += 1;
              this.encoder.encode(frame, { keyFrame });
            }
          } finally {
            frame.close();
          }
        }
      } catch {
        // Gracefully tolerate unsupported codec / stopped track.
      }
    }

    async _startAudio() {
      if (typeof AudioEncoder === "undefined") return;
      try {
        const processor = new MediaStreamTrackProcessor({ track: this.track });
        this.reader = processor.readable.getReader();
        let configured = false;
        let baseAudioTsUs = null;

        this.encoder = new AudioEncoder({
          output: (chunk) => {
            if (this.stopped) return;
            const bytes = new Uint8Array(chunk.byteLength);
            chunk.copyTo(bytes);
            // Convert microseconds -> 48 kHz RTP clock.
            const rawTs = typeof chunk.timestamp === "number" ? chunk.timestamp : 0;
            if (baseAudioTsUs == null) baseAudioTsUs = rawTs;
            const deltaUs = Math.max(0, rawTs - baseAudioTsUs);
            const rtpTs = (48000 + Math.floor((deltaUs * 48) / 1000)) >>> 0;
            const packet = encodeMediaPacket(
              MEDIA_KIND_AUDIO,
              true,
              this.peerId,
              this.transceiverIdx,
              rtpTs,
              bytes,
              CODEC_OPUS
            );
            sendBinaryMedia(packet);
          },
          error: () => {},
        });

        while (!this.stopped) {
          const { value: audioData, done } = await this.reader.read();
          if (done || !audioData) break;
          try {
            if (!configured) {
              configured = true;
              this.encoder.configure({
                codec: "opus",
                sampleRate: audioData.sampleRate || 48000,
                numberOfChannels: audioData.numberOfChannels || 2,
                bitrate: 64_000,
              });
            }
            if (this.encoder.encodeQueueSize < 8) {
              this.encoder.encode(audioData);
            }
          } finally {
            audioData.close();
          }
        }
      } catch {
        // Gracefully tolerate unsupported codec / stopped track.
      }
    }
  }

  class WebCodecsReceiverPipeline {
    constructor(kind, opts = {}) {
      this.kind = kind;
      this.stopped = false;
      this.seenKeyFrame = false;
      this.framesDecoded = 0;
      this.framesDropped = 0;
      this.decoderRecoveries = 0;
      this.firstDecodedAtMs = null;
      this.decoder = null;
      this.writer = null;
      this._pendingFrame = null;
      this._draining = false;
      this.codecId =
        opts.codecId ?? (kind === "audio" ? CODEC_OPUS : CODEC_VP8);
      this.onRequestKeyFrame = opts.onRequestKeyFrame || null;
      this.keyFrameRequestCooldownMs =
        opts.keyFrameRequestCooldownMs ?? KEYFRAME_REQUEST_COOLDOWN_MS;
      this.lastKeyFrameRequestMs = -Infinity;
      this._lastRecoverAttemptMs = -Infinity;
      this.decodeQueueLimit =
        opts.decodeQueueLimit ?? DECODE_QUEUE_DROP_THRESHOLD;
      this.timestampUnwrapper = new RtpTimestampUnwrapper(
        kind === "audio" ? 48000 : 90000
      );
      this.track = this._createTrack(kind);
      this._initDecoder(this.codecId);
    }

    getDecodedFps() {
      if (!this.framesDecoded || this.firstDecodedAtMs == null) return 0;
      const elapsedSec = (performance.now() - this.firstDecodedAtMs) / 1000;
      return elapsedSec > 0.05 ? this.framesDecoded / elapsedSec : 0;
    }

    _requestKeyFrame(nowMs = performance.now()) {
      if (this.kind !== "video" || this.stopped || !this.onRequestKeyFrame) {
        return false;
      }
      if (nowMs - this.lastKeyFrameRequestMs < this.keyFrameRequestCooldownMs) {
        return false;
      }
      this.lastKeyFrameRequestMs = nowMs;
      try {
        this.onRequestKeyFrame();
      } catch {
        // ignore
      }
      return true;
    }

    _enqueueOutputFrame(frame) {
      if (this.stopped || !this.writer) {
        try {
          frame.close();
        } catch {
          // ignore
        }
        return;
      }
      if (this.kind === "video") {
        this.framesDecoded += 1;
        if (this.firstDecodedAtMs == null) {
          this.firstDecodedAtMs = performance.now();
        }
      }
      // Enforce writer.desiredSize backpressure so we never exhaust Chrome's
      // GPU VideoFrame pool: hold at most one pending latest frame and close
      // the oldest superseded frame immediately.
      if (
        !this._draining &&
        (this.writer.desiredSize == null || this.writer.desiredSize > 0)
      ) {
        this._writeOutputFrame(frame);
      } else {
        if (this._pendingFrame) {
          try {
            this._pendingFrame.close();
          } catch {
            // ignore
          }
          this.framesDropped += 1;
        }
        this._pendingFrame = frame;
        if (!this._draining) {
          this._waitWriterReady();
        }
      }
    }

    _writeOutputFrame(frame) {
      this._draining = true;
      this.writer
        .write(frame)
        .catch(() => {
          try {
            frame.close();
          } catch {
            // ignore
          }
        })
        .finally(() => {
          this._draining = false;
          this._drainPendingFrame();
        });
    }

    _waitWriterReady() {
      if (!this.writer || this.stopped) return;
      this._draining = true;
      Promise.resolve(this.writer.ready)
        .catch(() => {})
        .finally(() => {
          this._draining = false;
          this._drainPendingFrame();
        });
    }

    _drainPendingFrame() {
      if (this.stopped || !this.writer) {
        if (this._pendingFrame) {
          try {
            this._pendingFrame.close();
          } catch {
            // ignore
          }
          this._pendingFrame = null;
        }
        return;
      }
      if (!this._pendingFrame) return;
      if (this.writer.desiredSize != null && this.writer.desiredSize <= 0) {
        this._waitWriterReady();
        return;
      }
      const next = this._pendingFrame;
      this._pendingFrame = null;
      this._writeOutputFrame(next);
    }

    _createTrack(kind) {
      if (typeof MediaStreamTrackGenerator !== "undefined") {
        try {
          const gen = new MediaStreamTrackGenerator({ kind });
          this.writer = gen.writable.getWriter();
          return gen;
        } catch {
          // fall through to canvas/audio fallback
        }
      }
      if (kind === "video" && typeof document !== "undefined") {
        try {
          const canvas = document.createElement("canvas");
          canvas.width = 2;
          canvas.height = 2;
          const stream = canvas.captureStream(1);
          return stream.getVideoTracks()[0] || null;
        } catch {
          return null;
        }
      }
      return null;
    }

    _initDecoder(codecId = this.codecId) {
      if (!this.writer) return;
      const cfg = codecIdToWebCodecsConfig(codecId, this.kind);
      if (this.kind === "video" && typeof VideoDecoder !== "undefined") {
        try {
          const dec = new VideoDecoder({
            output: (frame) => this._enqueueOutputFrame(frame),
            error: () => {
              if (this.decoder === dec) {
                this._recoverDecoder(this.codecId);
              }
            },
          });
          dec.configure(cfg);
          this.decoder = dec;
        } catch {
          this.decoder = null;
        }
      } else if (this.kind === "audio" && typeof AudioDecoder !== "undefined") {
        try {
          const dec = new AudioDecoder({
            output: (audioData) => this._enqueueOutputFrame(audioData),
            error: () => {
              if (this.decoder === dec) {
                this._recoverDecoder(this.codecId);
              }
            },
          });
          dec.configure(cfg);
          this.decoder = dec;
        } catch {
          this.decoder = null;
        }
      }
    }

    _recoverDecoder(codecId = this.codecId, nowMs = performance.now()) {
      if (this.stopped) return false;
      const oldDecoder = this.decoder;
      this.decoder = null;
      this.seenKeyFrame = false;
      if (codecId && codecId !== CODEC_UNKNOWN) {
        this.codecId = codecId;
      }
      if (oldDecoder && oldDecoder.state !== "closed") {
        try {
          oldDecoder.close();
        } catch {
          // ignore
        }
      }
      this.decoderRecoveries += 1;
      this._lastRecoverAttemptMs = nowMs;
      this._initDecoder(this.codecId);
      this._requestKeyFrame(nowMs);
      return Boolean(this.decoder && this.decoder.state === "configured");
    }

    pushFrame({ keyFrame, codecId, timestamp, payload }, nowMs = performance.now()) {
      if (this.stopped) return false;

      // Dynamically switch decoder configuration when the wire codec_id changes.
      if (
        codecId != null &&
        codecId !== CODEC_UNKNOWN &&
        codecId !== this.codecId
      ) {
        this.codecId = codecId;
        this.seenKeyFrame = false;
        if (this.decoder && this.decoder.state === "configured") {
          try {
            this.decoder.configure(
              codecIdToWebCodecsConfig(this.codecId, this.kind)
            );
          } catch {
            this._recoverDecoder(this.codecId, nowMs);
          }
        } else {
          this._recoverDecoder(this.codecId, nowMs);
        }
      }

      // Auto-recover if decoder previously errored or entered "closed" state.
      if (!this.decoder || this.decoder.state !== "configured") {
        if (!this.decoder && nowMs - this._lastRecoverAttemptMs < 100) {
          return false;
        }
        if (!this._recoverDecoder(this.codecId, nowMs)) {
          return false;
        }
      }

      try {
        if (this.kind === "video") {
          // Drop delta frames when decoder queue backs up past threshold.
          if (
            !keyFrame &&
            typeof this.decoder.decodeQueueSize === "number" &&
            this.decoder.decodeQueueSize > this.decodeQueueLimit
          ) {
            this.framesDropped += 1;
            this.seenKeyFrame = false;
            this._requestKeyFrame(nowMs);
            return false;
          }
          if (!this.seenKeyFrame) {
            if (!keyFrame) {
              this._requestKeyFrame(nowMs);
              return false;
            }
            this.seenKeyFrame = true;
          }
          const { timestampUs, durationUs } =
            this.timestampUnwrapper.unwrap(timestamp);
          const init = {
            type: keyFrame ? "key" : "delta",
            timestamp: timestampUs,
            data: payload,
          };
          if (durationUs !== undefined) {
            init.duration = durationUs;
          }
          const chunk = new EncodedVideoChunk(init);
          this.decoder.decode(chunk);
          return true;
        } else {
          const { timestampUs, durationUs } =
            this.timestampUnwrapper.unwrap(timestamp);
          const init = {
            type: "key",
            timestamp: timestampUs,
            data: payload,
          };
          if (durationUs !== undefined) {
            init.duration = durationUs;
          }
          const chunk = new EncodedAudioChunk(init);
          this.decoder.decode(chunk);
          return true;
        }
      } catch {
        this._recoverDecoder(this.codecId, nowMs);
        return false;
      }
    }

    stop() {
      this.stopped = true;
      if (this._pendingFrame) {
        try {
          this._pendingFrame.close();
        } catch {
          // ignore
        }
        this._pendingFrame = null;
      }
      try {
        if (this.decoder && this.decoder.state !== "closed") {
          this.decoder.close();
        }
      } catch {
        // ignore
      }
      try {
        if (this.writer) this.writer.close().catch(() => {});
      } catch {
        // ignore
      }
      try {
        if (this.track) this.track.stop();
      } catch {
        // ignore
      }
      this.decoder = null;
      this.writer = null;
    }
  }

  // --- RTCPeerConnection drop-in implementation ---
  class RtciPeerConnection extends EventTarget {
    constructor(configuration = {}) {
      super();
      this._peerId = nextPeerId++;
      this._config = configuration || {};
      this._closed = false;
      this._iceRestartNext = false;

      this.signalingState = "stable";
      this.iceConnectionState = "new";
      this.iceGatheringState = "new";
      this.connectionState = "new";
      this.canTrickleIceCandidates = true;

      this.currentLocalDescription = null;
      this.pendingLocalDescription = null;
      this.currentRemoteDescription = null;
      this.pendingRemoteDescription = null;

      this._channels = new Map();
      this._transceivers = new Map();
      this._senders = [];
      this._receivers = [];
      this._remoteStreams = new Map();
      this._senderPipelines = new Map();
      this._receiverPipelines = new Map();

      activePeers.set(this._peerId, this);
      this._createPromise = rpc({
        type: "createPeer",
        peerId: this._peerId,
        config: this._normalizeConfig(this._config),
      });
      // Prevent unhandled rejection if caller never awaits another op.
      this._createPromise.catch(() => {});
    }

    get localDescription() {
      return this.pendingLocalDescription || this.currentLocalDescription;
    }

    get remoteDescription() {
      return this.pendingRemoteDescription || this.currentRemoteDescription;
    }

    _normalizeConfig(cfg) {
      const iceServers = Array.isArray(cfg.iceServers)
        ? cfg.iceServers.map((s) => ({
            urls: Array.isArray(s.urls) ? s.urls : s.urls ? [s.urls] : [],
            username: s.username ?? null,
            credential: s.credential ?? null,
          }))
        : [];
      return {
        iceServers,
        iceTransportPolicy: cfg.iceTransportPolicy || "all",
        bundlePolicy: cfg.bundlePolicy || "balanced",
        rtcpMuxPolicy: cfg.rtcpMuxPolicy || "require",
      };
    }

    _ensureOpen() {
      if (this._closed) {
        throw makeDomError("InvalidStateError", "RTCPeerConnection is closed");
      }
    }

    _applyDescriptions(descs) {
      if (!descs) return;
      const toDesc = (pair) =>
        Array.isArray(pair) && pair.length >= 2
          ? new RtciSessionDescription({ type: pair[0], sdp: pair[1] })
          : null;
      if ("currentLocal" in descs) {
        this.currentLocalDescription = toDesc(descs.currentLocal);
      }
      if ("pendingLocal" in descs) {
        this.pendingLocalDescription = toDesc(descs.pendingLocal);
      }
      if ("currentRemote" in descs) {
        this.currentRemoteDescription = toDesc(descs.currentRemote);
      }
      if ("pendingRemote" in descs) {
        this.pendingRemoteDescription = toDesc(descs.pendingRemote);
      }
    }

    async createOffer(options = {}) {
      this._ensureOpen();
      await this._createPromise;
      const iceRestart = Boolean(options?.iceRestart || this._iceRestartNext);
      this._iceRestartNext = false;
      const res = await rpc({
        type: "createOffer",
        peerId: this._peerId,
        iceRestart,
      });
      return new RtciSessionDescription({
        type: res.sdpType || "offer",
        sdp: res.sdp || "",
      });
    }

    async createAnswer() {
      this._ensureOpen();
      await this._createPromise;
      const res = await rpc({
        type: "createAnswer",
        peerId: this._peerId,
      });
      return new RtciSessionDescription({
        type: res.sdpType || "answer",
        sdp: res.sdp || "",
      });
    }

    async setLocalDescription(description) {
      this._ensureOpen();
      await this._createPromise;
      let desc = description;
      if (!desc) {
        desc =
          this.signalingState === "have-remote-offer"
            ? await this.createAnswer()
            : await this.createOffer();
      }
      const res = await rpc({
        type: "setLocalDescription",
        peerId: this._peerId,
        sdpType: desc.type,
        sdp: desc.sdp || "",
      });
      this._applyDescriptions(res.descriptions);
    }

    async setRemoteDescription(description) {
      this._ensureOpen();
      await this._createPromise;
      if (!description || !description.type) {
        throw makeDomError("TypeError", "RTCSessionDescriptionInit.type is required");
      }
      const res = await rpc({
        type: "setRemoteDescription",
        peerId: this._peerId,
        sdpType: description.type,
        sdp: description.sdp || "",
      });
      this._applyDescriptions(res.descriptions);
    }

    async addIceCandidate(candidate) {
      this._ensureOpen();
      await this._createPromise;
      if (!candidate || candidate.candidate === "") {
        await rpc({
          type: "addIceCandidate",
          peerId: this._peerId,
          candidate: "",
          sdpMid: candidate?.sdpMid ?? null,
          sdpMLineIndex: candidate?.sdpMLineIndex ?? null,
          usernameFragment: candidate?.usernameFragment ?? null,
        });
        return;
      }
      await rpc({
        type: "addIceCandidate",
        peerId: this._peerId,
        candidate: candidate.candidate,
        sdpMid: candidate.sdpMid ?? null,
        sdpMLineIndex: candidate.sdpMLineIndex ?? null,
        usernameFragment: candidate.usernameFragment ?? null,
      });
    }

    createDataChannel(label, init = {}) {
      this._ensureOpen();
      const opts = {
        label: String(label ?? ""),
        ordered: init.ordered !== undefined ? Boolean(init.ordered) : true,
        maxPacketLifeTime: init.maxPacketLifeTime ?? null,
        maxRetransmits: init.maxRetransmits ?? null,
        protocol: init.protocol || "",
        negotiated: Boolean(init.negotiated),
        id: init.id ?? null,
      };

      let resolveChannelId;
      const readyPromise = new Promise((r) => {
        resolveChannelId = r;
      });

      const dc = new RtciDataChannel(this, { ...opts, readyPromise });

      this._createPromise
        .then(() =>
          rpc({
            type: "createDataChannel",
            peerId: this._peerId,
            ...opts,
          })
        )
        .then((res) => {
          dc._channelId = res.channelId;
          if (res.id != null) dc.id = res.id;
          this._channels.set(res.channelId, dc);
          resolveChannelId(res.channelId);
        })
        .catch((err) => {
          resolveChannelId(null);
          dc._onError({ message: String(err && err.message ? err.message : err) });
          dc._onClose();
        });

      return dc;
    }

    addTransceiver(trackOrKind, init = {}) {
      this._ensureOpen();
      const isTrack = typeof trackOrKind === "object" && trackOrKind !== null;
      const kind = isTrack ? trackOrKind.kind : String(trackOrKind);
      const track = isTrack ? trackOrKind : null;
      const direction = init.direction || "sendrecv";
      const streams = Array.isArray(init.streams) ? init.streams : [];
      const streamIds = streams.map((s) => s.id).filter(Boolean);

      const codec = track
        ? kind === "video"
          ? { mimeType: "video/VP8", clockRate: 90000 }
          : { mimeType: "audio/opus", clockRate: 48000, channels: 2 }
        : null;

      const sender = {
        track,
        _transceiverIdx: null,
        replaceTrack: async (newTrack) => {
          sender.track = newTrack;
          if (sender._transceiverIdx != null) {
            const old = this._senderPipelines.get(sender._transceiverIdx);
            if (old) old.stop();
            if (newTrack) {
              this._senderPipelines.set(
                sender._transceiverIdx,
                new WebCodecsSenderPipeline(
                  this._peerId,
                  sender._transceiverIdx,
                  newTrack
                )
              );
            }
          }
        },
        getStats: () => this.getStats(),
      };

      const receiver = {
        track: null,
        getStats: () => this.getStats(),
      };

      const transceiver = {
        mid: null,
        sender,
        receiver,
        direction,
        currentDirection: null,
        stopped: false,
        stop: () => {
          transceiver.stopped = true;
          if (sender._transceiverIdx != null) {
            const p = this._senderPipelines.get(sender._transceiverIdx);
            if (p) p.stop();
            rpc({
              type: "stopTransceiver",
              peerId: this._peerId,
              transceiverIdx: sender._transceiverIdx,
            }).catch(() => {});
          }
        },
      };

      this._senders.push(sender);
      this._receivers.push(receiver);

      this._createPromise
        .then(() =>
          rpc({
            type: "addTransceiver",
            peerId: this._peerId,
            kind,
            direction,
            trackId: track ? track.id : null,
            trackLabel: track ? track.label || "" : null,
            streamIds,
            codec,
            addTrack: Boolean(init._addTrack),
          })
        )
        .then((res) => {
          const idx = res.transceiverIdx;
          sender._transceiverIdx = idx;
          this._transceivers.set(idx, transceiver);
          if (track && !this._closed && !transceiver.stopped) {
            this._senderPipelines.set(
              idx,
              new WebCodecsSenderPipeline(this._peerId, idx, track)
            );
          }
        })
        .catch(() => {});

      return transceiver;
    }

    addTrack(track, ...streams) {
      this._ensureOpen();
      const transceiver = this.addTransceiver(track, {
        direction: "sendrecv",
        streams,
        _addTrack: true,
      });
      return transceiver.sender;
    }

    removeTrack(sender) {
      if (!sender) return;
      sender.track = null;
      if (sender._transceiverIdx != null) {
        const pipe = this._senderPipelines.get(sender._transceiverIdx);
        if (pipe) {
          pipe.stop();
          this._senderPipelines.delete(sender._transceiverIdx);
        }
      }
    }

    getSenders() {
      return [...this._senders];
    }

    getReceivers() {
      return [...this._receivers];
    }

    getTransceivers() {
      return Array.from(this._transceivers.values());
    }

    restartIce() {
      this._iceRestartNext = true;
      queueMicrotask(() => {
        if (!this._closed) {
          this.dispatchEvent(new Event("negotiationneeded"));
        }
      });
    }

    async getStats() {
      const report = new Map();
      if (this._closed) return report;
      await this._createPromise;
      const now = performance.now();
      const res = await rpc({
        type: "getStats",
        peerId: this._peerId,
      });
      const list = Array.isArray(res?.stats) ? res.stats : [];
      const videoSenders = Array.from(this._senderPipelines.values()).filter(
        (p) => p.track && p.track.kind === "video"
      );
      const videoReceivers = Array.from(this._receiverPipelines.values()).filter(
        (p) => p.kind === "video"
      );
      let videoSenderIdx = 0;
      let videoReceiverIdx = 0;
      for (const entry of list) {
        if (!entry || !entry.id) continue;
        const copy = { ...entry };
        if (typeof copy.timestamp === "number") {
          copy.timestamp = now + copy.timestamp;
        }
        if (copy.type === "outbound-rtp" && copy.kind === "video") {
          const pipe = videoSenders[videoSenderIdx++];
          if (pipe) {
            if (!copy.framesEncoded && pipe.framesEncoded > 0) {
              copy.framesEncoded = pipe.framesEncoded;
            }
            if (!copy.framesPerSecond && pipe.framesEncoded > 0) {
              copy.framesPerSecond = Number(pipe.getEncodedFps().toFixed(2));
            }
          }
        } else if (copy.type === "inbound-rtp" && copy.kind === "video") {
          const pipe = videoReceivers[videoReceiverIdx++];
          if (pipe) {
            if (!copy.framesDecoded && pipe.framesDecoded > 0) {
              copy.framesDecoded = pipe.framesDecoded;
            }
            if (!copy.framesPerSecond && pipe.framesDecoded > 0) {
              copy.framesPerSecond = Number(pipe.getDecodedFps().toFixed(2));
            }
          }
        }
        report.set(copy.id, copy);
      }
      return report;
    }

    close() {
      if (this._closed) return;
      this._closed = true;
      this.signalingState = "closed";
      this.iceConnectionState = "closed";
      this.connectionState = "closed";

      for (const pipe of this._senderPipelines.values()) pipe.stop();
      this._senderPipelines.clear();
      for (const pipe of this._receiverPipelines.values()) pipe.stop();
      this._receiverPipelines.clear();
      for (const dc of this._channels.values()) dc._onClose();

      activePeers.delete(this._peerId);
      rpc({ type: "closePeer", peerId: this._peerId }).catch(() => {});
    }

    _handleInboundMediaFrame(frame) {
      const pipe = this._receiverPipelines.get(frame.transceiverIdx);
      if (pipe) {
        pipe.pushFrame(frame);
      }
    }

    _handleInboundDcFrame(frame) {
      const dc = this._channels.get(frame.channelId);
      if (dc) {
        dc._onBinaryMessage(frame.payload, frame.binary);
      }
    }

    _handleBridgeEvent(ev) {
      switch (ev.event) {
        case "icecandidate": {
          const iceEv = new Event("icecandidate");
          iceEv.candidate = ev.candidate
            ? new RtciIceCandidate({
                candidate: ev.candidate,
                sdpMid: ev.sdpMid ?? null,
                sdpMLineIndex: ev.sdpMLineIndex ?? null,
                usernameFragment: ev.usernameFragment ?? null,
              })
            : null;
          this.dispatchEvent(iceEv);
          break;
        }
        case "icecandidateerror": {
          const errEv = new Event("icecandidateerror");
          errEv.address = ev.address ?? null;
          errEv.port = ev.port ?? null;
          errEv.url = ev.url || "";
          errEv.errorCode = ev.errorCode || 0;
          errEv.errorText = ev.errorText || "";
          this.dispatchEvent(errEv);
          break;
        }
        case "signalingstatechange":
          this.signalingState = ev.state;
          this.dispatchEvent(new Event("signalingstatechange"));
          break;
        case "icegatheringstatechange":
          this.iceGatheringState = ev.state;
          this.dispatchEvent(new Event("icegatheringstatechange"));
          if (ev.state === "complete") {
            const endEv = new Event("icecandidate");
            endEv.candidate = null;
            this.dispatchEvent(endEv);
          }
          break;
        case "iceconnectionstatechange":
          this.iceConnectionState = ev.state;
          this.dispatchEvent(new Event("iceconnectionstatechange"));
          break;
        case "connectionstatechange":
          this.connectionState = ev.state;
          if (ev.state === "connected") {
            for (const pipe of this._senderPipelines.values()) {
              pipe.requestKeyFrame();
            }
          }
          this.dispatchEvent(new Event("connectionstatechange"));
          break;
        case "negotiationneeded":
          this.dispatchEvent(new Event("negotiationneeded"));
          break;
        case "datachannel": {
          const dc = new RtciDataChannel(this, {
            channelId: ev.channelId,
            label: ev.label,
            ordered: ev.ordered,
            maxPacketLifeTime: ev.maxPacketLifeTime,
            maxRetransmits: ev.maxRetransmits,
            protocol: ev.protocol,
            negotiated: ev.negotiated,
            id: ev.id,
            initialState: "open",
          });
          this._channels.set(ev.channelId, dc);
          const dcEv = new Event("datachannel");
          dcEv.channel = dc;
          this.dispatchEvent(dcEv);
          break;
        }
        case "datachannelopen": {
          const dc = this._channels.get(ev.channelId);
          if (dc) dc._onOpen(ev);
          break;
        }
        case "datachannelclosing": {
          const dc = this._channels.get(ev.channelId);
          if (dc) dc._onClosing();
          break;
        }
        case "datachannelclose": {
          const dc = this._channels.get(ev.channelId);
          if (dc) dc._onClose();
          break;
        }
        case "datachannelsent": {
          const dc = this._channels.get(ev.channelId);
          if (dc) dc._onSent(ev.bytes);
          break;
        }
        case "datachannelmessage": {
          const dc = this._channels.get(ev.channelId);
          if (dc) dc._onMessage(ev);
          break;
        }
        case "datachannelerror": {
          const dc = this._channels.get(ev.channelId);
          if (dc) dc._onError(ev);
          break;
        }
        case "track": {
          const idx = ev.transceiverIdx;
          const kind = ev.kind || "video";
          const pipe = new WebCodecsReceiverPipeline(kind, {
            onRequestKeyFrame: () => {
              if (!this._closed) {
                sendControl({
                  type: "requestKeyFrame",
                  peerId: this._peerId,
                  transceiverIdx: idx,
                });
              }
            },
          });
          this._receiverPipelines.set(idx, pipe);

          const streams = [];
          const streamIds = Array.isArray(ev.streamIds) ? ev.streamIds : [];
          for (const sid of streamIds) {
            let ms = this._remoteStreams.get(sid);
            if (!ms) {
              ms = new MediaStream();
              this._remoteStreams.set(sid, ms);
            }
            if (pipe.track) ms.addTrack(pipe.track);
            streams.push(ms);
          }
          if (streams.length === 0 && pipe.track) {
            streams.push(new MediaStream([pipe.track]));
          }

          let transceiver = this._transceivers.get(idx);
          if (!transceiver) {
            const receiver = {
              track: pipe.track,
              getStats: () => this.getStats(),
            };
            transceiver = {
              mid: ev.mid ?? null,
              sender: { track: null, getStats: () => this.getStats() },
              receiver,
              direction: "recvonly",
              currentDirection: "recvonly",
              stopped: false,
              stop: () => {},
            };
            this._transceivers.set(idx, transceiver);
            this._receivers.push(receiver);
          } else {
            transceiver.mid = ev.mid ?? transceiver.mid;
            transceiver.receiver.track = pipe.track;
          }

          const trackEv = new Event("track");
          trackEv.track = pipe.track;
          trackEv.receiver = transceiver.receiver;
          trackEv.transceiver = transceiver;
          trackEv.streams = streams;
          this.dispatchEvent(trackEv);
          break;
        }
        case "keyframerequest": {
          const senderPipe = this._senderPipelines.get(ev.transceiverIdx);
          if (senderPipe) senderPipe.requestKeyFrame();
          break;
        }
        case "bitrateupdate": {
          const bps = Number(ev.targetBitrateBps);
          if (Number.isFinite(bps) && bps > 0) {
            const videoSenders = Array.from(this._senderPipelines.values()).filter(
              (p) => p.track && p.track.kind === "video"
            );
            const perSender =
              videoSenders.length > 1
                ? Math.floor(bps / videoSenders.length)
                : bps;
            for (const pipe of videoSenders) {
              pipe.updateTargetBitrate(perSender);
            }
          }
          break;
        }
        default:
          break;
      }
    }

    static generateCertificate(keygenAlgorithm) {
      if (NativeRTCPeerConnection?.generateCertificate) {
        return NativeRTCPeerConnection.generateCertificate(keygenAlgorithm);
      }
      return Promise.reject(
        makeDomError("NotSupportedError", "generateCertificate is not available")
      );
    }
  }

  for (const name of [
    "icecandidate",
    "icecandidateerror",
    "iceconnectionstatechange",
    "icegatheringstatechange",
    "connectionstatechange",
    "signalingstatechange",
    "negotiationneeded",
    "datachannel",
    "track",
  ]) {
    defineOnEventProperty(RtciPeerConnection.prototype, name);
  }

  // --- Installation / restoration ---
  function installShim(meta = {}) {
    if (installed) return;
    installed = true;

    window.__NATIVE_RTCPeerConnection__ = NativeRTCPeerConnection;
    window.RTCPeerConnection = RtciPeerConnection;
    window.webkitRTCPeerConnection = RtciPeerConnection;
    window.RTCSessionDescription = RtciSessionDescription;
    window.RTCIceCandidate = RtciIceCandidate;
    window.RTCDataChannel = RtciDataChannel;

    window.__RTCI_CHROME_EXT__ = {
      active: true,
      engine: "rtci",
      version: "0.1.0",
      bridgeMode: meta.bridgeMode || bridgeMode,
      bridgeConnected,
      bridgeError,
      getActivePeerCount: () => activePeers.size,
    };
  }

  function restoreNative() {
    if (!installed) return;
    installed = false;
    if (NativeRTCPeerConnection) {
      window.RTCPeerConnection = NativeRTCPeerConnection;
      window.webkitRTCPeerConnection = NativeRTCPeerConnection;
    }
    if (NativeRTCSessionDescription) {
      window.RTCSessionDescription = NativeRTCSessionDescription;
    }
    if (NativeRTCIceCandidate) {
      window.RTCIceCandidate = NativeRTCIceCandidate;
    }
    if (NativeRTCDataChannel) {
      window.RTCDataChannel = NativeRTCDataChannel;
    }
    delete window.__RTCI_CHROME_EXT__;
  }

  // Optimistic synchronous activation on reload when this origin was already
  // enabled in the previous navigation of this tab.
  try {
    if (sessionStorage.getItem(SESSION_HINT_KEY) === "1") {
      installShim();
    }
  } catch {
    // ignore
  }

  // Handshake listener from content-isolated.js.
  window.addEventListener("message", (ev) => {
    if (ev.source !== window || !ev.data || ev.data.source !== HANDSHAKE_SOURCE) {
      return;
    }
    if (ev.data.type !== "init") return;

    if (!ev.data.enabled) {
      restoreNative();
      return;
    }

    bridgeMode = ev.data.bridgeMode || "native";
    bridgeError = ev.data.bridgeError || null;
    installShim({ bridgeMode });

    if (window.__RTCI_CHROME_EXT__) {
      window.__RTCI_CHROME_EXT__.bridgeMode = bridgeMode;
      window.__RTCI_CHROME_EXT__.bridgeError = bridgeError;
    }

    if (ev.ports && ev.ports[0]) {
      bridgePort = ev.ports[0];
      bridgePort.onmessage = handlePortMessage;
      bridgePort.start();
      while (prePortQueue.length > 0) {
        const item = prePortQueue.shift();
        if (item.kind === "binary") {
          bridgePort.postMessage(item.data, [item.data]);
        } else {
          bridgePort.postMessage(item.data);
        }
      }
    }
  });

  if (typeof globalThis.__RTCI_MAIN_TEST_HOOK__ === "function") {
    globalThis.__RTCI_MAIN_TEST_HOOK__({
      MEDIA_MAGIC,
      MEDIA_HEADER_LEN,
      MEDIA_KIND_VIDEO,
      MEDIA_KIND_AUDIO,
      MEDIA_FLAG_KEYFRAME,
      DC_MAGIC,
      DC_HEADER_LEN,
      DC_FLAG_BINARY,
      CODEC_UNKNOWN,
      CODEC_VP8,
      CODEC_VP9,
      CODEC_H264,
      CODEC_AV1,
      CODEC_OPUS,
      MIN_VIDEO_BITRATE_BPS,
      MAX_VIDEO_BITRATE_BPS,
      codecIdToWebCodecsConfig,
      encodeMediaPacket,
      encodeDcPacket,
      decodeDcPacket,
      RtpTimestampUnwrapper,
      WebCodecsSenderPipeline,
      WebCodecsReceiverPipeline,
      RtciDataChannel,
      RtciPeerConnection,
      getPendingRpcCount: () => pendingRpcs.size,
      isBridgeMediaCongested: () => bridgeMediaCongested,
      setBridgePort: (p) => {
        bridgePort = p;
        if (bridgePort) {
          bridgePort.onmessage = handlePortMessage;
        }
      },
      handlePortMessage,
    });
  }
})();
