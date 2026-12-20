// Copyright 2026 Brainwires. MIT OR Apache-2.0.

//! Wire protocol types for the WebSocket control channel, binary encoded media
//! frames, and Chrome Native Messaging stdio framing.

use std::io::{self, Read, Write};

use rtci_host::media_types::CodecArg;
use rtci_host::{ConfigArg, IceServerArg};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const BRIDGE_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const ENGINE_NAME: &str = "rtci";

/// Binary media frame magic byte (`'R'`).
pub const MEDIA_MAGIC: u8 = 0x52;
/// Fixed 16-byte header preceding encoded frame payloads.
pub const MEDIA_HEADER_LEN: usize = 16;
pub const MEDIA_KIND_VIDEO: u8 = 1;
pub const MEDIA_KIND_AUDIO: u8 = 2;
pub const MEDIA_FLAG_KEYFRAME: u8 = 1 << 0;

/// Binary DataChannel frame magic byte (`'D'`).
pub const DC_MAGIC: u8 = 0x44;
/// Fixed 12-byte header preceding binary DataChannel payloads:
/// `[magic(1), flags(1), reserved(2), peer_id(4 BE), channel_id(4 BE)]`.
pub const DC_HEADER_LEN: usize = 12;
/// DataChannel frame flag indicating binary payload (unset = UTF-8 text).
pub const DC_FLAG_BINARY: u8 = 1 << 0;

/// Explicit codec identifier carried in byte 3 of the binary media header.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CodecId {
  #[default]
  Unknown = 0,
  Vp8 = 1,
  Vp9 = 2,
  H264 = 3,
  Av1 = 4,
  Opus = 5,
}

impl CodecId {
  pub fn from_u8(value: u8) -> Self {
    match value {
      1 => Self::Vp8,
      2 => Self::Vp9,
      3 => Self::H264,
      4 => Self::Av1,
      5 => Self::Opus,
      _ => Self::Unknown,
    }
  }

  pub fn as_u8(self) -> u8 {
    self as u8
  }

  /// Maps an RTP/WebRTC MIME type (e.g. `"video/VP8"`, `"video/H264"`,
  /// `"audio/opus"`) to its wire `CodecId`.
  pub fn from_mime_type(mime: &str) -> Self {
    let base = mime.split(';').next().unwrap_or(mime).trim();
    let subtype = base.rsplit('/').next().unwrap_or(base).to_ascii_lowercase();
    match subtype.as_str() {
      "vp8" => Self::Vp8,
      "vp9" => Self::Vp9,
      "h264" | "avc" | "avc1" => Self::H264,
      "av1" | "av01" => Self::Av1,
      "opus" => Self::Opus,
      _ => Self::Unknown,
    }
  }
}

/// Maximum Native Messaging JSON payload allowed by Chrome (1 MiB).
const MAX_NATIVE_MESSAGE_LEN: usize = 1024 * 1024;

/// Handshake emitted on stdout when the bridge binds its WebSocket server.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadyMessage {
  #[serde(rename = "type")]
  pub msg_type: String,
  pub ws_url: String,
  pub token: String,
  pub version: String,
  pub engine: String,
}

impl ReadyMessage {
  pub fn new(ws_url: String, token: String) -> Self {
    Self {
      msg_type: "ready".to_string(),
      ws_url,
      token,
      version: BRIDGE_VERSION.to_string(),
      engine: ENGINE_NAME.to_string(),
    }
  }
}

/// Generates a 256-bit cryptographically random hex token (64 lowercase hex chars).
pub fn generate_token_hex() -> io::Result<String> {
  let mut bytes = [0u8; 32];
  getrandom::getrandom(&mut bytes)
    .map_err(|e| io::Error::other(format!("CSPRNG failed: {e}")))?;
  let mut out = String::with_capacity(64);
  for b in bytes {
    use std::fmt::Write as _;
    let _ = write!(&mut out, "{b:02x}");
  }
  Ok(out)
}

/// Constant-time byte comparison for bearer token verification.
pub fn constant_time_eq(a: &str, b: &str) -> bool {
  let a = a.as_bytes();
  let b = b.as_bytes();
  if a.len() != b.len() {
    return false;
  }
  let mut diff = 0u8;
  for (&x, &y) in a.iter().zip(b.iter()) {
    diff |= x ^ y;
  }
  diff == 0
}

/// Writes one Chrome Native Messaging frame (4-byte LE length + UTF-8 JSON).
pub fn write_native_message<W: Write, T: Serialize>(
  writer: &mut W,
  msg: &T,
) -> io::Result<()> {
  let payload = serde_json::to_vec(msg)
    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
  let len = u32::try_from(payload.len())
    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "message too large"))?;
  writer.write_all(&len.to_le_bytes())?;
  writer.write_all(&payload)?;
  writer.flush()
}

/// Reads one Chrome Native Messaging frame. Returns `Ok(None)` on clean EOF.
pub fn read_native_message<R: Read>(reader: &mut R) -> io::Result<Option<Value>> {
  let mut len_buf = [0u8; 4];
  match reader.read_exact(&mut len_buf) {
    Ok(()) => {}
    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
    Err(e) => return Err(e),
  }
  let len = u32::from_le_bytes(len_buf) as usize;
  if len == 0 || len > MAX_NATIVE_MESSAGE_LEN {
    return Err(io::Error::new(
      io::ErrorKind::InvalidData,
      format!("invalid native message length: {len}"),
    ));
  }
  let mut buf = vec![0u8; len];
  reader.read_exact(&mut buf)?;
  let val = serde_json::from_slice(&buf)
    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
  Ok(Some(val))
}

/// Accepts either a single URL string or a list of URLs in `RTCIceServer.urls`.
#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub enum StringOrVec {
  One(String),
  Many(Vec<String>),
}

impl StringOrVec {
  pub fn into_vec(self) -> Vec<String> {
    match self {
      Self::One(s) => vec![s],
      Self::Many(v) => v,
    }
  }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IceServerInput {
  pub urls: StringOrVec,
  #[serde(default)]
  pub username: Option<String>,
  #[serde(default)]
  pub credential: Option<String>,
}

/// `RTCConfiguration` subset accepted by `createPeer`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerConfigInput {
  #[serde(default)]
  pub ice_servers: Vec<IceServerInput>,
  #[serde(default)]
  pub ice_transport_policy: Option<String>,
  #[serde(default)]
  pub bundle_policy: Option<String>,
  #[serde(default)]
  pub rtcp_mux_policy: Option<String>,
}

impl PeerConfigInput {
  pub fn into_config_arg(self) -> ConfigArg {
    let ice_servers = self
      .ice_servers
      .into_iter()
      .map(|s| IceServerArg {
        urls: s.urls.into_vec(),
        username: s.username,
        credential: s.credential,
      })
      .collect();
    ConfigArg {
      ice_servers,
      ice_transport_policy: self
        .ice_transport_policy
        .unwrap_or_else(|| "all".to_string()),
      bundle_policy: self.bundle_policy,
      certificates: Vec::new(),
      network: None,
    }
  }
}

/// Client-to-bridge JSON control message.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientEnvelope {
  #[serde(default)]
  pub req_id: Option<u64>,
  #[serde(flatten)]
  pub request: ClientRequest,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ClientRequest {
  Auth {
    token: String,
  },
  Hello {
    #[serde(default)]
    origin: Option<String>,
    #[serde(default, rename = "tabId")]
    tab_id: Option<u32>,
  },
  CreatePeer {
    #[serde(rename = "peerId")]
    peer_id: u32,
    #[serde(default)]
    config: Option<PeerConfigInput>,
  },
  ClosePeer {
    #[serde(rename = "peerId")]
    peer_id: u32,
  },
  CreateOffer {
    #[serde(rename = "peerId")]
    peer_id: u32,
    #[serde(default, rename = "iceRestart")]
    ice_restart: bool,
  },
  CreateAnswer {
    #[serde(rename = "peerId")]
    peer_id: u32,
  },
  SetLocalDescription {
    #[serde(rename = "peerId")]
    peer_id: u32,
    #[serde(rename = "sdpType")]
    sdp_type: String,
    sdp: String,
  },
  SetRemoteDescription {
    #[serde(rename = "peerId")]
    peer_id: u32,
    #[serde(rename = "sdpType")]
    sdp_type: String,
    sdp: String,
  },
  AddIceCandidate {
    #[serde(rename = "peerId")]
    peer_id: u32,
    #[serde(default)]
    candidate: String,
    #[serde(default, rename = "sdpMid")]
    sdp_mid: Option<String>,
    #[serde(default, rename = "sdpMLineIndex")]
    sdp_m_line_index: Option<u16>,
    #[serde(default, rename = "usernameFragment")]
    username_fragment: Option<String>,
  },
  CreateDataChannel {
    #[serde(rename = "peerId")]
    peer_id: u32,
    label: String,
    #[serde(default = "default_true")]
    ordered: bool,
    #[serde(default, rename = "maxPacketLifeTime")]
    max_packet_life_time: Option<u16>,
    #[serde(default, rename = "maxRetransmits")]
    max_retransmits: Option<u16>,
    #[serde(default)]
    protocol: String,
    #[serde(default)]
    negotiated: bool,
    #[serde(default)]
    id: Option<u16>,
    #[serde(default = "default_priority")]
    priority: u16,
  },
  SendDataChannel {
    #[serde(rename = "peerId")]
    peer_id: u32,
    #[serde(rename = "channelId")]
    channel_id: u32,
    data: String,
    #[serde(default)]
    binary: bool,
  },
  CloseDataChannel {
    #[serde(rename = "peerId")]
    peer_id: u32,
    #[serde(rename = "channelId")]
    channel_id: u32,
  },
  AddTransceiver {
    #[serde(rename = "peerId")]
    peer_id: u32,
    kind: String,
    #[serde(default)]
    direction: Option<String>,
    #[serde(default, rename = "trackId")]
    track_id: Option<String>,
    #[serde(default, rename = "trackLabel")]
    track_label: Option<String>,
    #[serde(default, rename = "streamIds")]
    stream_ids: Vec<String>,
    #[serde(default)]
    codec: Option<CodecArg>,
    #[serde(default, rename = "addTrack")]
    add_track: bool,
  },
  SetTransceiverDirection {
    #[serde(rename = "peerId")]
    peer_id: u32,
    #[serde(rename = "transceiverIdx")]
    transceiver_idx: u32,
    direction: String,
  },
  StopTransceiver {
    #[serde(rename = "peerId")]
    peer_id: u32,
    #[serde(rename = "transceiverIdx")]
    transceiver_idx: u32,
  },
  RequestKeyFrame {
    #[serde(rename = "peerId")]
    peer_id: u32,
    #[serde(rename = "transceiverIdx")]
    transceiver_idx: u32,
  },
  GetStats {
    #[serde(rename = "peerId")]
    peer_id: u32,
  },
  ListPeers,
}

fn default_true() -> bool {
  true
}

fn default_priority() -> u16 {
  256
}

/// Structured error returned on a failed RPC response.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcError {
  pub kind: String,
  pub message: String,
}

impl From<rtci_host::Error> for RpcError {
  fn from(err: rtci_host::Error) -> Self {
    Self {
      kind: err.kind().name().to_string(),
      message: err.message().to_string(),
    }
  }
}

impl RpcError {
  pub fn new(kind: impl Into<String>, message: impl Into<String>) -> Self {
    Self {
      kind: kind.into(),
      message: message.into(),
    }
  }
}

/// Bridge-to-client RPC response.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerResponse {
  #[serde(rename = "type")]
  pub msg_type: &'static str,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub req_id: Option<u64>,
  pub ok: bool,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub result: Option<Value>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub error: Option<RpcError>,
}

impl ServerResponse {
  pub fn ok(req_id: Option<u64>, result: Value) -> Self {
    Self {
      msg_type: "response",
      req_id,
      ok: true,
      result: Some(result),
      error: None,
    }
  }

  pub fn err(req_id: Option<u64>, error: RpcError) -> Self {
    Self {
      msg_type: "response",
      req_id,
      ok: false,
      result: None,
      error: Some(error),
    }
  }
}

/// Bridge-to-client asynchronous event frame.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerEvent {
  #[serde(rename = "type")]
  pub msg_type: &'static str,
  pub peer_id: u32,
  pub event: &'static str,
  #[serde(flatten)]
  pub data: Value,
}

impl ServerEvent {
  pub fn new(peer_id: u32, event: &'static str, data: Value) -> Self {
    Self {
      msg_type: "event",
      peer_id,
      event,
      data,
    }
  }
}

/// Live telemetry snapshot for `listPeers` (displayed in the extension popup HUD).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerSummary {
  pub session_id: u64,
  pub peer_id: u32,
  pub origin: Option<String>,
  pub tab_id: Option<u32>,
  pub connection_state: String,
  pub ice_connection_state: String,
  pub ice_gathering_state: String,
  pub signaling_state: String,
  pub dtls_state: String,
  pub sctp_state: String,
  pub data_channels: usize,
  pub transceivers: usize,
  pub selected_pair: Option<String>,
}

/// Decoded header of a binary WebSocket media frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MediaFrameHeader {
  pub kind: u8,
  pub flags: u8,
  pub codec_id: CodecId,
  pub peer_id: u32,
  pub transceiver_idx: u32,
  pub timestamp: u32,
}

impl MediaFrameHeader {
  pub fn is_keyframe(&self) -> bool {
    (self.flags & MEDIA_FLAG_KEYFRAME) != 0
  }
}

/// Encodes an encoded media frame into a zero-base64 binary WS payload.
pub fn encode_media_frame(header: MediaFrameHeader, payload: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(MEDIA_HEADER_LEN + payload.len());
  out.push(MEDIA_MAGIC);
  out.push(header.kind);
  out.push(header.flags);
  out.push(header.codec_id.as_u8());
  out.extend_from_slice(&header.peer_id.to_be_bytes());
  out.extend_from_slice(&header.transceiver_idx.to_be_bytes());
  out.extend_from_slice(&header.timestamp.to_be_bytes());
  out.extend_from_slice(payload);
  out
}

/// Decodes a binary WebSocket media frame into `(header, payload_slice)`.
pub fn decode_media_frame(buf: &[u8]) -> Option<(MediaFrameHeader, &[u8])> {
  if buf.len() < MEDIA_HEADER_LEN || buf[0] != MEDIA_MAGIC {
    return None;
  }
  let kind = buf[1];
  let flags = buf[2];
  let codec_id = CodecId::from_u8(buf[3]);
  let peer_id = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
  let transceiver_idx = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
  let timestamp = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
  Some((
    MediaFrameHeader {
      kind,
      flags,
      codec_id,
      peer_id,
      transceiver_idx,
      timestamp,
    },
    &buf[MEDIA_HEADER_LEN..],
  ))
}

/// Decoded header of a binary WebSocket `RTCDataChannel` frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DataChannelFrameHeader {
  pub flags: u8,
  pub peer_id: u32,
  pub channel_id: u32,
}

impl DataChannelFrameHeader {
  pub fn is_binary(&self) -> bool {
    (self.flags & DC_FLAG_BINARY) != 0
  }
}

/// Encodes a binary WebSocket `RTCDataChannel` frame (zero-base64).
pub fn encode_dc_frame(header: DataChannelFrameHeader, payload: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(DC_HEADER_LEN + payload.len());
  out.push(DC_MAGIC);
  out.push(header.flags);
  out.push(0);
  out.push(0);
  out.extend_from_slice(&header.peer_id.to_be_bytes());
  out.extend_from_slice(&header.channel_id.to_be_bytes());
  out.extend_from_slice(payload);
  out
}

/// Decodes a binary WebSocket `RTCDataChannel` frame into `(header, payload_slice)`.
pub fn decode_dc_frame(buf: &[u8]) -> Option<(DataChannelFrameHeader, &[u8])> {
  if buf.len() < DC_HEADER_LEN || buf[0] != DC_MAGIC {
    return None;
  }
  let flags = buf[1];
  let peer_id = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
  let channel_id = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
  Some((
    DataChannelFrameHeader {
      flags,
      peer_id,
      channel_id,
    },
    &buf[DC_HEADER_LEN..],
  ))
}

/// Computes frame duration in milliseconds from two 32-bit RTP timestamps,
/// handling unsigned 32-bit wraparound cleanly and clamping to sane bounds.
pub fn compute_frame_duration_ms(
  kind: u8,
  prev_ts: Option<u32>,
  curr_ts: u32,
) -> f64 {
  let (default_ms, clock_rate, min_ms, max_ms) = match kind {
    MEDIA_KIND_AUDIO => (20.0, 48_000.0, 2.5, 120.0),
    _ => (33.333, 90_000.0, 1.0, 1000.0),
  };
  let Some(prev) = prev_ts else {
    return default_ms;
  };
  let delta = curr_ts.wrapping_sub(prev) as i32;
  if delta <= 0 {
    return default_ms;
  }
  let ms = (delta as f64) * 1000.0 / clock_rate;
  ms.clamp(min_ms, max_ms)
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn media_frame_roundtrip_with_codec_id() {
    for (codec_id, expected_byte) in [
      (CodecId::Unknown, 0u8),
      (CodecId::Vp8, 1),
      (CodecId::Vp9, 2),
      (CodecId::H264, 3),
      (CodecId::Av1, 4),
      (CodecId::Opus, 5),
    ] {
      let hdr = MediaFrameHeader {
        kind: MEDIA_KIND_VIDEO,
        flags: MEDIA_FLAG_KEYFRAME,
        codec_id,
        peer_id: 42,
        transceiver_idx: 3,
        timestamp: 90_000,
      };
      let payload = b"\x00\x01\x02vp8frame";
      let encoded = encode_media_frame(hdr, payload);
      assert_eq!(encoded.len(), MEDIA_HEADER_LEN + payload.len());
      assert_eq!(encoded[3], expected_byte);
      let (decoded, body) = decode_media_frame(&encoded).expect("valid header");
      assert_eq!(decoded, hdr);
      assert_eq!(decoded.codec_id, codec_id);
      assert!(decoded.is_keyframe());
      assert_eq!(body, payload);
    }
  }

  #[test]
  fn codec_id_from_mime_type() {
    assert_eq!(CodecId::from_mime_type("video/VP8"), CodecId::Vp8);
    assert_eq!(CodecId::from_mime_type("video/vp9; profile-id=0"), CodecId::Vp9);
    assert_eq!(CodecId::from_mime_type("video/H264"), CodecId::H264);
    assert_eq!(CodecId::from_mime_type("video/AV1"), CodecId::Av1);
    assert_eq!(CodecId::from_mime_type("audio/opus"), CodecId::Opus);
    assert_eq!(CodecId::from_mime_type("audio/PCMU"), CodecId::Unknown);
    assert_eq!(CodecId::from_u8(99), CodecId::Unknown);
  }

  #[test]
  fn dc_frame_roundtrip() {
    let hdr = DataChannelFrameHeader {
      flags: DC_FLAG_BINARY,
      peer_id: 7,
      channel_id: 19,
    };
    let payload = [0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x42];
    let encoded = encode_dc_frame(hdr, &payload);
    assert_eq!(encoded.len(), DC_HEADER_LEN + payload.len());
    assert_eq!(encoded[0], DC_MAGIC);
    let (decoded, body) = decode_dc_frame(&encoded).expect("valid dc header");
    assert_eq!(decoded, hdr);
    assert!(decoded.is_binary());
    assert_eq!(body, &payload);

    // Text flag unset
    let text_hdr = DataChannelFrameHeader {
      flags: 0,
      peer_id: 1,
      channel_id: 2,
    };
    let enc_text = encode_dc_frame(text_hdr, b"hello");
    let (dec_text, text_body) = decode_dc_frame(&enc_text).expect("valid text dc");
    assert!(!dec_text.is_binary());
    assert_eq!(text_body, b"hello");

    // Reject wrong magic or truncated buffer
    assert!(decode_dc_frame(&encoded[..DC_HEADER_LEN - 1]).is_none());
    let mut bad = encoded.clone();
    bad[0] = MEDIA_MAGIC;
    assert!(decode_dc_frame(&bad).is_none());
  }

  #[test]
  fn frame_duration_handles_32bit_wraparound() {
    // Default when no previous timestamp
    assert!((compute_frame_duration_ms(MEDIA_KIND_VIDEO, None, 90_000) - 33.333).abs() < 0.01);
    assert!((compute_frame_duration_ms(MEDIA_KIND_AUDIO, None, 48_000) - 20.0).abs() < 0.01);

    // 60 fps video (1500 ticks at 90 kHz = 16.667 ms)
    let d60 = compute_frame_duration_ms(MEDIA_KIND_VIDEO, Some(90_000), 91_500);
    assert!((d60 - 16.6667).abs() < 0.01, "d60={d60}");

    // 15 fps video (6000 ticks at 90 kHz = 66.667 ms)
    let d15 = compute_frame_duration_ms(MEDIA_KIND_VIDEO, Some(90_000), 96_000);
    assert!((d15 - 66.6667).abs() < 0.01, "d15={d15}");

    // 32-bit unsigned wraparound across u32::MAX (0xFFFF_F800 + 3000 = 0x0000_03B8)
    let prev = 0xFFFF_F800u32;
    let curr = prev.wrapping_add(3000);
    let wrapped = compute_frame_duration_ms(MEDIA_KIND_VIDEO, Some(prev), curr);
    assert!((wrapped - 33.3333).abs() < 0.01, "wrapped={wrapped}");

    // Audio 20 ms across wraparound (960 ticks at 48 kHz)
    let aprev = u32::MAX - 200;
    let acurr = aprev.wrapping_add(960);
    let awrapped = compute_frame_duration_ms(MEDIA_KIND_AUDIO, Some(aprev), acurr);
    assert!((awrapped - 20.0).abs() < 0.01, "awrapped={awrapped}");

    // Large gap clamped to 1000 ms for video
    let clamped = compute_frame_duration_ms(MEDIA_KIND_VIDEO, Some(0), 90_000 * 5);
    assert_eq!(clamped, 1000.0);
  }

  #[test]
  fn native_messaging_framing_roundtrip() {
    let msg = ReadyMessage::new(
      "ws://127.0.0.1:9477/ws".to_string(),
      "abc123".to_string(),
    );
    let mut buf = Vec::new();
    write_native_message(&mut buf, &msg).unwrap();
    let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    assert_eq!(len, buf.len() - 4);
    let mut cursor = io::Cursor::new(buf);
    let parsed = read_native_message(&mut cursor).unwrap().unwrap();
    assert_eq!(parsed["type"], "ready");
    assert_eq!(parsed["wsUrl"], "ws://127.0.0.1:9477/ws");
    assert_eq!(parsed["token"], "abc123");
    assert!(read_native_message(&mut cursor).unwrap().is_none());
  }

  #[test]
  fn token_generation_and_constant_time_eq() {
    let t1 = generate_token_hex().unwrap();
    let t2 = generate_token_hex().unwrap();
    assert_eq!(t1.len(), 64);
    assert_ne!(t1, t2);
    assert!(constant_time_eq(&t1, &t1));
    assert!(!constant_time_eq(&t1, &t2));
    assert!(!constant_time_eq(&t1, "short"));
  }
}
