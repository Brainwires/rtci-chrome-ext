// Copyright 2026 Brainwires. MIT OR Apache-2.0.

//! Per-WebSocket-connection session and `rtci_host::Peer` lifecycle management.
//!
//! All types in this module run on the single-threaded Tokio `LocalSet` that
//! hosts `rtci_host::Peer`.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use rtci_host::media_types::{TrackArg, TransceiverArg};
use rtci_host::{
  DataChannelArg, JsEvent, NetGate, NetIo, Peer, PeerOptions, PlainNetIo,
  Reach, Verdict,
};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, trace, warn};

use crate::protocol::{
  ClientEnvelope, ClientRequest, CodecId, DC_FLAG_BINARY, DC_MAGIC,
  DataChannelFrameHeader, MEDIA_FLAG_KEYFRAME, MEDIA_KIND_AUDIO,
  MEDIA_KIND_VIDEO, MEDIA_MAGIC, MediaFrameHeader, PeerSummary, RpcError,
  ServerEvent, ServerResponse, compute_frame_duration_ms, decode_dc_frame,
  decode_media_frame, encode_dc_frame, encode_media_frame,
};

/// Bounded capacity for control / RPC / DataChannel messages per WS session.
pub const WS_CONTROL_CHANNEL_CAPACITY: usize = 512;
/// Bounded capacity for droppable media frames per WS session.
pub const WS_MEDIA_CHANNEL_CAPACITY: usize = 256;
/// Slots reserved in the media channel for keyframes & audio so delta frames
/// shed load first under backpressure.
const WS_MEDIA_DELTA_HEADROOM: usize = 32;
/// Interval for sampling GCC outgoing bitrate estimates from `peer.stats()`.
const BWE_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Split bounded outbound WebSocket sender: control/RPC/DataChannel messages
/// use a dedicated bounded queue with priority over droppable media frames.
#[derive(Clone)]
pub struct WsSender {
  control_tx: mpsc::Sender<Message>,
  media_tx: mpsc::Sender<Message>,
}

/// Receiver half paired with [`WsSender`].
pub struct WsReceiver {
  pub control_rx: mpsc::Receiver<Message>,
  pub media_rx: mpsc::Receiver<Message>,
}

/// Creates a bounded priority-separated outbound WebSocket channel pair.
pub fn ws_channel() -> (WsSender, WsReceiver) {
  let (control_tx, control_rx) = mpsc::channel(WS_CONTROL_CHANNEL_CAPACITY);
  let (media_tx, media_rx) = mpsc::channel(WS_MEDIA_CHANNEL_CAPACITY);
  (
    WsSender {
      control_tx,
      media_tx,
    },
    WsReceiver {
      control_rx,
      media_rx,
    },
  )
}

impl WsSender {
  /// Non-blocking control send for synchronous request/cleanup paths.
  pub fn try_send_control(&self, msg: Message) -> bool {
    match self.control_tx.try_send(msg) {
      Ok(()) => true,
      Err(mpsc::error::TrySendError::Full(_)) => {
        warn!("WS control outbound queue full; dropping control frame");
        false
      }
      Err(mpsc::error::TrySendError::Closed(_)) => false,
    }
  }

  /// Async backpressured control send for the per-peer event pump.
  pub async fn send_control(&self, msg: Message) -> bool {
    self.control_tx.send(msg).await.is_ok()
  }

  /// Serializes `value` as JSON and enqueues it on the control channel without
  /// blocking.
  pub fn try_send_json_control<T: serde::Serialize>(&self, value: &T) {
    match serde_json::to_string(value) {
      Ok(text) => {
        self.try_send_control(Message::Text(text.into()));
      }
      Err(e) => {
        warn!("failed to serialize WS message: {e}");
      }
    }
  }

  /// Serializes `value` as JSON and awaits space in the bounded control queue.
  pub async fn send_json_control<T: serde::Serialize>(&self, value: &T) {
    match serde_json::to_string(value) {
      Ok(text) => {
        let _ = self.send_control(Message::Text(text.into())).await;
      }
      Err(e) => {
        warn!("failed to serialize WS message: {e}");
      }
    }
  }

  /// Enqueues a binary media frame with bounded drop-on-congestion semantics.
  /// Droppable delta video frames shed load early once fewer than
  /// `WS_MEDIA_DELTA_HEADROOM` slots remain so keyframes and audio get through.
  pub fn try_send_media(&self, msg: Message, is_droppable_delta: bool) -> bool {
    if is_droppable_delta && self.media_tx.capacity() <= WS_MEDIA_DELTA_HEADROOM
    {
      trace!("dropping delta media frame under WS backpressure");
      return false;
    }
    match self.media_tx.try_send(msg) {
      Ok(()) => true,
      Err(mpsc::error::TrySendError::Full(_)) => {
        trace!("WS media outbound queue full; dropping media frame");
        false
      }
      Err(mpsc::error::TrySendError::Closed(_)) => false,
    }
  }
}

/// Permissive synchronous `NetGate` for the local Chrome bridge.
#[derive(Debug, Default)]
pub struct AllowAllGate;

impl NetGate for AllowAllGate {
  fn decide(&self, _reach: &Reach) -> Option<Verdict> {
    Some(Verdict::Allow)
  }

  fn interfaces(&self) -> Option<Verdict> {
    Some(Verdict::Allow)
  }
}

/// Shared state across all WebSocket sessions on the `LocalSet`.
pub struct BridgeState {
  next_session_id: u64,
  sessions: HashMap<u64, Rc<RefCell<Session>>>,
  gate: Rc<dyn NetGate>,
  io: Rc<dyn NetIo>,
  tls: Option<Arc<rustls::ClientConfig>>,
}

impl Default for BridgeState {
  fn default() -> Self {
    Self::new()
  }
}

impl BridgeState {
  pub fn new() -> Self {
    Self {
      next_session_id: 1,
      sessions: HashMap::new(),
      gate: Rc::new(AllowAllGate),
      io: Rc::new(PlainNetIo),
      tls: None,
    }
  }

  pub fn add_session(
    &mut self,
    origin: Option<String>,
    tab_id: Option<u32>,
    out_tx: WsSender,
  ) -> (u64, Rc<RefCell<Session>>) {
    let id = self.next_session_id;
    self.next_session_id += 1;
    let session = Rc::new(RefCell::new(Session::new(id, origin, tab_id, out_tx)));
    self.sessions.insert(id, session.clone());
    (id, session)
  }

  pub fn remove_session(&mut self, session_id: u64) {
    if let Some(session) = self.sessions.remove(&session_id) {
      session.borrow_mut().close_all();
    }
  }

  pub fn list_all_peers(&self) -> Vec<PeerSummary> {
    let mut out = Vec::new();
    for session in self.sessions.values() {
      let s = session.borrow();
      for entry in s.peers.values() {
        let e = entry.borrow();
        let selected_pair = e.peer.selected_pair().map(|(l, r)| {
          let proto = if e.peer.selected_is_tcp() { "tcp" } else { "udp" };
          format!("{l} -> {r} ({proto})")
        });
        let transceivers = e
          .peer
          .transceivers()
          .map(|t| t.len())
          .unwrap_or(0);
        out.push(PeerSummary {
          session_id: s.id,
          peer_id: e.peer_id,
          origin: s.origin.clone(),
          tab_id: s.tab_id,
          connection_state: e.connection_state.clone(),
          ice_connection_state: e.ice_connection_state.clone(),
          ice_gathering_state: e.ice_gathering_state.clone(),
          signaling_state: e.signaling_state.clone(),
          dtls_state: e.dtls_state.clone(),
          sctp_state: e.sctp_state.clone(),
          data_channels: e.active_channels.len(),
          transceivers,
          selected_pair,
        });
      }
    }
    out.sort_by_key(|p| (p.session_id, p.peer_id));
    out
  }

  pub fn peer_count(&self) -> usize {
    self
      .sessions
      .values()
      .map(|s| s.borrow().peers.len())
      .sum()
  }

  pub fn close_all(&mut self) {
    for (_, session) in self.sessions.drain() {
      session.borrow_mut().close_all();
    }
  }

  fn tls_config(&mut self) -> Result<Arc<rustls::ClientConfig>, RpcError> {
    if let Some(cfg) = &self.tls {
      return Ok(cfg.clone());
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let roots = rustls::RootCertStore {
      roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let cfg = rustls::ClientConfig::builder_with_provider(provider)
      .with_safe_default_protocol_versions()
      .map_err(|e| RpcError::new("OperationError", format!("TLS init failed: {e}")))?
      .with_root_certificates(roots)
      .with_no_client_auth();
    let arc = Arc::new(cfg);
    self.tls = Some(arc.clone());
    Ok(arc)
  }
}

#[derive(Clone, Copy, Debug)]
enum PendingOpKind {
  SetRemoteDescription,
  AddIceCandidate,
}

#[derive(Clone, Copy, Debug)]
struct PendingOp {
  req_id: Option<u64>,
  kind: PendingOpKind,
}

struct PeerEntry {
  peer_id: u32,
  peer: Rc<Peer>,
  connection_state: String,
  ice_connection_state: String,
  ice_gathering_state: String,
  signaling_state: String,
  dtls_state: String,
  sctp_state: String,
  local_channels: HashSet<u32>,
  active_channels: HashSet<u32>,
  announced_remote_tracks: HashSet<u32>,
  pending_ops: HashMap<u32, PendingOp>,
  last_tx_rtp_ts: HashMap<u32, u32>,
}

impl PeerEntry {
  fn new(peer_id: u32, peer: Rc<Peer>) -> Self {
    Self {
      peer_id,
      peer,
      connection_state: "new".to_string(),
      ice_connection_state: "new".to_string(),
      ice_gathering_state: "new".to_string(),
      signaling_state: "stable".to_string(),
      dtls_state: "new".to_string(),
      sctp_state: "connecting".to_string(),
      local_channels: HashSet::new(),
      active_channels: HashSet::new(),
      announced_remote_tracks: HashSet::new(),
      pending_ops: HashMap::new(),
      last_tx_rtp_ts: HashMap::new(),
    }
  }
}

/// One connected WebSocket client (e.g. a Chrome tab or the popup HUD).
pub struct Session {
  pub id: u64,
  pub origin: Option<String>,
  pub tab_id: Option<u32>,
  out_tx: WsSender,
  peers: HashMap<u32, Rc<RefCell<PeerEntry>>>,
}

impl Session {
  pub fn new(
    id: u64,
    origin: Option<String>,
    tab_id: Option<u32>,
    out_tx: WsSender,
  ) -> Self {
    Self {
      id,
      origin,
      tab_id,
      out_tx,
      peers: HashMap::new(),
    }
  }

  fn send_json<T: serde::Serialize>(&self, value: &T) {
    self.out_tx.try_send_json_control(value);
  }

  fn get_peer(&self, peer_id: u32) -> Result<Rc<RefCell<PeerEntry>>, RpcError> {
    self
      .peers
      .get(&peer_id)
      .cloned()
      .ok_or_else(|| {
        RpcError::new(
          "InvalidStateError",
          format!("unknown peerId {peer_id}"),
        )
      })
  }

  pub fn close_all(&mut self) {
    let out_tx = self.out_tx.clone();
    for (_, entry) in self.peers.drain() {
      let mut e = entry.borrow_mut();
      e.peer.close();
      for (_, pending) in e.pending_ops.drain() {
        let resp = ServerResponse::err(
          pending.req_id,
          RpcError::new("InvalidStateError", "session closed"),
        );
        out_tx.try_send_json_control(&resp);
      }
    }
  }

  /// Handles an incoming binary WebSocket frame (encoded media or binary
  /// `RTCDataChannel` payload).
  pub fn handle_binary(&self, data: &[u8]) {
    match data.first().copied() {
      Some(MEDIA_MAGIC) => self.handle_media_binary(data),
      Some(DC_MAGIC) => self.handle_dc_binary(data),
      _ => {
        warn!("dropping unrecognized binary WS frame ({} bytes)", data.len());
      }
    }
  }

  /// Injects an incoming binary media frame from Chrome into
  /// `rtci_host::Peer`'s sender packetizer using real monotonic frame durations.
  fn handle_media_binary(&self, data: &[u8]) {
    let Some((hdr, payload)) = decode_media_frame(data) else {
      warn!("dropping malformed binary media frame ({} bytes)", data.len());
      return;
    };
    let Some(entry) = self.peers.get(&hdr.peer_id) else {
      trace!("ignoring media frame for unknown peerId {}", hdr.peer_id);
      return;
    };
    let (peer, has_timestamp, duration_ms) = {
      let mut e = entry.borrow_mut();
      let prev_ts = e.last_tx_rtp_ts.get(&hdr.transceiver_idx).copied();
      let has_ts = prev_ts.is_some() || hdr.timestamp != 0;
      let dur = if has_ts {
        let d = compute_frame_duration_ms(hdr.kind, prev_ts, hdr.timestamp);
        e.last_tx_rtp_ts.insert(hdr.transceiver_idx, hdr.timestamp);
        d
      } else {
        compute_frame_duration_ms(hdr.kind, None, 0)
      };
      (e.peer.clone(), has_ts, dur)
    };
    let res = if has_timestamp {
      peer.write_frame_at(hdr.transceiver_idx, payload, duration_ms, hdr.timestamp)
    } else {
      peer.write_frame(hdr.transceiver_idx, payload, duration_ms)
    };
    if let Err(e) = res {
      debug!(
        peer_id = hdr.peer_id,
        transceiver = hdr.transceiver_idx,
        "write_frame error: {e}"
      );
    }
  }

  /// Handles a zero-base64 fire-and-forget binary `RTCDataChannel` frame.
  fn handle_dc_binary(&self, data: &[u8]) {
    let Some((hdr, payload)) = decode_dc_frame(data) else {
      warn!(
        "dropping malformed binary DataChannel frame ({} bytes)",
        data.len()
      );
      return;
    };
    let Some(entry) = self.peers.get(&hdr.peer_id) else {
      trace!("ignoring DC frame for unknown peerId {}", hdr.peer_id);
      return;
    };
    let peer = entry.borrow().peer.clone();
    if let Err(e) = peer.send(hdr.channel_id, !hdr.is_binary(), payload) {
      debug!(
        peer_id = hdr.peer_id,
        channel_id = hdr.channel_id,
        "binary DC send error: {e}"
      );
    }
  }
}

/// Dispatches one parsed JSON control request for `session`.
pub fn handle_request(
  bridge: &Rc<RefCell<BridgeState>>,
  session: &Rc<RefCell<Session>>,
  envelope: ClientEnvelope,
) {
  let req_id = envelope.req_id;
  match envelope.request {
    ClientRequest::Auth { .. } => {
      // Already authenticated once requests reach this dispatcher.
      session
        .borrow()
        .send_json(&ServerResponse::ok(req_id, json!({ "authenticated": true })));
    }
    ClientRequest::Hello { origin, tab_id } => {
      let mut s = session.borrow_mut();
      if origin.is_some() {
        s.origin = origin;
      }
      if tab_id.is_some() {
        s.tab_id = tab_id;
      }
      let session_id = s.id;
      s.send_json(&ServerResponse::ok(
        req_id,
        json!({ "sessionId": session_id }),
      ));
    }
    ClientRequest::CreatePeer { peer_id, config } => {
      let result = (|| -> Result<Value, RpcError> {
        let cfg_arg = config.unwrap_or_default().into_config_arg();
        let specs = rtci_host::parse_ice_servers(&cfg_arg.ice_servers)?;
        let (gate, io, tls) = {
          let mut b = bridge.borrow_mut();
          let tls = if rtci_host::needs_tls(&specs) {
            Some(b.tls_config()?)
          } else {
            None
          };
          (b.gate.clone(), b.io.clone(), tls)
        };
        let peer = Peer::new(
          PeerOptions {
            ice_servers: specs,
            relay_only: cfg_arg.relay_only(),
            tls,
            certificates: Vec::new(),
            bundle_policy: cfg_arg.bundle_policy(),
            network: None,
            behaviour_profile: Some(rtci_host::BehaviourProfile::Chrome),
            mdns_mode: None,
            ice_candidate_pool_size: 0,
            media_stack: None,
          },
          gate,
          io,
        )?;

        let entry = Rc::new(RefCell::new(PeerEntry::new(peer_id, peer.clone())));
        {
          let mut s = session.borrow_mut();
          if let Some(old) = s.peers.insert(peer_id, entry.clone()) {
            old.borrow().peer.close();
          }
        }

        let out_tx = session.borrow().out_tx.clone();
        spawn_peer_event_pump(peer_id, peer, entry, out_tx);
        Ok(json!({ "peerId": peer_id }))
      })();
      send_rpc_result(&session.borrow(), req_id, result);
    }
    ClientRequest::ClosePeer { peer_id } => {
      let removed = session.borrow_mut().peers.remove(&peer_id);
      if let Some(entry) = removed {
        let mut e = entry.borrow_mut();
        e.peer.close();
        for (_, pending) in e.pending_ops.drain() {
          session.borrow().send_json(&ServerResponse::err(
            pending.req_id,
            RpcError::new("InvalidStateError", "RTCPeerConnection is closed"),
          ));
        }
      }
      session
        .borrow()
        .send_json(&ServerResponse::ok(req_id, json!({ "closed": true })));
    }
    ClientRequest::CreateOffer {
      peer_id,
      ice_restart,
    } => {
      let result = (|| -> Result<Value, RpcError> {
        let entry = session.borrow().get_peer(peer_id)?;
        let peer = entry.borrow().peer.clone();
        let sdp = peer.create_offer(ice_restart)?;
        Ok(json!({ "sdpType": "offer", "sdp": sdp }))
      })();
      send_rpc_result(&session.borrow(), req_id, result);
    }
    ClientRequest::CreateAnswer { peer_id } => {
      let result = (|| -> Result<Value, RpcError> {
        let entry = session.borrow().get_peer(peer_id)?;
        let peer = entry.borrow().peer.clone();
        let sdp = peer.create_answer()?;
        Ok(json!({ "sdpType": "answer", "sdp": sdp }))
      })();
      send_rpc_result(&session.borrow(), req_id, result);
    }
    ClientRequest::SetLocalDescription {
      peer_id,
      sdp_type,
      sdp,
    } => {
      let result = (|| -> Result<Value, RpcError> {
        let entry = session.borrow().get_peer(peer_id)?;
        let peer = entry.borrow().peer.clone();
        peer.set_local_description(&sdp_type, sdp)?;
        let descriptions = peer.descriptions();
        let transceivers = peer.transceivers()?;
        Ok(json!({
          "ok": true,
          "descriptions": descriptions,
          "transceivers": transceivers,
        }))
      })();
      send_rpc_result(&session.borrow(), req_id, result);
    }
    ClientRequest::SetRemoteDescription {
      peer_id,
      sdp_type,
      sdp,
    } => {
      let res = (|| -> Result<(), RpcError> {
        let entry = session.borrow().get_peer(peer_id)?;
        let peer = entry.borrow().peer.clone();
        let op_id = peer.set_remote_description(&sdp_type, sdp)?;
        entry.borrow_mut().pending_ops.insert(
          op_id,
          PendingOp {
            req_id,
            kind: PendingOpKind::SetRemoteDescription,
          },
        );
        Ok(())
      })();
      if let Err(err) = res {
        session.borrow().send_json(&ServerResponse::err(req_id, err));
      }
    }
    ClientRequest::AddIceCandidate {
      peer_id,
      candidate,
      sdp_mid,
      sdp_m_line_index,
      username_fragment,
    } => {
      let res = (|| -> Result<(), RpcError> {
        let entry = session.borrow().get_peer(peer_id)?;
        let peer = entry.borrow().peer.clone();
        let op_id = peer.add_ice_candidate(
          candidate,
          sdp_mid,
          sdp_m_line_index,
          username_fragment,
        )?;
        entry.borrow_mut().pending_ops.insert(
          op_id,
          PendingOp {
            req_id,
            kind: PendingOpKind::AddIceCandidate,
          },
        );
        Ok(())
      })();
      if let Err(err) = res {
        session.borrow().send_json(&ServerResponse::err(req_id, err));
      }
    }
    ClientRequest::CreateDataChannel {
      peer_id,
      label,
      ordered,
      max_packet_life_time,
      max_retransmits,
      protocol,
      negotiated,
      id,
      priority,
    } => {
      let result = (|| -> Result<Value, RpcError> {
        let entry = session.borrow().get_peer(peer_id)?;
        let peer = entry.borrow().peer.clone();
        let arg = DataChannelArg {
          label,
          ordered,
          max_packet_life_time,
          max_retransmits,
          protocol,
          negotiated,
          id,
          priority,
        };
        let init = arg.to_init()?;
        let (channel_id, stream_id) = peer.create_data_channel(&arg.label, init)?;
        {
          let mut e = entry.borrow_mut();
          e.local_channels.insert(channel_id);
          e.active_channels.insert(channel_id);
        }
        Ok(json!({ "channelId": channel_id, "id": stream_id }))
      })();
      send_rpc_result(&session.borrow(), req_id, result);
    }
    ClientRequest::SendDataChannel {
      peer_id,
      channel_id,
      data,
      binary,
    } => {
      let result = (|| -> Result<Value, RpcError> {
        let entry = session.borrow().get_peer(peer_id)?;
        let peer = entry.borrow().peer.clone();
        let payload = if binary {
          BASE64.decode(data.as_bytes()).map_err(|e| {
            RpcError::new("TypeError", format!("invalid base64 payload: {e}"))
          })?
        } else {
          data.into_bytes()
        };
        let buffered = peer.send(channel_id, !binary, &payload)?;
        Ok(json!({ "bufferedAmount": buffered }))
      })();
      if req_id.is_some() {
        send_rpc_result(&session.borrow(), req_id, result);
      } else if let Err(e) = result {
        debug!(
          peer_id,
          channel_id,
          "fire-and-forget sendDataChannel error: {}",
          e.message
        );
      }
    }
    ClientRequest::CloseDataChannel {
      peer_id,
      channel_id,
    } => {
      let result = (|| -> Result<Value, RpcError> {
        let entry = session.borrow().get_peer(peer_id)?;
        let peer = entry.borrow().peer.clone();
        peer.close_data_channel(channel_id);
        Ok(json!({ "ok": true }))
      })();
      send_rpc_result(&session.borrow(), req_id, result);
    }
    ClientRequest::AddTransceiver {
      peer_id,
      kind,
      direction,
      track_id,
      track_label,
      stream_ids,
      codec,
      add_track,
    } => {
      let result = (|| -> Result<Value, RpcError> {
        let entry = session.borrow().get_peer(peer_id)?;
        let peer = entry.borrow().peer.clone();
        let track = track_id.map(|id| TrackArg {
          id,
          label: track_label.unwrap_or_default(),
        });
        let arg = TransceiverArg {
          kind,
          track,
          direction: direction.unwrap_or_else(|| "sendrecv".to_string()),
          streams: stream_ids,
          send_encodings: Vec::new(),
          codec,
          add_track,
        };
        let key = peer.add_transceiver(arg)?;
        // Enable frame assembly on the receiver side of this transceiver too.
        let _ = peer.set_receiver_read_frames(key, true);
        let transceivers = peer.transceivers()?;
        Ok(json!({
          "transceiverIdx": key,
          "transceivers": transceivers,
        }))
      })();
      send_rpc_result(&session.borrow(), req_id, result);
    }
    ClientRequest::SetTransceiverDirection {
      peer_id,
      transceiver_idx,
      direction,
    } => {
      let result = (|| -> Result<Value, RpcError> {
        let entry = session.borrow().get_peer(peer_id)?;
        let peer = entry.borrow().peer.clone();
        peer.set_transceiver_direction(transceiver_idx, &direction)?;
        Ok(json!({ "ok": true }))
      })();
      send_rpc_result(&session.borrow(), req_id, result);
    }
    ClientRequest::StopTransceiver {
      peer_id,
      transceiver_idx,
    } => {
      let result = (|| -> Result<Value, RpcError> {
        let entry = session.borrow().get_peer(peer_id)?;
        let peer = entry.borrow().peer.clone();
        peer.stop_transceiver(transceiver_idx)?;
        Ok(json!({ "ok": true }))
      })();
      send_rpc_result(&session.borrow(), req_id, result);
    }
    ClientRequest::RequestKeyFrame {
      peer_id,
      transceiver_idx,
    } => {
      let result = (|| -> Result<Value, RpcError> {
        let entry = session.borrow().get_peer(peer_id)?;
        let peer = entry.borrow().peer.clone();
        let sent = peer.request_key_frame(transceiver_idx)?;
        Ok(json!({ "sent": sent }))
      })();
      if req_id.is_some() {
        send_rpc_result(&session.borrow(), req_id, result);
      } else if let Err(e) = result {
        debug!(
          peer_id,
          transceiver_idx,
          "requestKeyFrame error: {}",
          e.message
        );
      }
    }
    ClientRequest::GetStats { peer_id } => {
      let result = (|| -> Result<Value, RpcError> {
        let entry = session.borrow().get_peer(peer_id)?;
        let peer = entry.borrow().peer.clone();
        let stats = peer.stats(None)?;
        Ok(json!({ "stats": stats }))
      })();
      send_rpc_result(&session.borrow(), req_id, result);
    }
    ClientRequest::ListPeers => {
      let peers = bridge.borrow().list_all_peers();
      session
        .borrow()
        .send_json(&ServerResponse::ok(req_id, json!({ "peers": peers })));
    }
  }
}

fn send_rpc_result(
  session: &Session,
  req_id: Option<u64>,
  result: Result<Value, RpcError>,
) {
  match result {
    Ok(val) => session.send_json(&ServerResponse::ok(req_id, val)),
    Err(err) => session.send_json(&ServerResponse::err(req_id, err)),
  }
}

/// Extracts the live GCC outgoing bitrate estimate (in bits/sec) from an
/// `RTCStatsReport` JSON slice, preferring the selected/succeeded
/// `candidate-pair`'s `availableOutgoingBitrate` and falling back to an
/// `outbound-rtp` stream's `targetBitrate`.
pub fn extract_outgoing_bitrate_bps(stats: &[Value]) -> Option<u64> {
  let mut selected_pair_bps: Option<u64> = None;
  let mut fallback_pair_bps: Option<u64> = None;
  let mut video_target_bps: Option<u64> = None;
  let mut any_target_bps: Option<u64> = None;

  for entry in stats {
    let Some(ty) = entry.get("type").and_then(Value::as_str) else {
      continue;
    };
    match ty {
      "candidate-pair" => {
        if let Some(bps) = positive_u64(entry.get("availableOutgoingBitrate")) {
          let is_selected = entry
            .get("selected")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || entry
              .get("nominated")
              .and_then(Value::as_bool)
              .unwrap_or(false)
            || entry.get("state").and_then(Value::as_str) == Some("succeeded");
          if is_selected {
            selected_pair_bps = Some(bps);
          } else if fallback_pair_bps.is_none() {
            fallback_pair_bps = Some(bps);
          }
        }
      }
      "outbound-rtp" => {
        if let Some(bps) = positive_u64(entry.get("targetBitrate")) {
          if entry.get("kind").and_then(Value::as_str) == Some("video") {
            video_target_bps = Some(bps);
          } else if any_target_bps.is_none() {
            any_target_bps = Some(bps);
          }
        }
      }
      _ => {}
    }
  }

  selected_pair_bps
    .or(video_target_bps)
    .or(fallback_pair_bps)
    .or(any_target_bps)
}

fn positive_u64(val: Option<&Value>) -> Option<u64> {
  let f = val?.as_f64()?;
  if f.is_finite() && f >= 1.0 {
    Some(f.round() as u64)
  } else {
    None
  }
}

/// Returns true when the outgoing bitrate estimate changed by >= 10% (or is
/// the initial estimate).
pub fn should_emit_bitrate_update(
  last_bps: Option<u64>,
  current_bps: u64,
) -> bool {
  if current_bps == 0 {
    return false;
  }
  let Some(last) = last_bps else {
    return true;
  };
  if last == 0 {
    return true;
  }
  current_bps.abs_diff(last).saturating_mul(10) >= last
}

/// Pumps `rtci_host::JsEvent` batches from `peer` to the WebSocket writer
/// channel and periodically forwards live GCC outgoing bitrate estimates.
fn spawn_peer_event_pump(
  peer_id: u32,
  peer: Rc<Peer>,
  entry: Rc<RefCell<PeerEntry>>,
  out_tx: WsSender,
) {
  tokio::task::spawn_local(async move {
    let mut bwe_tick = tokio::time::interval(BWE_POLL_INTERVAL);
    bwe_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Skip the immediate zero-delay first tick before ICE connects.
    bwe_tick.tick().await;
    let mut last_bitrate_bps: Option<u64> = None;

    loop {
      tokio::select! {
        batch = peer.next_events() => {
          let Some(batch) = batch else {
            break;
          };
          for event in batch {
            dispatch_js_event(peer_id, &peer, &entry, &out_tx, event).await;
          }
        }
        _ = bwe_tick.tick() => {
          if peer.is_closed() {
            break;
          }
          let is_connected = entry.borrow().connection_state == "connected";
          if !is_connected {
            continue;
          }
          if let Ok(stats) = peer.stats(None)
            && let Some(bps) = extract_outgoing_bitrate_bps(&stats)
            && should_emit_bitrate_update(last_bitrate_bps, bps)
          {
            last_bitrate_bps = Some(bps);
            out_tx
              .send_json_control(&ServerEvent::new(
                peer_id,
                "bitrateupdate",
                json!({ "targetBitrateBps": bps }),
              ))
              .await;
          }
        }
      }
    }

    // Fail any remaining pending ops if the peer closed before emitting opdone.
    let leftover: Vec<PendingOp> =
      entry.borrow_mut().pending_ops.drain().map(|(_, p)| p).collect();
    for pending in leftover {
      out_tx.try_send_json_control(&ServerResponse::err(
        pending.req_id,
        RpcError::new("InvalidStateError", "RTCPeerConnection is closed"),
      ));
    }
  });
}

async fn dispatch_js_event(
  peer_id: u32,
  peer: &Rc<Peer>,
  entry: &Rc<RefCell<PeerEntry>>,
  out_tx: &WsSender,
  event: JsEvent,
) {
  match event {
    JsEvent::IceCandidate {
      candidate,
      sdp_mid,
      sdp_m_line_index,
      username_fragment,
      url,
    } => {
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "icecandidate",
          json!({
            "candidate": candidate,
            "sdpMid": sdp_mid,
            "sdpMLineIndex": sdp_m_line_index,
            "usernameFragment": username_fragment,
            "url": url,
          }),
        ))
        .await;
    }
    JsEvent::IceCandidateError {
      address,
      port,
      url,
      error_code,
      error_text,
    } => {
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "icecandidateerror",
          json!({
            "address": address,
            "port": port,
            "url": url,
            "errorCode": error_code,
            "errorText": error_text,
          }),
        ))
        .await;
    }
    JsEvent::SignalingState { state } => {
      entry.borrow_mut().signaling_state = state.clone();
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "signalingstatechange",
          json!({ "state": state }),
        ))
        .await;
    }
    JsEvent::IceGatheringState { state } => {
      entry.borrow_mut().ice_gathering_state = state.clone();
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "icegatheringstatechange",
          json!({ "state": state }),
        ))
        .await;
    }
    JsEvent::IceConnectionState { state } => {
      entry.borrow_mut().ice_connection_state = state.clone();
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "iceconnectionstatechange",
          json!({ "state": state }),
        ))
        .await;
    }
    JsEvent::ConnectionState { state } => {
      entry.borrow_mut().connection_state = state.clone();
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "connectionstatechange",
          json!({ "state": state }),
        ))
        .await;
    }
    JsEvent::DtlsState { state } => {
      entry.borrow_mut().dtls_state = state.clone();
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "dtlsstatechange",
          json!({ "state": state }),
        ))
        .await;
    }
    JsEvent::SctpState { state } => {
      entry.borrow_mut().sctp_state = state.to_string();
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "sctpstatechange",
          json!({ "state": state }),
        ))
        .await;
    }
    JsEvent::NegotiationNeeded => {
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "negotiationneeded",
          json!({}),
        ))
        .await;
    }
    JsEvent::DataChannelOpen {
      channel,
      id,
      label,
      protocol,
      ordered,
      max_packet_life_time,
      max_retransmits,
      negotiated,
      priority,
    } => {
      let is_local = {
        let mut e = entry.borrow_mut();
        e.active_channels.insert(channel);
        if e.local_channels.contains(&channel) {
          true
        } else {
          e.local_channels.insert(channel);
          false
        }
      };
      let event_name = if is_local {
        "datachannelopen"
      } else {
        "datachannel"
      };
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          event_name,
          json!({
            "channelId": channel,
            "id": id,
            "label": label,
            "protocol": protocol,
            "ordered": ordered,
            "maxPacketLifeTime": max_packet_life_time,
            "maxRetransmits": max_retransmits,
            "negotiated": negotiated,
            "priority": priority,
          }),
        ))
        .await;
    }
    JsEvent::DataChannelClosing { channel } => {
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "datachannelclosing",
          json!({ "channelId": channel }),
        ))
        .await;
    }
    JsEvent::DataChannelClose { channel } => {
      entry.borrow_mut().active_channels.remove(&channel);
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "datachannelclose",
          json!({ "channelId": channel }),
        ))
        .await;
    }
    JsEvent::DataChannelError {
      channel,
      error_detail,
      message,
      sctp_cause_code,
      label,
      id,
    } => {
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "datachannelerror",
          json!({
            "channelId": channel,
            "errorDetail": error_detail,
            "message": message,
            "sctpCauseCode": sctp_cause_code,
            "label": label,
            "id": id,
          }),
        ))
        .await;
    }
    JsEvent::DataChannelSent { channel, bytes } => {
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "datachannelsent",
          json!({ "channelId": channel, "bytes": bytes }),
        ))
        .await;
    }
    JsEvent::DataChannelMessage {
      channel,
      text,
      data,
    } => {
      let bytes = data.as_bytes();
      if text {
        let payload = String::from_utf8_lossy(bytes).into_owned();
        out_tx
          .send_json_control(&ServerEvent::new(
            peer_id,
            "datachannelmessage",
            json!({
              "channelId": channel,
              "binary": false,
              "data": payload,
            }),
          ))
          .await;
      } else {
        // Zero-base64 binary WS framing on the reliable control channel.
        let frame = encode_dc_frame(
          DataChannelFrameHeader {
            flags: DC_FLAG_BINARY,
            peer_id,
            channel_id: channel,
          },
          bytes,
        );
        let _ = out_tx.send_control(Message::Binary(frame.into())).await;
      }
    }
    JsEvent::MediaFrame {
      transceiver,
      data,
      key_frame,
      mime_type,
      rtp_timestamp,
      ..
    } => {
      let kind = if mime_type.to_ascii_lowercase().starts_with("audio/") {
        MEDIA_KIND_AUDIO
      } else {
        MEDIA_KIND_VIDEO
      };
      let flags = if key_frame { MEDIA_FLAG_KEYFRAME } else { 0 };
      let codec_id = CodecId::from_mime_type(&mime_type);
      let frame = encode_media_frame(
        MediaFrameHeader {
          kind,
          flags,
          codec_id,
          peer_id,
          transceiver_idx: transceiver,
          timestamp: rtp_timestamp,
        },
        data.as_bytes(),
      );
      let is_droppable_delta = kind == MEDIA_KIND_VIDEO && !key_frame;
      out_tx.try_send_media(Message::Binary(frame.into()), is_droppable_delta);
    }
    JsEvent::EncodedFrame {
      transceiver,
      data,
      key_frame,
      info,
      ..
    } => {
      let kind = if info.mime_type.to_ascii_lowercase().starts_with("audio/") {
        MEDIA_KIND_AUDIO
      } else {
        MEDIA_KIND_VIDEO
      };
      let flags = if key_frame { MEDIA_FLAG_KEYFRAME } else { 0 };
      let codec_id = CodecId::from_mime_type(&info.mime_type);
      let frame = encode_media_frame(
        MediaFrameHeader {
          kind,
          flags,
          codec_id,
          peer_id,
          transceiver_idx: transceiver,
          timestamp: info.rtp_timestamp,
        },
        data.as_bytes(),
      );
      let is_droppable_delta = kind == MEDIA_KIND_VIDEO && !key_frame;
      out_tx.try_send_media(Message::Binary(frame.into()), is_droppable_delta);
    }
    JsEvent::KeyFrameRequest { transceiver } => {
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "keyframerequest",
          json!({ "transceiverIdx": transceiver }),
        ))
        .await;
    }
    JsEvent::TrackMute { transceiver } => {
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "trackmute",
          json!({ "transceiverIdx": transceiver }),
        ))
        .await;
    }
    JsEvent::TrackUnmute {
      transceiver,
      generation,
    } => {
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "trackunmute",
          json!({ "transceiverIdx": transceiver, "generation": generation }),
        ))
        .await;
    }
    JsEvent::TrackResize {
      transceiver,
      width,
      height,
    } => {
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "trackresize",
          json!({
            "transceiverIdx": transceiver,
            "width": width,
            "height": height,
          }),
        ))
        .await;
    }
    JsEvent::Rtp { .. } => {}
    JsEvent::OpDone { op, error } => {
      let err_json = error.as_ref().map(|e| {
        json!({
          "kind": e.kind().name(),
          "message": e.message(),
        })
      });
      out_tx
        .send_json_control(&ServerEvent::new(
          peer_id,
          "opdone",
          json!({
            "op": op,
            "error": err_json,
          }),
        ))
        .await;

      let pending = entry.borrow_mut().pending_ops.remove(&op);
      if let Some(pending) = pending {
        match error {
          Some(err) => {
            out_tx
              .send_json_control(&ServerResponse::err(
                pending.req_id,
                err.into(),
              ))
              .await;
          }
          None => {
            if matches!(pending.kind, PendingOpKind::SetRemoteDescription) {
              emit_new_remote_tracks(peer_id, peer, entry, out_tx).await;
              let descriptions = peer.descriptions();
              let transceivers = peer.transceivers().unwrap_or_default();
              out_tx
                .send_json_control(&ServerResponse::ok(
                  pending.req_id,
                  json!({
                    "ok": true,
                    "descriptions": descriptions,
                    "transceivers": transceivers,
                  }),
                ))
                .await;
            } else {
              out_tx
                .send_json_control(&ServerResponse::ok(
                  pending.req_id,
                  json!({ "ok": true }),
                ))
                .await;
            }
          }
        }
      }
    }
  }
}

/// Checks `peer.transceivers()` after `setRemoteDescription` completes and
/// emits `track` events + enables `set_receiver_read_frames` for any newly
/// discovered remote receiving tracks.
async fn emit_new_remote_tracks(
  peer_id: u32,
  peer: &Rc<Peer>,
  entry: &Rc<RefCell<PeerEntry>>,
  out_tx: &WsSender,
) {
  let Ok(transceivers) = peer.transceivers() else {
    return;
  };
  for t in transceivers {
    let Some(remote) = t.remote else {
      continue;
    };
    if remote.rejected {
      continue;
    }
    if remote.direction != "sendrecv" && remote.direction != "sendonly" {
      continue;
    }
    let newly_seen = entry
      .borrow_mut()
      .announced_remote_tracks
      .insert(t.key);
    if !newly_seen {
      continue;
    }
    let _ = peer.set_receiver_read_frames(t.key, true);
    out_tx
      .send_json_control(&ServerEvent::new(
        peer_id,
        "track",
        json!({
          "transceiverIdx": t.key,
          "kind": t.kind,
          "mid": t.mid,
          "streamIds": remote.streams,
        }),
      ))
      .await;
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn extract_outgoing_bitrate_prefers_selected_candidate_pair() {
    let stats = vec![
      json!({ "type": "candidate-pair", "state": "waiting", "availableOutgoingBitrate": 100_000.0 }),
      json!({ "type": "candidate-pair", "state": "succeeded", "nominated": true, "availableOutgoingBitrate": 1_250_000.0 }),
      json!({ "type": "outbound-rtp", "kind": "video", "targetBitrate": 900_000.0 }),
    ];
    assert_eq!(extract_outgoing_bitrate_bps(&stats), Some(1_250_000));

    let fallback = vec![
      json!({ "type": "outbound-rtp", "kind": "video", "targetBitrate": 650_000.0 }),
    ];
    assert_eq!(extract_outgoing_bitrate_bps(&fallback), Some(650_000));

    let none = vec![
      json!({ "type": "outbound-rtp", "kind": "video", "targetBitrate": 0.0 }),
    ];
    assert_eq!(extract_outgoing_bitrate_bps(&none), None);
  }

  #[test]
  fn bitrate_update_hysteresis_10_percent() {
    assert!(!should_emit_bitrate_update(None, 0));
    assert!(should_emit_bitrate_update(None, 800_000));
    // < 10% change suppressed
    assert!(!should_emit_bitrate_update(Some(1_000_000), 1_050_000));
    assert!(!should_emit_bitrate_update(Some(1_000_000), 920_000));
    // >= 10% change emitted
    assert!(should_emit_bitrate_update(Some(1_000_000), 1_100_000));
    assert!(should_emit_bitrate_update(Some(1_000_000), 900_000));
  }

  #[test]
  fn ws_sender_drops_deltas_under_backpressure_and_preserves_control() {
    let (tx, mut rx) = ws_channel();
    // Fill media channel up to delta headroom threshold
    let delta_limit = WS_MEDIA_CHANNEL_CAPACITY - WS_MEDIA_DELTA_HEADROOM;
    for i in 0..delta_limit {
      assert!(
        tx.try_send_media(Message::Binary(vec![i as u8].into()), true),
        "slot {i} should succeed"
      );
    }
    // Next delta frame is dropped early
    assert!(!tx.try_send_media(Message::Binary(vec![0xFF].into()), true));
    // Keyframes still fit in the reserved headroom
    assert!(tx.try_send_media(Message::Binary(vec![0xAA].into()), false));
    // Control channel is completely unaffected
    assert!(tx.try_send_control(Message::Text("{\"ok\":true}".into())));
    assert!(rx.control_rx.try_recv().is_ok());
    assert!(rx.media_rx.try_recv().is_ok());
  }
}
