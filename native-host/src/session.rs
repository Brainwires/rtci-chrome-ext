// Copyright 2026 Brainwires. MIT OR Apache-2.0.

//! Per-WebSocket-connection session and `rtci_host::Peer` lifecycle management.
//!
//! All types in this module run on the single-threaded Tokio `LocalSet` that
//! hosts `rtci_host::Peer`.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;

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
  ClientEnvelope, ClientRequest, MEDIA_FLAG_KEYFRAME, MEDIA_KIND_AUDIO,
  MEDIA_KIND_VIDEO, MediaFrameHeader, PeerSummary, RpcError, ServerEvent,
  ServerResponse, decode_media_frame, encode_media_frame,
};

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
    out_tx: mpsc::UnboundedSender<Message>,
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
    }
  }
}

/// One connected WebSocket client (e.g. a Chrome tab or the popup HUD).
pub struct Session {
  pub id: u64,
  pub origin: Option<String>,
  pub tab_id: Option<u32>,
  out_tx: mpsc::UnboundedSender<Message>,
  peers: HashMap<u32, Rc<RefCell<PeerEntry>>>,
}

impl Session {
  pub fn new(
    id: u64,
    origin: Option<String>,
    tab_id: Option<u32>,
    out_tx: mpsc::UnboundedSender<Message>,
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
    match serde_json::to_string(value) {
      Ok(text) => {
        let _ = self.out_tx.send(Message::Text(text.into()));
      }
      Err(e) => {
        warn!("failed to serialize WS message: {e}");
      }
    }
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
        send_json_tx(&out_tx, &resp);
      }
    }
  }

  /// Handles an incoming binary media frame from Chrome and injects it into
  /// `rtci_host::Peer`'s sender packetizer.
  pub fn handle_binary(&self, data: &[u8]) {
    let Some((hdr, payload)) = decode_media_frame(data) else {
      warn!("dropping malformed binary media frame ({} bytes)", data.len());
      return;
    };
    let Some(entry) = self.peers.get(&hdr.peer_id) else {
      trace!("ignoring media frame for unknown peerId {}", hdr.peer_id);
      return;
    };
    let peer = entry.borrow().peer.clone();
    let duration_ms = match hdr.kind {
      MEDIA_KIND_AUDIO => 20.0,
      _ => 33.333,
    };
    let res = if hdr.timestamp != 0 {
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
      send_rpc_result(&session.borrow(), req_id, result);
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

fn send_json_tx<T: serde::Serialize>(
  tx: &mpsc::UnboundedSender<Message>,
  value: &T,
) {
  if let Ok(text) = serde_json::to_string(value) {
    let _ = tx.send(Message::Text(text.into()));
  }
}

/// Pumps `rtci_host::JsEvent` batches from `peer` to the WebSocket writer channel.
fn spawn_peer_event_pump(
  peer_id: u32,
  peer: Rc<Peer>,
  entry: Rc<RefCell<PeerEntry>>,
  out_tx: mpsc::UnboundedSender<Message>,
) {
  tokio::task::spawn_local(async move {
    while let Some(batch) = peer.next_events().await {
      for event in batch {
        dispatch_js_event(peer_id, &peer, &entry, &out_tx, event);
      }
    }
    // Fail any remaining pending ops if the peer closed before emitting opdone.
    let leftover: Vec<PendingOp> =
      entry.borrow_mut().pending_ops.drain().map(|(_, p)| p).collect();
    for pending in leftover {
      send_json_tx(
        &out_tx,
        &ServerResponse::err(
          pending.req_id,
          RpcError::new("InvalidStateError", "RTCPeerConnection is closed"),
        ),
      );
    }
  });
}

fn dispatch_js_event(
  peer_id: u32,
  peer: &Rc<Peer>,
  entry: &Rc<RefCell<PeerEntry>>,
  out_tx: &mpsc::UnboundedSender<Message>,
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
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "icecandidate",
          json!({
            "candidate": candidate,
            "sdpMid": sdp_mid,
            "sdpMLineIndex": sdp_m_line_index,
            "usernameFragment": username_fragment,
            "url": url,
          }),
        ),
      );
    }
    JsEvent::IceCandidateError {
      address,
      port,
      url,
      error_code,
      error_text,
    } => {
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "icecandidateerror",
          json!({
            "address": address,
            "port": port,
            "url": url,
            "errorCode": error_code,
            "errorText": error_text,
          }),
        ),
      );
    }
    JsEvent::SignalingState { state } => {
      entry.borrow_mut().signaling_state = state.clone();
      send_json_tx(
        out_tx,
        &ServerEvent::new(peer_id, "signalingstatechange", json!({ "state": state })),
      );
    }
    JsEvent::IceGatheringState { state } => {
      entry.borrow_mut().ice_gathering_state = state.clone();
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "icegatheringstatechange",
          json!({ "state": state }),
        ),
      );
    }
    JsEvent::IceConnectionState { state } => {
      entry.borrow_mut().ice_connection_state = state.clone();
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "iceconnectionstatechange",
          json!({ "state": state }),
        ),
      );
    }
    JsEvent::ConnectionState { state } => {
      entry.borrow_mut().connection_state = state.clone();
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "connectionstatechange",
          json!({ "state": state }),
        ),
      );
    }
    JsEvent::DtlsState { state } => {
      entry.borrow_mut().dtls_state = state.clone();
      send_json_tx(
        out_tx,
        &ServerEvent::new(peer_id, "dtlsstatechange", json!({ "state": state })),
      );
    }
    JsEvent::SctpState { state } => {
      entry.borrow_mut().sctp_state = state.to_string();
      send_json_tx(
        out_tx,
        &ServerEvent::new(peer_id, "sctpstatechange", json!({ "state": state })),
      );
    }
    JsEvent::NegotiationNeeded => {
      send_json_tx(
        out_tx,
        &ServerEvent::new(peer_id, "negotiationneeded", json!({})),
      );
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
      send_json_tx(
        out_tx,
        &ServerEvent::new(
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
        ),
      );
    }
    JsEvent::DataChannelClosing { channel } => {
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "datachannelclosing",
          json!({ "channelId": channel }),
        ),
      );
    }
    JsEvent::DataChannelClose { channel } => {
      entry.borrow_mut().active_channels.remove(&channel);
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "datachannelclose",
          json!({ "channelId": channel }),
        ),
      );
    }
    JsEvent::DataChannelError {
      channel,
      error_detail,
      message,
      sctp_cause_code,
      label,
      id,
    } => {
      send_json_tx(
        out_tx,
        &ServerEvent::new(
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
        ),
      );
    }
    JsEvent::DataChannelSent { channel, bytes } => {
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "datachannelsent",
          json!({ "channelId": channel, "bytes": bytes }),
        ),
      );
    }
    JsEvent::DataChannelMessage {
      channel,
      text,
      data,
    } => {
      let bytes = data.as_bytes();
      let payload = if text {
        String::from_utf8_lossy(bytes).into_owned()
      } else {
        BASE64.encode(bytes)
      };
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "datachannelmessage",
          json!({
            "channelId": channel,
            "binary": !text,
            "data": payload,
          }),
        ),
      );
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
      let frame = encode_media_frame(
        MediaFrameHeader {
          kind,
          flags,
          peer_id,
          transceiver_idx: transceiver,
          timestamp: rtp_timestamp,
        },
        data.as_bytes(),
      );
      let _ = out_tx.send(Message::Binary(frame.into()));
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
      let frame = encode_media_frame(
        MediaFrameHeader {
          kind,
          flags,
          peer_id,
          transceiver_idx: transceiver,
          timestamp: info.rtp_timestamp,
        },
        data.as_bytes(),
      );
      let _ = out_tx.send(Message::Binary(frame.into()));
    }
    JsEvent::KeyFrameRequest { transceiver } => {
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "keyframerequest",
          json!({ "transceiverIdx": transceiver }),
        ),
      );
    }
    JsEvent::TrackMute { transceiver } => {
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "trackmute",
          json!({ "transceiverIdx": transceiver }),
        ),
      );
    }
    JsEvent::TrackUnmute {
      transceiver,
      generation,
    } => {
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "trackunmute",
          json!({ "transceiverIdx": transceiver, "generation": generation }),
        ),
      );
    }
    JsEvent::TrackResize {
      transceiver,
      width,
      height,
    } => {
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "trackresize",
          json!({
            "transceiverIdx": transceiver,
            "width": width,
            "height": height,
          }),
        ),
      );
    }
    JsEvent::Rtp { .. } => {}
    JsEvent::OpDone { op, error } => {
      let err_json = error.as_ref().map(|e| {
        json!({
          "kind": e.kind().name(),
          "message": e.message(),
        })
      });
      send_json_tx(
        out_tx,
        &ServerEvent::new(
          peer_id,
          "opdone",
          json!({
            "op": op,
            "error": err_json,
          }),
        ),
      );

      let pending = entry.borrow_mut().pending_ops.remove(&op);
      if let Some(pending) = pending {
        match error {
          Some(err) => {
            send_json_tx(out_tx, &ServerResponse::err(pending.req_id, err.into()));
          }
          None => {
            if matches!(pending.kind, PendingOpKind::SetRemoteDescription) {
              emit_new_remote_tracks(peer_id, peer, entry, out_tx);
              let descriptions = peer.descriptions();
              let transceivers = peer.transceivers().unwrap_or_default();
              send_json_tx(
                out_tx,
                &ServerResponse::ok(
                  pending.req_id,
                  json!({
                    "ok": true,
                    "descriptions": descriptions,
                    "transceivers": transceivers,
                  }),
                ),
              );
            } else {
              send_json_tx(
                out_tx,
                &ServerResponse::ok(pending.req_id, json!({ "ok": true })),
              );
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
fn emit_new_remote_tracks(
  peer_id: u32,
  peer: &Rc<Peer>,
  entry: &Rc<RefCell<PeerEntry>>,
  out_tx: &mpsc::UnboundedSender<Message>,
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
    send_json_tx(
      out_tx,
      &ServerEvent::new(
        peer_id,
        "track",
        json!({
          "transceiverIdx": t.key,
          "kind": t.kind,
          "mid": t.mid,
          "streamIds": remote.streams,
        }),
      ),
    );
  }
}
