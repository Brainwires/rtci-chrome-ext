// Copyright 2026 Brainwires. MIT OR Apache-2.0.

//! End-to-end integration test for `rtci-chrome-bridge`:
//! spawns the real bridge server on `127.0.0.1:0`, connects two WebSocket
//! clients (simulating two Chrome tabs), negotiates a real `rtci`
//! ICE+DTLS+SCTP PeerConnection, round-trips UTF-8 & binary DataChannel
//! messages, inspects `getStats` and `listPeers`, and shuts down cleanly.

use std::collections::VecDeque;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rtci_chrome_bridge::BridgeHandle;
use rtci_chrome_bridge::protocol::{
  DC_FLAG_BINARY, DataChannelFrameHeader, decode_dc_frame, encode_dc_frame,
  generate_token_hex,
};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

struct WsClient {
  ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
  next_req_id: u64,
  queued_events: VecDeque<Value>,
  queued_binary: VecDeque<Vec<u8>>,
}

impl WsClient {
  async fn connect(url: &str) -> Self {
    let (ws, _) = connect_async(url).await.expect("WS connect");
    Self {
      ws,
      next_req_id: 1,
      queued_events: VecDeque::new(),
      queued_binary: VecDeque::new(),
    }
  }

  async fn send_binary(&mut self, data: Vec<u8>) {
    self
      .ws
      .send(Message::Binary(data.into()))
      .await
      .expect("WS binary send");
  }

  async fn wait_for_binary(&mut self, wait: Duration) -> Vec<u8> {
    if let Some(bin) = self.queued_binary.pop_front() {
      return bin;
    }
    timeout(wait, async {
      loop {
        let msg = self
          .ws
          .next()
          .await
          .expect("WS open")
          .expect("WS frame");
        match msg {
          Message::Binary(bin) => return bin.to_vec(),
          Message::Text(text) => {
            if let Ok(val) = serde_json::from_str::<Value>(&text)
              && val.get("type").and_then(Value::as_str) == Some("event")
            {
              self.queued_events.push_back(val);
            }
          }
          _ => {}
        }
      }
    })
    .await
    .expect("timed out waiting for binary WS frame")
  }

  /// Sends a JSON request with an auto-incrementing `reqId` and waits for the
  /// matching `response` frame, buffering any interleaved `event` frames.
  async fn rpc(&mut self, mut payload: Value) -> Value {
    let req_id = self.next_req_id;
    self.next_req_id += 1;
    payload
      .as_object_mut()
      .expect("request object")
      .insert("reqId".to_string(), json!(req_id));

    self
      .ws
      .send(Message::Text(payload.to_string().into()))
      .await
      .expect("WS send");

    timeout(Duration::from_secs(10), async {
      loop {
        let msg = self
          .ws
          .next()
          .await
          .expect("WS stream open")
          .expect("WS frame");
        match msg {
          Message::Binary(bin) => {
            self.queued_binary.push_back(bin.to_vec());
            continue;
          }
          Message::Text(text) => {
            let val: Value = serde_json::from_str(&text).expect("valid JSON");
            if val.get("type").and_then(Value::as_str) == Some("response")
              && val.get("reqId").and_then(Value::as_u64) == Some(req_id)
            {
              assert_eq!(
                val.get("ok").and_then(Value::as_bool),
                Some(true),
                "RPC failed: {val}"
              );
              return val.get("result").cloned().unwrap_or(Value::Null);
            }
            if val.get("type").and_then(Value::as_str) == Some("event") {
              self.queued_events.push_back(val);
            }
          }
          _ => continue,
        }
      }
    })
    .await
    .expect("RPC response timeout")
  }

  /// Returns the next buffered or newly arriving `event` frame, or `None` if
  /// `wait` elapses with no event.
  async fn next_event(&mut self, wait: Duration) -> Option<Value> {
    if let Some(ev) = self.queued_events.pop_front() {
      return Some(ev);
    }
    timeout(wait, async {
      loop {
        let msg = self.ws.next().await?.ok()?;
        match msg {
          Message::Binary(bin) => {
            self.queued_binary.push_back(bin.to_vec());
            continue;
          }
          Message::Text(text) => {
            let val: Value = serde_json::from_str(&text).ok()?;
            if val.get("type").and_then(Value::as_str) == Some("event") {
              return Some(val);
            }
          }
          _ => continue,
        }
      }
    })
    .await
    .ok()
    .flatten()
  }

  /// Drains any queued events matching `pred` or waits until one arrives.
  async fn wait_for_event<F>(&mut self, wait: Duration, mut pred: F) -> Value
  where
    F: FnMut(&Value) -> bool,
  {
    if let Some(pos) = self.queued_events.iter().position(&mut pred) {
      return self.queued_events.remove(pos).unwrap();
    }
    let mut deferred = VecDeque::new();
    let res = timeout(wait, async {
      loop {
        let msg = self
          .ws
          .next()
          .await
          .expect("WS open")
          .expect("WS frame");
        match msg {
          Message::Binary(bin) => {
            self.queued_binary.push_back(bin.to_vec());
            continue;
          }
          Message::Text(text) => {
            let val: Value = serde_json::from_str(&text).expect("valid JSON");
            if val.get("type").and_then(Value::as_str) == Some("event") {
              if pred(&val) {
                return val;
              }
              deferred.push_back(val);
            }
          }
          _ => continue,
        }
      }
    })
    .await
    .expect("timed out waiting for expected event");

    while let Some(ev) = deferred.pop_back() {
      self.queued_events.push_front(ev);
    }
    res
  }
}

#[tokio::test]
async fn two_tabs_full_rtci_datachannel_roundtrip_and_telemetry() {
  let token = generate_token_hex().expect("token");
  let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  let mut bridge = BridgeHandle::spawn(bind, token.clone()).expect("spawn bridge");

  // 1. Unauthorized token must be rejected at HTTP upgrade.
  let bad_url = format!("{}?token=wrong-token", bridge.ws_url);
  assert!(
    connect_async(&bad_url).await.is_err(),
    "invalid token should be rejected"
  );

  // 2. Connect Tab A via query-param token, Tab B via initial auth frame.
  let url_a = format!(
    "{}?token={}&origin=https%3A%2F%2Ftab-a.example&tabId=101",
    bridge.ws_url, token
  );
  let mut tab_a = WsClient::connect(&url_a).await;

  let mut tab_b = WsClient::connect(&bridge.ws_url).await;
  tab_b.rpc(json!({ "type": "auth", "token": token })).await;
  tab_b
    .rpc(json!({
      "type": "hello",
      "origin": "https://tab-b.example",
      "tabId": 202
    }))
    .await;

  // 3. Create peers on both tabs and open a DataChannel on Tab A.
  tab_a
    .rpc(json!({
      "type": "createPeer",
      "peerId": 1,
      "config": { "iceServers": [], "bundlePolicy": "balanced" }
    }))
    .await;
  tab_b
    .rpc(json!({
      "type": "createPeer",
      "peerId": 2,
      "config": { "iceServers": [] }
    }))
    .await;

  let dc_res = tab_a
    .rpc(json!({
      "type": "createDataChannel",
      "peerId": 1,
      "label": "rtci-chat",
      "ordered": true
    }))
    .await;
  let ch_a = dc_res["channelId"].as_u64().expect("channelId") as u32;

  // 4. Offer / Answer exchange.
  let offer = tab_a
    .rpc(json!({ "type": "createOffer", "peerId": 1, "iceRestart": false }))
    .await;
  let offer_sdp = offer["sdp"].as_str().expect("offer sdp").to_string();

  tab_a
    .rpc(json!({
      "type": "setLocalDescription",
      "peerId": 1,
      "sdpType": "offer",
      "sdp": offer_sdp
    }))
    .await;

  tab_b
    .rpc(json!({
      "type": "setRemoteDescription",
      "peerId": 2,
      "sdpType": "offer",
      "sdp": offer_sdp
    }))
    .await;

  let answer = tab_b
    .rpc(json!({ "type": "createAnswer", "peerId": 2 }))
    .await;
  let answer_sdp = answer["sdp"].as_str().expect("answer sdp").to_string();

  tab_b
    .rpc(json!({
      "type": "setLocalDescription",
      "peerId": 2,
      "sdpType": "answer",
      "sdp": answer_sdp
    }))
    .await;

  tab_a
    .rpc(json!({
      "type": "setRemoteDescription",
      "peerId": 1,
      "sdpType": "answer",
      "sdp": answer_sdp
    }))
    .await;

  // 5. Trickle ICE candidates back and forth until both peers report connected
  //    and both data channel open events arrive.
  let mut a_connected = false;
  let mut b_connected = false;
  let mut a_dc_open = false;
  let mut b_dc_id: Option<u32> = None;

  let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
  while !(a_connected && b_connected && a_dc_open && b_dc_id.is_some()) {
    assert!(
      tokio::time::Instant::now() < deadline,
      "timed out waiting for ICE+DTLS+SCTP (a_conn={a_connected}, b_conn={b_connected}, a_dc={a_dc_open}, b_dc={b_dc_id:?})"
    );

    if let Some(ev) = tab_a.next_event(Duration::from_millis(25)).await {
      match ev["event"].as_str() {
        Some("icecandidate") => {
          tab_b
            .rpc(json!({
              "type": "addIceCandidate",
              "peerId": 2,
              "candidate": ev["candidate"],
              "sdpMid": ev["sdpMid"],
              "sdpMLineIndex": ev["sdpMLineIndex"],
              "usernameFragment": ev["usernameFragment"]
            }))
            .await;
        }
        Some("connectionstatechange") if ev["state"] == "connected" => {
          a_connected = true;
        }
        Some("datachannelopen") => {
          assert_eq!(ev["channelId"].as_u64(), Some(u64::from(ch_a)));
          a_dc_open = true;
        }
        _ => {}
      }
    }

    if let Some(ev) = tab_b.next_event(Duration::from_millis(25)).await {
      match ev["event"].as_str() {
        Some("icecandidate") => {
          tab_a
            .rpc(json!({
              "type": "addIceCandidate",
              "peerId": 1,
              "candidate": ev["candidate"],
              "sdpMid": ev["sdpMid"],
              "sdpMLineIndex": ev["sdpMLineIndex"],
              "usernameFragment": ev["usernameFragment"]
            }))
            .await;
        }
        Some("connectionstatechange") if ev["state"] == "connected" => {
          b_connected = true;
        }
        Some("datachannel") => {
          assert_eq!(ev["label"], "rtci-chat");
          b_dc_id = Some(ev["channelId"].as_u64().expect("channelId") as u32);
        }
        _ => {}
      }
    }
  }

  let ch_b = b_dc_id.expect("remote data channel opened");

  // 6. Round-trip UTF-8 text message (Tab A -> Tab B).
  tab_a
    .rpc(json!({
      "type": "sendDataChannel",
      "peerId": 1,
      "channelId": ch_a,
      "data": "hello from native rtci!",
      "binary": false
    }))
    .await;

  let text_ev = tab_b
    .wait_for_event(Duration::from_secs(5), |ev| {
      ev["event"] == "datachannelmessage"
    })
    .await;
  assert_eq!(text_ev["channelId"].as_u64(), Some(u64::from(ch_b)));
  assert_eq!(text_ev["binary"], false);
  assert_eq!(text_ev["data"], "hello from native rtci!");

  // 7. Round-trip zero-base64 binary DataChannel payload (Tab B -> Tab A).
  let raw_bytes: Vec<u8> = vec![0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04];
  let out_frame = encode_dc_frame(
    DataChannelFrameHeader {
      flags: DC_FLAG_BINARY,
      peer_id: 2,
      channel_id: ch_b,
    },
    &raw_bytes,
  );
  tab_b.send_binary(out_frame).await;

  let bin_frame = tab_a.wait_for_binary(Duration::from_secs(5)).await;
  let (hdr, body) = decode_dc_frame(&bin_frame).expect("valid binary DC frame");
  assert_eq!(hdr.peer_id, 1);
  assert_eq!(hdr.channel_id, ch_a);
  assert!(hdr.is_binary());
  assert_eq!(body, raw_bytes.as_slice());

  // 8. Query `getStats` on Tab A.
  let stats_res = tab_a
    .rpc(json!({ "type": "getStats", "peerId": 1 }))
    .await;
  let stats = stats_res["stats"].as_array().expect("stats array");
  assert!(!stats.is_empty(), "expected non-empty RTCStatsReport");
  assert!(
    stats.iter().any(|s| s["type"] == "data-channel"),
    "expected data-channel stat in report: {stats:?}"
  );

  // 9. Query `listPeers` across all sessions.
  let list_res = tab_a.rpc(json!({ "type": "listPeers" })).await;
  let peers = list_res["peers"].as_array().expect("peers array");
  assert_eq!(peers.len(), 2, "expected 2 active peers: {peers:?}");
  assert!(
    peers
      .iter()
      .all(|p| p["connectionState"] == "connected"),
    "all peers should be connected: {peers:?}"
  );
  assert!(
    peers
      .iter()
      .any(|p| p["origin"] == "https://tab-a.example" && p["peerId"] == 1)
  );
  assert!(
    peers
      .iter()
      .any(|p| p["origin"] == "https://tab-b.example" && p["peerId"] == 2)
  );

  // 10. Cleanly close both peers and confirm `listPeers` is empty.
  tab_a.rpc(json!({ "type": "closePeer", "peerId": 1 })).await;
  tab_b.rpc(json!({ "type": "closePeer", "peerId": 2 })).await;

  let after = tab_a.rpc(json!({ "type": "listPeers" })).await;
  assert_eq!(
    after["peers"].as_array().expect("peers").len(),
    0,
    "expected 0 peers after close"
  );

  bridge.shutdown();
}
