// Copyright 2026 Brainwires. MIT OR Apache-2.0.

//! WebSocket bridge server backed by `rtci-host`.
//!
//! Runs a single-threaded Tokio `LocalSet` hosting both the WebSocket
//! connections and all `rtci_host::Peer` instances.

pub mod protocol;
pub mod session;

use std::cell::RefCell;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::thread::JoinHandle;

use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{
  ErrorResponse, Request, Response,
};
use tokio_tungstenite::tungstenite::http::{HeaderValue, StatusCode};
use tracing::{debug, info, warn};

use crate::protocol::{
  ClientEnvelope, ClientRequest, RpcError, ServerResponse, constant_time_eq,
};
use crate::session::{BridgeState, handle_request, ws_channel};

/// Maximum number of ready outbound WebSocket messages coalesced into a single
/// `feed()` + `flush()` write batch.
const WS_WRITE_BATCH_MAX: usize = 64;

/// Handle to a running background bridge server thread.
pub struct BridgeHandle {
  pub local_addr: SocketAddr,
  pub ws_url: String,
  pub token: String,
  shutdown_tx: Option<oneshot::Sender<()>>,
  thread: Option<JoinHandle<()>>,
}

impl BridgeHandle {
  /// Spawns the bridge server on a dedicated OS thread running a current-thread
  /// Tokio runtime and `LocalSet`.
  pub fn spawn(bind_addr: SocketAddr, token: String) -> io::Result<Self> {
    // Bind synchronously first so any port conflict or bind error is returned
    // immediately and we know the exact ephemeral port before returning.
    let std_listener = std::net::TcpListener::bind(bind_addr)?;
    std_listener.set_nonblocking(true)?;
    let local_addr = std_listener.local_addr()?;
    let ws_url = format!("ws://{local_addr}/ws");

    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let thread_token = token.clone();
    let thread = std::thread::Builder::new()
      .name("rtci-chrome-bridge".to_string())
      .spawn(move || {
        let rt = match tokio::runtime::Builder::new_current_thread()
          .enable_all()
          .build()
        {
          Ok(rt) => rt,
          Err(e) => {
            warn!("failed to create Tokio runtime: {e}");
            return;
          }
        };
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async move {
          let listener = match TcpListener::from_std(std_listener) {
            Ok(l) => l,
            Err(e) => {
              warn!("failed to convert TcpListener: {e}");
              return;
            }
          };
          run_server(listener, thread_token, shutdown_rx).await;
        });
      })?;

    Ok(Self {
      local_addr,
      ws_url,
      token,
      shutdown_tx: Some(shutdown_tx),
      thread: Some(thread),
    })
  }

  /// Gracefully shuts down the bridge server and joins its thread.
  pub fn shutdown(&mut self) {
    if let Some(tx) = self.shutdown_tx.take() {
      let _ = tx.send(());
    }
    if let Some(handle) = self.thread.take() {
      let _ = handle.join();
    }
  }
}

impl Drop for BridgeHandle {
  fn drop(&mut self) {
    self.shutdown();
  }
}

/// Runs the WebSocket accept loop inside the caller's Tokio `LocalSet` until
/// `shutdown` fires.
pub async fn run_server(
  listener: TcpListener,
  token: String,
  mut shutdown: oneshot::Receiver<()>,
) {
  let state = Rc::new(RefCell::new(BridgeState::new()));
  let expected_token = Rc::new(token);

  loop {
    tokio::select! {
      _ = &mut shutdown => {
        info!("rtci-chrome-bridge shutting down");
        break;
      }
      accepted = listener.accept() => {
        match accepted {
          Ok((stream, peer_addr)) => {
            if let Err(e) = stream.set_nodelay(true) {
              debug!("failed to set TCP_NODELAY for {peer_addr}: {e}");
            }
            let state = state.clone();
            let expected_token = expected_token.clone();
            tokio::task::spawn_local(async move {
              handle_connection(stream, peer_addr, state, expected_token).await;
            });
          }
          Err(e) => {
            warn!("TCP accept error: {e}");
          }
        }
      }
    }
  }

  state.borrow_mut().close_all();
  for _ in 0..8 {
    tokio::task::yield_now().await;
  }
}

struct HandshakeInfo {
  authenticated: bool,
  origin: Option<String>,
  tab_id: Option<u32>,
}

fn parse_query_param(query: &str, key: &str) -> Option<String> {
  for pair in query.split('&') {
    if let Some((k, v)) = pair.split_once('=')
      && k == key
    {
      return Some(percent_decode(v));
    }
  }
  None
}

fn percent_decode(input: &str) -> String {
  let bytes = input.as_bytes();
  let mut out = Vec::with_capacity(bytes.len());
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i] == b'%'
      && i + 2 < bytes.len()
      && let (Some(hi), Some(lo)) =
        (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
    {
      out.push((hi << 4) | lo);
      i += 3;
      continue;
    }
    if bytes[i] == b'+' {
      out.push(b' ');
    } else {
      out.push(bytes[i]);
    }
    i += 1;
  }
  String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
  match b {
    b'0'..=b'9' => Some(b - b'0'),
    b'a'..=b'f' => Some(b - b'a' + 10),
    b'A'..=b'F' => Some(b - b'A' + 10),
    _ => None,
  }
}

async fn handle_connection(
  stream: TcpStream,
  peer_addr: SocketAddr,
  bridge: Rc<RefCell<BridgeState>>,
  expected_token: Rc<String>,
) {
  let info_slot = Rc::new(RefCell::new(HandshakeInfo {
    authenticated: false,
    origin: None,
    tab_id: None,
  }));
  let info_cb = info_slot.clone();
  let token_cb = expected_token.clone();

  let ws_stream = match accept_hdr_async(
    stream,
    move |req: &Request, mut resp: Response| -> Result<Response, ErrorResponse> {
      let query = req.uri().query().unwrap_or("");
      let query_token = parse_query_param(query, "token");
      let origin = parse_query_param(query, "origin").or_else(|| {
        req
          .headers()
          .get("origin")
          .and_then(|v| v.to_str().ok())
          .map(str::to_string)
      });
      let tab_id = parse_query_param(query, "tabId")
        .and_then(|v| v.parse::<u32>().ok());

      // Check `Sec-WebSocket-Protocol: rtci-auth.<token>` as an alternative
      // header-based bearer mechanism.
      let mut proto_token: Option<(String, String)> = None;
      if let Some(proto_hdr) = req
        .headers()
        .get("sec-websocket-protocol")
        .and_then(|v| v.to_str().ok())
      {
        for proto in proto_hdr.split(',').map(str::trim) {
          if let Some(tok) = proto.strip_prefix("rtci-auth.") {
            proto_token = Some((proto.to_string(), tok.to_string()));
            break;
          }
        }
      }

      let authenticated = if let Some(tok) = query_token {
        if !constant_time_eq(&tok, &token_cb) {
          return Err(unauthorized_response());
        }
        true
      } else if let Some((proto_name, tok)) = proto_token {
        if !constant_time_eq(&tok, &token_cb) {
          return Err(unauthorized_response());
        }
        if let Ok(hv) = HeaderValue::from_str(&proto_name) {
          resp.headers_mut().insert("sec-websocket-protocol", hv);
        }
        true
      } else {
        // Defer authentication to the first JSON `{"type":"auth","token":...}`
        // frame.
        false
      };

      let mut info = info_cb.borrow_mut();
      info.authenticated = authenticated;
      info.origin = origin;
      info.tab_id = tab_id;
      Ok(resp)
    },
  )
  .await
  {
    Ok(ws) => ws,
    Err(e) => {
      debug!("WS handshake rejected for {peer_addr}: {e}");
      return;
    }
  };

  let (mut authenticated, origin, tab_id) = {
    let info = info_slot.borrow();
    (info.authenticated, info.origin.clone(), info.tab_id)
  };

  let (mut ws_sink, mut ws_source) = ws_stream.split();
  let (out_tx, mut out_rx) = ws_channel();

  // Writer task pumps outgoing JSON responses/events (high priority) and
  // binary media frames, coalescing immediately ready frames with `feed()` +
  // a single `flush()` to avoid per-frame TCP flush overhead.
  let writer_task = tokio::task::spawn_local(async move {
    'writer: loop {
      let first = tokio::select! {
        biased;
        msg = out_rx.control_rx.recv() => match msg {
          Some(m) => m,
          None => break 'writer,
        },
        msg = out_rx.media_rx.recv() => match msg {
          Some(m) => m,
          None => {
            while let Ok(m) = out_rx.control_rx.try_recv() {
              if ws_sink.feed(m).await.is_err() {
                break 'writer;
              }
            }
            let _ = ws_sink.flush().await;
            break 'writer;
          }
        }
      };

      if ws_sink.feed(first).await.is_err() {
        break 'writer;
      }

      let mut batched = 1usize;
      while batched < WS_WRITE_BATCH_MAX {
        let next = out_rx
          .control_rx
          .try_recv()
          .or_else(|_| out_rx.media_rx.try_recv());
        match next {
          Ok(m) => {
            if ws_sink.feed(m).await.is_err() {
              break 'writer;
            }
            batched += 1;
          }
          Err(_) => break,
        }
      }

      if ws_sink.flush().await.is_err() {
        break 'writer;
      }
    }
    let _ = ws_sink.close().await;
  });

  let (session_id, session) =
    bridge.borrow_mut().add_session(origin, tab_id, out_tx.clone());
  debug!(session_id, %peer_addr, authenticated, "WS session connected");

  while let Some(incoming) = ws_source.next().await {
    let msg = match incoming {
      Ok(m) => m,
      Err(e) => {
        debug!(session_id, "WS read error: {e}");
        break;
      }
    };

    match msg {
      Message::Text(text) => {
        let envelope: ClientEnvelope = match serde_json::from_str(&text) {
          Ok(env) => env,
          Err(e) => {
            let err_resp = ServerResponse::err(
              None,
              RpcError::new("SyntaxError", format!("invalid JSON request: {e}")),
            );
            out_tx.try_send_json_control(&err_resp);
            continue;
          }
        };

        if !authenticated {
          match &envelope.request {
            ClientRequest::Auth { token }
              if constant_time_eq(token, &expected_token) =>
            {
              authenticated = true;
              let resp = ServerResponse::ok(
                envelope.req_id,
                serde_json::json!({ "authenticated": true }),
              );
              out_tx.try_send_json_control(&resp);
            }
            _ => {
              let resp = ServerResponse::err(
                envelope.req_id,
                RpcError::new("NotAllowedError", "authentication required"),
              );
              out_tx.try_send_json_control(&resp);
              break;
            }
          }
          continue;
        }

        handle_request(&bridge, &session, envelope);
      }
      Message::Binary(bin) => {
        if !authenticated {
          break;
        }
        session.borrow().handle_binary(&bin);
      }
      Message::Ping(payload) => {
        out_tx.try_send_control(Message::Pong(payload));
      }
      Message::Pong(_) => {}
      Message::Close(_) => break,
      Message::Frame(_) => {}
    }
  }

  debug!(session_id, "WS session disconnected");
  bridge.borrow_mut().remove_session(session_id);
  drop(out_tx);
  let _ = writer_task.await;
}

fn unauthorized_response() -> ErrorResponse {
  let mut resp = ErrorResponse::new(Some("Unauthorized".to_string()));
  *resp.status_mut() = StatusCode::UNAUTHORIZED;
  resp
}
