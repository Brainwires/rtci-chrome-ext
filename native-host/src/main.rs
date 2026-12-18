// Copyright 2026 Brainwires. MIT OR Apache-2.0.

//! `rtci-chrome-bridge` binary entry point.
//!
//! Modes:
//! 1. **Chrome Native Messaging** (default, or `--native-messaging`, or when
//!    invoked by Chrome with a `chrome-extension://...` argument): binds
//!    `127.0.0.1:0`, emits a 4-byte LE length-prefixed `ready` JSON frame on
//!    stdout, and stays alive while stdin remains open.
//! 2. **Standalone dev/test mode** (`--listen 127.0.0.1:9477 [--token <tok>]`):
//!    binds the specified address, prints a newline-delimited `ready` JSON line
//!    to stdout, and runs until Ctrl+C.

use std::io::{self, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::ExitCode;

use rtci_chrome_bridge::BridgeHandle;
use rtci_chrome_bridge::protocol::{
  ReadyMessage, generate_token_hex, read_native_message, write_native_message,
};
use serde_json::json;
use tracing::{error, info};

enum Mode {
  NativeMessaging,
  Standalone { listen: SocketAddr },
}

struct Cli {
  mode: Mode,
  token: Option<String>,
}

fn parse_args() -> Result<Cli, String> {
  let mut args = std::env::args().skip(1).peekable();
  let mut listen: Option<SocketAddr> = None;
  let mut token: Option<String> = None;
  let mut force_native = false;

  while let Some(arg) = args.next() {
    match arg.as_str() {
      "--native-messaging" => {
        force_native = true;
      }
      "--listen" => {
        let val = args
          .next()
          .ok_or_else(|| "--listen requires an address (e.g. 127.0.0.1:9477)".to_string())?;
        listen = Some(
          val
            .parse::<SocketAddr>()
            .map_err(|e| format!("invalid --listen address '{val}': {e}"))?,
        );
      }
      "--token" => {
        let val = args
          .next()
          .ok_or_else(|| "--token requires a value".to_string())?;
        token = Some(val);
      }
      "-h" | "--help" => {
        eprintln!(
          "rtci-chrome-bridge v{}\n\
           Usage:\n\
           \x20 rtci-chrome-bridge [--native-messaging]\n\
           \x20 rtci-chrome-bridge --listen 127.0.0.1:9477 [--token <token>]",
          env!("CARGO_PKG_VERSION")
        );
        std::process::exit(0);
      }
      other if other.starts_with("chrome-extension://") => {
        // Chrome passes the calling extension's origin as argv[1] on macOS/Linux.
        force_native = true;
      }
      other if other.starts_with("--parent-window=") => {
        // Windows Chrome passes --parent-window=<hwnd> to native messaging hosts.
        force_native = true;
      }
      other => {
        return Err(format!("unknown argument: {other}"));
      }
    }
  }

  let mode = if let Some(addr) = listen
    && !force_native
  {
    Mode::Standalone { listen: addr }
  } else {
    Mode::NativeMessaging
  };

  Ok(Cli { mode, token })
}

fn init_tracing() {
  let filter = tracing_subscriber::EnvFilter::try_from_default_env()
    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
  tracing_subscriber::fmt()
    .with_env_filter(filter)
    // Always write logs to stderr so stdout stays strictly protocol-clean.
    .with_writer(io::stderr)
    .with_target(false)
    .init();
}

fn main() -> ExitCode {
  init_tracing();

  let cli = match parse_args() {
    Ok(c) => c,
    Err(e) => {
      eprintln!("error: {e}");
      return ExitCode::FAILURE;
    }
  };

  let token = match cli.token {
    Some(t) if !t.is_empty() => t,
    _ => match generate_token_hex() {
      Ok(t) => t,
      Err(e) => {
        error!("failed to generate auth token: {e}");
        return ExitCode::FAILURE;
      }
    },
  };

  match cli.mode {
    Mode::NativeMessaging => run_native_messaging(token),
    Mode::Standalone { listen } => run_standalone(listen, token),
  }
}

fn run_native_messaging(token: String) -> ExitCode {
  let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  let mut bridge = match BridgeHandle::spawn(bind_addr, token) {
    Ok(b) => b,
    Err(e) => {
      error!("failed to start bridge: {e}");
      return ExitCode::FAILURE;
    }
  };

  info!(ws_url = %bridge.ws_url, "native messaging bridge ready");

  let ready = ReadyMessage::new(bridge.ws_url.clone(), bridge.token.clone());
  {
    let stdout = io::stdout();
    let mut out = stdout.lock();
    if let Err(e) = write_native_message(&mut out, &ready) {
      error!("failed to write native ready handshake: {e}");
      bridge.shutdown();
      return ExitCode::FAILURE;
    }
  }

  // Block reading Chrome's Native Messaging stdin until EOF or shutdown.
  let stdin = io::stdin();
  let mut inp = stdin.lock();
  loop {
    match read_native_message(&mut inp) {
      Ok(Some(msg)) => {
        let msg_type = msg.get("type").and_then(|v| v.as_str()).unwrap_or("");
        match msg_type {
          "ping" => {
            let pong = json!({
              "type": "pong",
              "wsUrl": bridge.ws_url,
              "token": bridge.token,
              "version": env!("CARGO_PKG_VERSION"),
              "engine": "rtci",
            });
            let stdout = io::stdout();
            let mut out = stdout.lock();
            if write_native_message(&mut out, &pong).is_err() {
              break;
            }
          }
          "shutdown" => {
            info!("received shutdown over native messaging");
            break;
          }
          _ => {}
        }
      }
      Ok(None) => {
        info!("native messaging stdin closed; shutting down");
        break;
      }
      Err(e) => {
        info!("native messaging stdin ended ({e}); shutting down");
        break;
      }
    }
  }

  bridge.shutdown();
  ExitCode::SUCCESS
}

fn run_standalone(listen: SocketAddr, token: String) -> ExitCode {
  let mut bridge = match BridgeHandle::spawn(listen, token) {
    Ok(b) => b,
    Err(e) => {
      error!("failed to bind {listen}: {e}");
      return ExitCode::FAILURE;
    }
  };

  let ready = ReadyMessage::new(bridge.ws_url.clone(), bridge.token.clone());
  if let Ok(line) = serde_json::to_string(&ready) {
    let mut stdout = io::stdout().lock();
    let _ = writeln!(stdout, "{line}");
    let _ = stdout.flush();
  }
  info!(
    ws_url = %bridge.ws_url,
    "standalone bridge listening (press Ctrl+C to stop)"
  );

  let rt = match tokio::runtime::Builder::new_current_thread()
    .enable_all()
    .build()
  {
    Ok(rt) => rt,
    Err(e) => {
      error!("failed to build signal runtime: {e}");
      bridge.shutdown();
      return ExitCode::FAILURE;
    }
  };

  rt.block_on(async {
    let _ = tokio::signal::ctrl_c().await;
  });

  info!("Ctrl+C received; shutting down");
  bridge.shutdown();
  ExitCode::SUCCESS
}
