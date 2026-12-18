#!/usr/bin/env bash
set -euo pipefail

HOST_NAME="dev.rtci.bridge"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
EXTENSION_ID=""
BINARY_PATH=""

usage() {
  cat <<EOF
Install the Chrome Native Messaging host manifest ($HOST_NAME).

Usage:
  $(basename "$0") --extension-id <chrome-extension-id> [--binary /path/to/rtci-chrome-bridge]

Options:
  --extension-id <id>   Required. The 32-char Chrome extension ID from chrome://extensions.
  --binary <path>       Optional. Path to rtci-chrome-bridge binary (defaults to release or debug build in target/).
  -h, --help            Show this help message.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --extension-id)
      EXTENSION_ID="${2:-}"
      shift 2
      ;;
    --binary)
      BINARY_PATH="${2:-}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown argument: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [[ -z "$EXTENSION_ID" ]]; then
  echo "error: --extension-id is required" >&2
  usage >&2
  exit 1
fi

if [[ -z "$BINARY_PATH" ]]; then
  if [[ -x "$SCRIPT_DIR/target/release/rtci-chrome-bridge" ]]; then
    BINARY_PATH="$SCRIPT_DIR/target/release/rtci-chrome-bridge"
  elif [[ -x "$SCRIPT_DIR/target/debug/rtci-chrome-bridge" ]]; then
    BINARY_PATH="$SCRIPT_DIR/target/debug/rtci-chrome-bridge"
  else
    echo "Building rtci-chrome-bridge (release)..."
    (cd "$SCRIPT_DIR" && CARGO_BUILD_JOBS=2 cargo build --release)
    BINARY_PATH="$SCRIPT_DIR/target/release/rtci-chrome-bridge"
  fi
fi

if [[ ! -x "$BINARY_PATH" ]]; then
  echo "error: binary not found or not executable: $BINARY_PATH" >&2
  exit 1
fi

BINARY_PATH="$(cd "$(dirname "$BINARY_PATH")" && pwd)/$(basename "$BINARY_PATH")"

MANIFEST_JSON=$(cat <<EOF
{
  "name": "$HOST_NAME",
  "description": "rtci native WebRTC bridge for Chrome",
  "path": "$BINARY_PATH",
  "type": "stdio",
  "allowed_origins": [
    "chrome-extension://$EXTENSION_ID/"
  ]
}
EOF
)

OS="$(uname -s)"
TARGET_DIRS=()

case "$OS" in
  Darwin)
    TARGET_DIRS=(
      "$HOME/Library/Application Support/Google/Chrome/NativeMessagingHosts"
      "$HOME/Library/Application Support/Chromium/NativeMessagingHosts"
      "$HOME/Library/Application Support/BraveSoftware/Brave-Browser/NativeMessagingHosts"
      "$HOME/Library/Application Support/Microsoft Edge/NativeMessagingHosts"
    )
    ;;
  Linux)
    TARGET_DIRS=(
      "$HOME/.config/google-chrome/NativeMessagingHosts"
      "$HOME/.config/chromium/NativeMessagingHosts"
      "$HOME/.config/BraveSoftware/Brave-Browser/NativeMessagingHosts"
      "$HOME/.config/microsoft-edge/NativeMessagingHosts"
    )
    ;;
  *)
    echo "error: unsupported OS: $OS (only macOS and Linux are supported by this script)" >&2
    exit 1
    ;;
esac

INSTALLED=0
for dir in "${TARGET_DIRS[@]}"; do
  parent="$(dirname "$dir")"
  if [[ -d "$parent" ]]; then
    mkdir -p "$dir"
    printf '%s\n' "$MANIFEST_JSON" > "$dir/$HOST_NAME.json"
    echo "Installed: $dir/$HOST_NAME.json"
    INSTALLED=$((INSTALLED + 1))
  fi
done

if [[ "$INSTALLED" -eq 0 ]]; then
  # Always install at least to the primary Chrome path even if Chrome hasn't created its profile dir yet.
  mkdir -p "${TARGET_DIRS[0]}"
  printf '%s\n' "$MANIFEST_JSON" > "${TARGET_DIRS[0]}/$HOST_NAME.json"
  echo "Installed: ${TARGET_DIRS[0]}/$HOST_NAME.json"
fi

echo "Done! Binary: $BINARY_PATH"
echo "Allowed origin: chrome-extension://$EXTENSION_ID/"
