#!/usr/bin/env bash
# Convenience launcher for running `f5` in server mode with TLS 1.3 enabled by default.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LUKS_SCRIPT="${SCRIPT_DIR}/f5-luks.sh"
LUKS_DEV="${F5_LUKS_DEV:-}"
MOUNT="${F5_MOUNT:-/mnt/syncer-storage}"

# Optional: run-server.sh --luks /dev/sda1 [config_path]
if [[ "${1:-}" == "--luks" ]]; then
    LUKS_DEV="${2:?Usage: $0 --luks <device> [config_path]}"
    shift 2
fi

if [[ -n "$LUKS_DEV" ]]; then
    if [[ ! -x "$LUKS_SCRIPT" ]]; then
        echo "Error: $LUKS_SCRIPT not found or not executable." >&2
        exit 1
    fi

    # First-time setup if the partition is not formatted as LUKS yet
    if ! sudo cryptsetup isLuks "$LUKS_DEV" 2>/dev/null; then
        echo "Device $LUKS_DEV is not a LUKS volume. Running initial setup..."
        sudo F5_MOUNT="$MOUNT" "$LUKS_SCRIPT" setup "$LUKS_DEV"
    fi

    # Unlock and mount if not already mounted
    if ! mountpoint -q "$MOUNT"; then
        sudo F5_MOUNT="$MOUNT" "$LUKS_SCRIPT" unlock "$LUKS_DEV"
    fi

    CONFIG_DIR="$MOUNT"
else
    CONFIG_DIR="${F5_CONFIG_DIR:-$HOME/.config/f5}"
fi

CONFIG_PATH="${1:-$CONFIG_DIR/server.toml}"
BIN="${F5_BIN:-$(command -v f5 || echo target/release/f5)}"

if [[ ! -x "$BIN" ]]; then
    echo "Could not find executable '$BIN'. Run ./install.sh or cargo build --release first." >&2
    exit 1
fi

if [[ ! -f "$CONFIG_PATH" ]]; then
    mkdir -p "$(dirname "$CONFIG_PATH")"
    cat > "$CONFIG_PATH" <<EOF
role = "server"

[server]
port = ${SERVER_PORT:-8080}
tls_cert_path = "$(dirname "$CONFIG_PATH")/server.crt"
tls_key_path = "$(dirname "$CONFIG_PATH")/server.key"

[network]
max_upload_kbps = 0
max_download_kbps = 0

throttle_lan = false
EOF
    echo "Created starter server config at $CONFIG_PATH"
fi

echo "Starting f5 server with $CONFIG_PATH..."
if [[ -n "$LUKS_DEV" ]]; then
    (cd "$MOUNT" && "$BIN" init --type server --config-path "$CONFIG_PATH")
else
    "$BIN" init --type server --config-path "$CONFIG_PATH"
fi

echo "Server is running. Copy $(dirname "$CONFIG_PATH")/server.crt to your clients."
echo "Use '$BIN stop' to shut it down."
[[ -n "$LUKS_DEV" ]] && echo "Use 'sudo $LUKS_SCRIPT lock' to stop and re-lock storage."
