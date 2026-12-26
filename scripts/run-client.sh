#!/usr/bin/env bash
# Convenience launcher for running `f5` in client mode and checking broker status.

set -euo pipefail

CONFIG_DIR="${F5_CONFIG_DIR:-$HOME/.config/f5}"
CONFIG_PATH="${1:-$CONFIG_DIR/client.toml}"
BIN="${F5_BIN:-$(command -v f5 || echo target/release/f5)}"

if [[ ! -x "$BIN" ]]; then
    echo "Could not find executable '$BIN'. Run ./install.sh or cargo build --release first." >&2
    exit 1
fi

if [[ ! -f "$CONFIG_PATH" ]]; then
    mkdir -p "$(dirname "$CONFIG_PATH")"
    cat > "$CONFIG_PATH" <<EOF
role = "client"
conflict_strategy = "newer"
ignore_patterns = [".git", ".tmp", "target/"]

[client]
port = ${CLIENT_PORT:-3000}
# tls_ca_path = "$(dirname "$CONFIG_PATH")/server.crt"

# [server]
# ip = "192.168.1.10"
# port = 8080
EOF
    echo "Created starter client config at $CONFIG_PATH"
    echo "Edit [server] (and tls_ca_path) in $CONFIG_PATH to connect to a remote server."
fi

echo "Starting f5 client with $CONFIG_PATH..."
"$BIN" init --type client --config-path "$CONFIG_PATH"
"$BIN" status
