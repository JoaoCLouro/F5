#!/usr/bin/env bash
# Convenience launcher for running `f5` in server mode with TLS 1.3 enabled by default.

set -euo pipefail

CONFIG_DIR="${F5_CONFIG_DIR:-$HOME/.config/f5}"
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
EOF
    echo "Created starter server config at $CONFIG_PATH"
fi

echo "Starting f5 server with $CONFIG_PATH..."
"$BIN" init --type server --config-path "$CONFIG_PATH"
echo "Server is running. Copy $(dirname "$CONFIG_PATH")/server.crt to your clients."
echo "Use '$BIN stop' to shut it down."
