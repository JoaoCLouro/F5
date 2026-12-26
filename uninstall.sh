#!/usr/bin/env bash
# Cleanly stops and removes the `f5` binary and systemd user service.
# Keeps ~/.config/f5 (your Ed25519 key, certs, and config) unless --purge is passed.

set -euo pipefail

PURGE=false
INSTALL_DIR="${F5_INSTALL_DIR:-$HOME/.local/bin}"
CONFIG_DIR="${F5_CONFIG_DIR:-$HOME/.config/f5}"
SERVICE_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
SERVICE_FILE="$SERVICE_DIR/f5.service"

usage() {
    cat <<EOF
Usage: ./uninstall.sh [options]

Options:
  --purge     Also remove $CONFIG_DIR (keys, certificates, configs, and local state)
  -h, --help  Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --purge)
            PURGE=true
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage >&2
            exit 1
            ;;
    esac
done

# 1. Stop systemd service if present
if [[ -f "$SERVICE_FILE" ]]; then
    if command -v systemctl >/dev/null 2>&1; then
        systemctl --user disable --now f5.service >/dev/null 2>&1 || true
    fi
    rm -f "$SERVICE_FILE"
    if command -v systemctl >/dev/null 2>&1; then
        systemctl --user daemon-reload >/dev/null 2>&1 || true
    fi
    echo "Removed systemd service $SERVICE_FILE"
fi

# 2. Stop running daemon cleanly if binary is installed
if [[ -x "$INSTALL_DIR/f5" ]]; then
    "$INSTALL_DIR/f5" stop >/dev/null 2>&1 || true
    rm -f "$INSTALL_DIR/f5"
    echo "Removed binary $INSTALL_DIR/f5"
else
    echo "Binary $INSTALL_DIR/f5 not found (skipping)"
fi

# 3. Clean up runtime socket/lock if left behind
RUNTIME_DIR="${XDG_RUNTIME_DIR:-/tmp/f5-$(id -u)}"
rm -f "$RUNTIME_DIR/f5.sock" "$RUNTIME_DIR/f5.lock"

# 4. Optionally purge config, keys, certs, and local folder mappings
if [[ "$PURGE" == true ]]; then
    if [[ -d "$CONFIG_DIR" ]]; then
        rm -rf "$CONFIG_DIR"
        echo "Removed config directory $CONFIG_DIR"
    fi
else
    echo "Kept config directory $CONFIG_DIR (pass --purge to remove keys and configs)."
fi

echo "Uninstall complete."
