#!/usr/bin/env bash
# Installs the `f5` binary, creates a starter config (if missing), and optionally
# sets up a systemd user service (`f5.service`) or LUKS-backed server storage.

set -euo pipefail

ROLE="client"
USE_SYSTEMD=true
SKIP_BUILD=false
LUKS_DEV=""
INSTALL_DIR="${F5_INSTALL_DIR:-$HOME/.local/bin}"
CONFIG_DIR="${F5_CONFIG_DIR:-$HOME/.config/f5}"
SERVICE_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
SERVICE_FILE="$SERVICE_DIR/f5.service"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

usage() {
    cat <<EOF
Usage: ./install.sh [options]

Options:
  --role <client|server>  Default role written to starter config (default: client)
  --luks <device>         Format/unlock LUKS storage and start server via run-server.sh (implies --role server --no-systemd)
  --no-systemd            Only install the binary and starter config
  --skip-build            Use existing target/release/f5 instead of running cargo build
  -h, --help              Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --role)
            ROLE="${2:-}"
            shift 2
            ;;
        --luks)
            LUKS_DEV="${2:-}"
            if [[ -z "$LUKS_DEV" ]]; then
                echo "Error: --luks requires a device path (e.g. /dev/sda1)" >&2
                exit 1
            fi
            ROLE="server"
            USE_SYSTEMD=false
            shift 2
            ;;
        --no-systemd)
            USE_SYSTEMD=false
            shift
            ;;
        --skip-build)
            SKIP_BUILD=true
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

if [[ "$ROLE" != "client" && "$ROLE" != "server" ]]; then
    echo "Invalid --role '$ROLE': expected 'client' or 'server'" >&2
    exit 1
fi

# 1. Build (unless skipped)
if [[ "$SKIP_BUILD" == false ]]; then
    echo "Building release binary..."
    cargo build --release
fi

BIN_SRC="target/release/f5"
if [[ ! -f "$BIN_SRC" ]]; then
    echo "Expected binary at '$BIN_SRC'. Run without --skip-build first." >&2
    exit 1
fi

# 2. Install binary
mkdir -p "$INSTALL_DIR"
install -m 0755 "$BIN_SRC" "$INSTALL_DIR/f5"
echo "Installed binary to $INSTALL_DIR/f5"

# 3. Create starter config only for non-LUKS installs so keys/settings are preserved
#    (LUKS installs delegate config creation to run-server.sh inside the mounted volume)
CONFIG_PATH="$CONFIG_DIR/config.toml"
if [[ -z "$LUKS_DEV" ]]; then
    mkdir -p "$CONFIG_DIR"

    if [[ ! -f "$CONFIG_PATH" ]]; then
        if [[ "$ROLE" == "server" ]]; then
            cat > "$CONFIG_PATH" <<EOF
role = "server"

[server]
port = 8080
tls_cert_path = "$CONFIG_DIR/server.crt"
tls_key_path = "$CONFIG_DIR/server.key"

[network]
max_upload_kbps = 0
max_download_kbps = 0

throttle_lan = false
EOF
        else
            cat > "$CONFIG_PATH" <<EOF
role = "client"
conflict_strategy = "newer"
ignore_patterns = [".git", ".tmp", "target/"]

[client]
port = 3000
# tls_ca_path = "$CONFIG_DIR/server.crt"

# [server]
# ip = "192.168.1.10"
# port = 8080
EOF
        fi
        echo "Created starter $ROLE config at $CONFIG_PATH"
    else
        echo "Keeping existing config at $CONFIG_PATH"
    fi
fi

# 4. Optional systemd user service (skipped automatically when --luks is used)
if [[ "$USE_SYSTEMD" == true ]]; then
    if command -v systemctl >/dev/null 2>&1; then
        mkdir -p "$SERVICE_DIR"
        if [[ ! -f "$SERVICE_FILE" ]]; then
            cat > "$SERVICE_FILE" <<EOF
[Unit]
Description=f5 File Synchronizer Daemon
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
Environment=F5_DAEMON=1
ExecStart=$INSTALL_DIR/f5
ExecStartPost=/bin/sh -c 'for i in 1 2 3 4 5 6 7 8 9 10; do "$INSTALL_DIR/f5" init --config-path "$CONFIG_PATH" && exit 0; sleep 0.2; done; exit 1'
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
EOF
            echo "Created systemd user service at $SERVICE_FILE"
        else
            echo "Keeping existing systemd service at $SERVICE_FILE"
        fi

        systemctl --user daemon-reload
        systemctl --user enable --now f5.service
        echo "Enabled and started f5.service"
    else
        echo "systemctl not found; skipping systemd setup."
    fi
fi

# 4b. If using LUKS storage, delegate setup/unlock/init to run-server.sh
if [[ -n "$LUKS_DEV" ]]; then
    if [[ ! -x "$SCRIPT_DIR/run-server.sh" ]]; then
        echo "Error: $SCRIPT_DIR/run-server.sh not found or not executable." >&2
        exit 1
    fi
    F5_BIN="$INSTALL_DIR/f5" "$SCRIPT_DIR/run-server.sh" --luks "$LUKS_DEV"
fi

# 5. Friendly PATH hint
case ":$PATH:" in
    *":$INSTALL_DIR:"*) ;;
    *)
        echo ""
        echo "Note: $INSTALL_DIR is not in your PATH. Add this to your shell profile:"
        echo "  export PATH=\"$INSTALL_DIR:\$PATH\""
        ;;
esac

echo ""
echo "Installation complete!"
echo "  Check status: f5 status"
echo "  Stop daemon:  f5 stop"
[[ -n "$LUKS_DEV" ]] && echo "  Lock storage: sudo $SCRIPT_DIR/f5-luks.sh lock"
