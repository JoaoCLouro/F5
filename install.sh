#!/bin/bash

# Exit on any error
set -e

echo "Building release binary..."
cargo build --release

# =============
# Installation
# =============

INSTALL_DIR="$HOME/.local/bin"
mkdir -p "$INSTALL_DIR"
cp target/release/f5 "$INSTALL_DIR/"
echo "Binary installed to $INSTALL_DIR/f5"

CONFIG_PATH="$HOME/.config/f5/config.toml"
mkdir -p "$(dirname "$CONFIG_PATH")"

# =============================
# Daemon Service Creation Init
# =============================

SERVICE_DIR="$HOME/.config/systemd/user"
SERVICE_FILE="$SERVICE_DIR/f5.service"
# exports the service files path as a env variable to be accessable in the program
export SERVICE_FILE

mkdir -p "$SERVICE_DIR"

# Only creates the service file if not existant
if [[!(-a "$SERVICE_FILE")]] then
cat > "$SERVICE_FILE" << EOF
[Unit]
Description=File Synchronizer Daemon
After=network.target

[Service]
Type=simple
# Initialize a client from the binary from your local bin
ExecStart=$INSTALL_DIR/f5 init
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
EOF

echo "Systemd service created at $SERVICE_FILE"
fi

# Reload systemd and enable the service
systemctl --user daemon-reload
systemctl --user enable --now f5.service

echo "Installation complete! The daemon is now running in the background."
