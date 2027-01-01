#!/usr/bin/env bash
# Encrypted storage for an f5 server.
#   sudo ./f5-luks.sh setup  /dev/sdXN   # once, ERASES the partition
#   sudo ./f5-luks.sh unlock /dev/sdXN   # after each reboot
#   sudo ./f5-luks.sh lock
set -euo pipefail

NAME="f5crypt"
MAPPER="/dev/mapper/$NAME"
MOUNT="${F5_MOUNT:-/mnt/syncer-storage}"

die() { echo "Error: $*" >&2; exit 1; }

[[ $EUID -eq 0 ]] || die "run with sudo"
[[ -n "${SUDO_USER:-}" && "$SUDO_USER" != root ]] || die "run via sudo from your normal user"
command -v cryptsetup >/dev/null || die "cryptsetup is not installed"

USER_HOME="$(getent passwd "$SUDO_USER" | cut -d: -f6)"
USER_UID="$(id -u "$SUDO_USER")"
USER_GROUP="$(id -gn "$SUDO_USER")"
F5_BIN="${F5_BIN:-$USER_HOME/.local/bin/f5}"

as_user() {
    local env_args=("HOME=$USER_HOME")
    [[ -d /run/user/$USER_UID ]] && env_args+=("XDG_RUNTIME_DIR=/run/user/$USER_UID")
    sudo -u "$SUDO_USER" env "${env_args[@]}" "$@"
}

check_device() {
    [[ -b "${1:-}" ]] || die "give a block device, e.g. /dev/sda1"
}

mount_storage() {
    mkdir -p "$MOUNT"
    mountpoint -q "$MOUNT" && die "$MOUNT is already mounted"
    [[ -z "$(ls -A "$MOUNT")" ]] || die "$MOUNT is not empty; move its files first"
    mount "$MAPPER" "$MOUNT"
}

setup() {
    local dev="$1" answer
    check_device "$dev"
    [[ -z "$(lsblk -nro MOUNTPOINT "$dev" | tr -d '[:space:]')" ]] || die "$dev is in use (mounted or swap)"
    [[ ! -e $MAPPER ]] || die "$NAME is already open"

    lsblk -o NAME,SIZE,FSTYPE,LABEL,MODEL "$dev"
    echo "Everything on $dev will be PERMANENTLY ERASED."
    read -rp "Type the device path again to continue: " answer
    [[ "$answer" == "$dev" ]] || die "aborted"

    # CPUs without AES instructions (e.g. Pi 4) are much faster with Adiantum
    local opts=(--type luks2)
    if ! grep -qw aes /proc/cpuinfo; then
        opts+=(--cipher xchacha12,aes-adiantum-plain64 --key-size 256 --sector-size 4096)
    fi

    cryptsetup luksFormat "${opts[@]}" "$dev"
    cryptsetup open "$dev" "$NAME"
    mkfs.ext4 -q -L f5data "$MAPPER"
    mount_storage
    chown "$SUDO_USER:$USER_GROUP" "$MOUNT"
    chmod 700 "$MOUNT"

    echo "Done. Put server.toml (and your TLS cert and key) in $MOUNT, then run:"
    echo "  sudo $0 lock && sudo $0 unlock $dev"
}


unlock() {
    local dev="$1"
    check_device "$dev"
    cryptsetup isLuks "$dev" || die "$dev is not a LUKS partition"
    [[ -e $MAPPER ]] || cryptsetup open "$dev" "$NAME"
    mountpoint -q "$MOUNT" || mount_storage
    echo "Unlocked at $MOUNT."
}


lock() {
    cd /
    if [[ -x "$F5_BIN" ]]; then
        as_user "$F5_BIN" stop || echo "Warning: could not stop f5" >&2
    fi
    if mountpoint -q "$MOUNT"; then
        # give the daemon a moment to release its files
        for _ in 1 2 3 4 5; do
            umount "$MOUNT" 2>/dev/null && break
            sleep 1
        done
        mountpoint -q "$MOUNT" && die "$MOUNT is busy; check: sudo lsof +f -- $MOUNT"
    fi
    [[ ! -e $MAPPER ]] || cryptsetup close "$NAME"
    echo "Locked."
}

case "${1:-}" in
    setup)  setup "${2:-}" ;;
    unlock) unlock "${2:-}" ;;
    lock)   lock ;;
    *)      die "usage: sudo $0 {setup <device>|unlock <device>|lock}" ;;
esac
