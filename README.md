# `f5` (File Syncer)

A fast, lightweight, event-driven file synchronizer built in Rust.

`f5` ships as a **single binary** that doubles as both the CLI tool and the background daemon. You can use it to mirror two local folders on the same machine, or connect multiple devices through a central server over **TLS 1.3 (`wss://` + `https://`)** with Ed25519 cryptographic identities.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE.txt)

---

## What It Does

* **Real-time multi-device sync:** Devices connect outbound to a central `f5` server over TLS 1.3 WebSockets (`wss://<server>/ws`), so they work smoothly behind NAT and firewalls without opening inbound client ports.
* **Cryptographic identity & pinning:** Each client generates its own Ed25519 keypair (`client.key`) and authenticates with a challenge-response handshake. The server pins each node's public key on first connection (TOFU).
* **Easy, headless-safe pairing:** Link folders using a short-lived invite code (`F5-XXXX-XXXX`) or a scoped pending approval queue—no interactive daemon prompts required.
* **Per-folder ACLs & privacy:** Give peers `read-write`, `read-only`, or `write-only` access per folder. Local directory paths never leave your machine; only `(FolderID, relative_path)` travels on the wire.
* **Binary-safe & crash-safe updates:** File contents move as SHA-256-verified blobs, apply atomically via temp file + rename, and only update local state after the server acknowledges receipt.
* **Offline catch-up:** When a device reconnects, it automatically replays missed operations from the server's op-log—or reconciles its full manifest if it was offline longer than the log window.
* **Echo & conflict safety:** Applied remote edits are suppressed from bouncing back through the OS watcher. Conflicts follow your configured strategy (`newer`, `source`, `dest`, or `manual`, which saves the remote copy next to yours as a `.conflict-*` file).
* **Local folder mirroring:** Still works locally on a single machine when you pass two filesystem paths to `f5 watch`.

---

## Building & Installing

### Build from source

```bash
git clone https://github.com/JoaoCLouro/file-syncer.git
cd file-syncer
cargo build --release
```

The compiled binary will be at `target/release/f5`.

### Installing with `install.sh` (Linux)

If you want `f5` installed into `~/.local/bin` with a starter config and an optional systemd user service (`f5.service`):

```bash
chmod +x install.sh uninstall.sh scripts/*.sh
./install.sh                  # Client setup + systemd user service
./install.sh --role server    # Server setup with TLS cert/key paths prefilled
./install.sh --no-systemd     # Binary + starter config only
```

*(Pass `--skip-build` if you already ran `cargo build --release`.)*

When systemd is enabled, manage the service with `f5.service`:

```bash
systemctl --user status f5.service
systemctl --user stop f5.service
systemctl --user start f5.service
journalctl --user -u f5.service -f
```

### Uninstalling with `uninstall.sh`

```bash
./uninstall.sh          # Stops daemon, removes f5.service and ~/.local/bin/f5 (keeps configs/keys)
./uninstall.sh --purge  # Also deletes ~/.config/f5 (keys, certs, configs, local state)
```

### Convenience Launchers (`scripts/`)

If you prefer not to type `--type` and `--config-path` every time, two small wrappers are included:

```bash
./scripts/run-server.sh                  # Uses ~/.config/f5/server.toml (creates starter TLS config if missing)
./scripts/run-client.sh                  # Uses ~/.config/f5/client.toml and prints `f5 status`
./scripts/run-client.sh ./my-client.toml # Or pass a custom config path
```

---

## Quick Start: Syncing Two Machines

You only need one `f5` binary on each machine (the server, your desktop, and your laptop). The daemon starts automatically the first time you run `f5 init`.

### 1. Start the server (TLS 1.3 enabled)

Create a `server.toml`:

```toml
role = "server"

[server]
ip = "192.168.1.10"
port = 8080
tls_cert_path = "server.crt"
tls_key_path = "server.key"
```

Start it:

```bash
f5 init --config-path server.toml
```

If `server.crt` and `server.key` don't exist yet, `f5` automatically generates a self-signed TLS 1.3 certificate and an owner-only (`0600`) private key. Copy `server.crt` to your client machines so they can trust your server.

*(If you omit `tls_cert_path` / `tls_key_path`, the server falls back to plaintext HTTP + a separate TCP `protocol_port` for local testing.)*

### 2. Start both clients

Create a `client.toml` on each machine (point `tls_ca_path` at the copied `server.crt`):

```toml
role = "client"
conflict_strategy = "newer" # newer | manual | source | dest
ignore_patterns = [".git", ".tmp", "target/"]

[client]
port = 3000
tls_ca_path = "server.crt"

[server]
ip = "192.168.1.10"
port = 8080
```

Initialize each daemon:

```bash
f5 init --config-path client.toml
f5 status
```

You should see your `node_id` and `broker: wss://192.168.1.10:8080/ws (connected)`.

### 3. Pair a folder

**On your desktop**, create a single-use invite token:

```bash
f5 pair create ~/Projects --acl read-write --config-path client.toml
```

It prints a code like `F5-7492-XKQP` and a `folder_id`.

**On your laptop**, redeem that code to link it to a local folder:

```bash
f5 pair join F5-7492-XKQP ~/Projects --config-path client.toml
```

*(For a read-only backup drive, pass `--acl read-only` when creating the invite.)*

### 4. Start watching

On **both** machines, tell the watcher to sync that folder through the broker using `folder://<folder_id>`:

```bash
f5 watch ~/Projects folder://<folder_id> --config-path client.toml
```

From here on, creating, editing, or deleting files on either machine syncs automatically in the background. When a machine goes offline and starts back up later with `f5 init`, it picks up where it left off without needing to re-pair.

---

## Other Useful Commands

### Targeted pairing (without invite codes)

When you already know a peer's `NodeID`:

```bash
# On the target machine (temporarily allow requests for 5 minutes)
f5 discover --enable 300

# On the initiating machine
f5 pair request <target_node_id> <folder_id> --acl read-write

# Back on the target machine
f5 pair pending
f5 pair approve <req_id> ~/Projects --config-path client.toml
# or:
f5 pair reject <req_id>
```

### Managing folders & daemon

```bash
f5 status                          # Show role, NodeID, connection state, and paired folders
f5 pause <folder_id>               # Pause one folder without stopping other syncs
f5 resume <folder_id>              # Resume and catch up on missed changes
f5 unpair <folder_id>              # Detach locally and revoke server membership
f5 stop ~/Projects                 # Stop watching a specific folder
f5 stop                            # Shut down the daemon cleanly
```

### Local folder-to-folder mirroring

If you just want to mirror two directories on the same machine, skip the server and pass both local paths:

```bash
f5 watch /path/to/source /path/to/dest --config-path config.toml --debounce 500
```

You can also add `--dry-run` and `--verbose` to preview `init` / `watch` without modifying state.

---

## Configuration & Environment Overrides

You can keep shared settings in one `config.toml` and put machine-specific fields (`role`, `port`, `key_path`) in an optional sibling `config.local.toml` (or pass `--local-config <path>` / `F5_LOCAL_CONFIG`).

| Env Variable | Purpose |
|---|---|
| `TYPE` | Node role override (`client` or `server`). |
| `CLIENT_PORT` | Overrides `[client].port` (default: `3000`). |
| `SERVER_PORT` | Overrides `[server].port` (default: `8080`). |
| `IP_ADD` | Overrides automatic local IP detection when binding. |
| `F5_LOCAL_CONFIG` | Path to a node-local TOML override file. |

Priority order is: CLI flags → local override TOML → shared TOML → environment variables/defaults.

---

## Running Tests

```bash
cargo test
```

The test suite includes **94 tests** covering unit logic, CLI bootstrap & locking, daemon IPC, the v2.0.0 protocol, TLS 1.3 / `wss://` transport, live bidirectional watching, and real-world multi-machine usage scenarios.

---

## Documentation

If you want to dive deeper into how everything fits together:

* [Architecture Overview](./docs/architecture/README.md) — Crate layering and how a file edit moves end-to-end.
* [Daemon Lifecycle & UDS IPC](./docs/architecture/daemon-and-ipc.md) — Single-binary bootstrap, lockfile exclusivity, and all IPC commands.
* [Sync Pipeline & State Storage](./docs/architecture/sync-pipeline-and-state.md) — Watching, echo suppression, conflict handling, and `sled` schemas.
* [Networking, TLS, Config & Testing](./docs/architecture/networking-and-config.md) — Config precedence, Ed25519 identity, TLS 1.3 setup, HTTP/WS endpoints, and test targets.
* [Protocol Specification (v2.0.0)](./docs/peer-matchmaking-sync-protocol-specification.md) — Detailed wire protocol spec and planned future improvements.
* [Roadmap](./docs/RoadMap.md) — Broader long-term vision and post-v3 feature ideas.

## License

MIT — see [LICENSE.txt](./LICENSE.txt).
