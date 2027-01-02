# Networking, TLS, Configuration & Testing

This doc covers how machines find and trust each other, how configuration files are structured, what the server and client expose over the network, and how to run the test suite.

## 1. Configuration Model ([src/config/](../../src/config/mod.rs))

`f5` uses a shared TOML file (`config.toml`) plus an optional node-local override (`--local-config`, `F5_LOCAL_CONFIG`, or sibling `<stem>.local.toml`), with env vars (`TYPE`, `CLIENT_PORT`, `SERVER_PORT`, `IP_ADD`) overriding fields that differ per machine.

### Shared TOML (`TomlConfig`)

- **Sync rules:** `conflict_strategy` (`newer` | `manual` | `source` | `dest`) and `ignore_patterns` (e.g. `[".git", ".tmp", "build/"]`).
- **`[client]` table:** `ip`, `port` (default `3000`), `user_hash` (64-char hex node ID), and optional `tls_ca_path` (custom CA PEM to trust when connecting over `wss://`).
- **`[server]` table:** `ip`, `port` (default `8080`), optional `protocol_port` (only used in plaintext fallback mode), and optional `tls_cert_path` / `tls_key_path` (enables single-port TLS 1.3 `wss://` + `https://`).
- **`[network]` table:** optional server-wide pacing caps `max_upload_kbps` and `max_download_kbps` (KiB/s, `0` = unlimited), plus `throttle_lan` (`false` = exempt loopback/private/ULA peers). See [Bandwidth Throttling](bandwidth-throttling-design.md).
- **Optional top-level `role`** (`client` | `server`, aliased as `type`) for single-node setups.

### Node-Local Override (`LocalConfig`)

Holds only machine-specific fields (`role` / `type`, optional `port`, and private `key_path`) so you can share one `config.toml` across devices without duplicating ignore rules or server info.

### Priority Order & Auto-Registration

- **Role:** `--type` / `TYPE` → local override TOML → shared TOML `role` → process `TYPE` env var.
- **Port:** `CLIENT_PORT` / `SERVER_PORT` → local override `port` → shared TOML `port` → default (`3000` / `8080`).
- **Bind IP:** `IP_ADD` → `local_ip_address::local_ip()` → previously saved IP in shared TOML.
- On `init`, the server writes `[server].ip` and `[server].port` atomically to the shared TOML. The client persists `[client].ip`, `[client].port`, and its deterministic `[client].user_hash`, and connects its persistent broker session if `[server].ip` is configured.

## 2. Node Identity ([identity.rs](../../src/config/identity.rs))

Every client machine owns a private Ed25519 signing key (`client.key`, created with `0o600` permissions on Unix via `create_new(true)`). Its `NodeID` is the lowercase hex SHA-256 of `b"f5-client-id-v1" || verifying_key`.

- That same `NodeID` is persisted in `[client].user_hash` and pinned on the server the first time the client connects (TOFU). If another connection ever claims your `NodeID` with a different public key, the broker rejects it with `KeyMismatch`.
- On every new connection, the client signs a single-use random `nonce || server_timestamp || node_id` challenge from the server before any pairing or sync frame is accepted.

## 3. TLS 1.3 & Transport ([tls.rs](../../src/net/tls.rs))

All TLS acceptors and client connectors are built strictly for **TLS 1.3** using `rustls` with the `ring` crypto provider:

- **When `[server].tls_cert_path` and `[server].tls_key_path` are set (recommended):**
  - If either file is missing, `ensure_server_tls_files()` generates a self-signed X.509 certificate for the server's IP + `localhost` (key saved with mode `0o600`).
  - `serve_axum_tls()` serves **both** the control WebSocket (`wss://<server>:<port>/ws`) and content-addressed blob transfers (`https://<server>:<port>/blobs/{hash}`) over that single port.
  - Clients trust the server's CA certificate via `[client].tls_ca_path` (or bundled Mozilla `webpki-roots` for public CA certificates) and refuse untrusted certificates or plaintext downgrades.
- **When TLS paths are omitted (backwards-compatible dev/test mode):**
  - The server exposes plaintext HTTP on `server.port` plus a length-delimited `rkyv` TCP broker listener on `server.protocol_port` (defaults to `port + 1`, configured via `[server].protocol_port`).

## 4. Server Node ([src/net/server/](../../src/net/server/mod.rs))

The server combines three focused modules:

- **[store.rs](../../src/net/server/store.rs)** (`BrokerStore`): Durable `sled` persistence for nodes, folders, ACLs, bounded op-logs, manifests, invites, and pending requests; in-memory session tokens, discoverability windows, and live peer channels; atomic SHA-256-verified blob storage and resumable fixed-size chunk staging (`blobs/.pending/{hash}/`) with stale upload GC.
- **[broker.rs](../../src/net/server/broker.rs)**: Handles both WebSocket (`handle_ws_connection`) and TCP (`serve_broker`) streams through one shared `FrameConn` enum—Ed25519 challenge-response handshake, `Ping`/`Pong` heartbeats, Mode A/B pairing, `Unpair`, immediate `ServerAck`, relay-layer echo prevention, directional ACL enforcement (`ReadWrite`, `ReadOnly`, `WriteOnly`), `needs_sync` tracking, fast op-log replay, and manifest reconciliation.
- **[routes.rs](../../src/net/server/routes.rs)**:
  - `GET /` — Health check (`"f5 broker serving"`).
  - `GET /ws` — Upgrades to the bidirectional broker WebSocket stream (`wss://<server>/ws`).
  - Bearer session-token middleware protects every route under `/blobs/*` (including extractor failures, so malformed bodies cannot bypass auth):
    - `POST /blobs/{hash}/manifest` — Declares (idempotently) or checks a `ChunkManifest` for a resumable chunked upload; `409` on conflicting manifest.
    - `GET /blobs/{hash}/manifest` — Returns the manifest of a pending or published blob.
    - `PUT /blobs/{hash}/chunks/{index}` — Uploads one 1 MiB (or shorter final) chunk; verifies exact length and domain-separated chunk digest; idempotent/resumable.
    - `GET /blobs/{hash}/chunks/{index}` — Reads and verifies a single chunk from a pending or published blob.
    - `GET /blobs/{hash}/status` — Returns `ChunkUploadStatus` (`complete` flag and received chunk indices for resume).
    - `POST /blobs/{hash}/complete` — Streams all chunks into a temp file, verifies whole-file SHA-256, and atomically publishes the blob; cleans up pending files.
    - `PUT /blobs/{hash}` — Whole-blob upload for small/legacy clients (verifies SHA-256, rejects >64 MiB and invalid hashes).
    - `GET /blobs/{hash}` — Streaming download with explicit `Content-Length` (`401` if unauthenticated, `404` if missing, `400` if invalid hash format).

  All legacy registration endpoints (`/protocol/info`, `/load`, `/send`, `/users`, `/clients*`, `/quit/*`) have been removed.

## 5. Client Node ([src/net/client/](../../src/net/client/mod.rs))

- **[session.rs](../../src/net/client/session.rs)** (`ClientSession`):
  - Connects via `connect_wss()` (TLS 1.3 WebSocket + HTTPS blobs) or `connect()` (plaintext TCP + HTTP blobs) behind unified `ClientTransport` and `BlobTransport`/`BlobStream` enums.
  - Completes the Ed25519 handshake, keeps the connection alive with heartbeats, and automatically sends `Resume` for any known unpaused folders whose server revision moved ahead while offline.
  - Holds a `Weak<SessionInner>` in the IO loop task so dropping the last `ClientSession` cleanly closes the socket and stops heartbeats without leaking tasks.
  - Serializes request-reply RPCs (`create_invite`, `redeem_invite`, `set_discoverable`, `pair_request`, `list_pending`, `approve_pair`, `reject_pair`, `unpair_folder`, `push_mutation`, `push_mutation_from_file`) with `rpc_lock` while letting unsolicited pushes (`ForwardMutate`, `PendingNotice`, `MissedOps`, `RequireManifestReconcile`, `ReconcilePlanReady`) flow independently.
  - Uploads content via resumable 1 MiB chunks from either byte slices (`push_mutation`, `upload_blob`) or files (`push_mutation_from_file`, `upload_blob_from_path`), computing whole-file SHA-256 and domain-separated per-chunk hashes with bounded memory.
  - Streams downloads with `Content-Length`/chunked HTTP body parsing into a local staging file (`stage_remote_blob`, `download_blob_to_path`), verifies whole-file SHA-256 before applying, then applies via `sync::apply::apply_mutation_from_file()` with atomic stage-and-rename, updates the shared `sled` DB cache, records echo suppression entries, and replies `PeerAck`.

## 5b. Bandwidth Throttling ([rate_limit.rs](../../src/net/rate_limit.rs))

Server-wide async token-bucket limiters (`[network]`) pace traffic to remote peers so large syncs do not cause bufferbloat on residential uplinks. Protocol/chunking and SHA-256 verification are unchanged.

- At startup the server constructs one shared upload limiter (`max_upload_kbps`, server -> peer) and one shared download limiter (`max_download_kbps`, peer -> server). `0` disables a cap.
- Burst ceiling is `max(64 KiB, rate * 0.1)` (~100 ms of traffic), avoiding a 1 MiB stop-and-go burst. Sleep happens outside the mutex so concurrent connections reserve time slots without lock contention.
- Loopback, RFC 1918, link-local, and IPv6 ULA peers bypass both limiters by default; set `throttle_lan = true` to cap them too. Classification uses `ConnectInfo<SocketAddr>` on HTTP/TLS/WS and `peer_addr` on the plaintext TCP broker listener.
- Blob HTTP response bodies are sliced into 32 KiB (64 KiB above 5 MiB/s) paced frames; inbound chunk/whole-blob bodies and WSS/TCP wire frames are accounted in the same sub-chunks.
- Starter server configs generated by [install.sh](../../install.sh) and [scripts/run-server.sh](../../scripts/run-server.sh) include the `[network]` section with unlimited defaults.
- Full design rationale and starter cap recommendations are in [bandwidth-throttling-design.md](bandwidth-throttling-design.md).

## 6. Running the Test Suite

The repo has **112 passing tests** across eight targets:

| Target | Tests | What It Covers | Command |
|---|---|---|---|
| Library unit tests | 55 | `protocol` (`rkyv`, wire normalization, invites, chunk manifest types), `config` (`[network]` parsing/defaults) & Ed25519 identity, `net::rate_limit` (token bucket, LAN classification, pacing helpers), `net::tls` (TLS 1.3 certs & validation), `net::server::store` (TOFU, invites, op-log eviction, chunked upload/resume/GC), `net` routers (bearer auth, paced response bodies, peer limiter selection), `sync` (`apply`, `diff`, `hash`, `reconcile`, `transport`), `daemon::pipeline::process_paired_batch` | `cargo test --lib` |
| CLI binary tests | 8 | Process bootstrap, `$XDG_RUNTIME_DIR`, mode `0700` fallback dir validation, lock contention, `SIGTERM` cleanup | `cargo test --test cli_bin` |
| Daemon integration tests | 27 | UDS framing, lock races, mode switching, local/HTTP watching, shared TOML IP/hash re-attachment | `cargo test --test daemon` |
| Protocol integration tests | 12 | Handshake failure modes (`Unauthenticated`, `InvalidHandshake`, `Unauthorized`, `KeyMismatch`), Mode A/B pairing, `ReadOnly`/`WriteOnly` ACLs, 3-peer fan-out, fast op-log replay, evicted-log manifest reconcile, conflict siblings, path traversal rejection, blob HTTP auth/validation, chunk endpoint validation/resume/publish, 3 MiB multi-chunk peer sync | `cargo test --test protocol` |
| CLI + multi-daemon test | 1 | Spawns real server and two client daemons exercising `status`, `pair`, `discover`, `pause`, `resume`, `unpair`, and `stop` | `cargo test --test integrations` |
| TLS 1.3 & live watcher tests | 2 | Single-port `wss://` + `https://` sync (including multi-chunk TLS blob transfers), untrusted CA and plaintext downgrade rejection, live 3-daemon bidirectional watcher sync over `wss://` | `cargo test --test tls_and_watcher` |
| Real-world usage tests | 4 | Full Desktop/Laptop daily project sync (nested + binary + ignores), laptop offline/reconnect catch-up, read-only backup + pause/resume, clean unpair | `cargo test --test usage` |
| Bandwidth throttling tests | 3 | WAN blob download pacing, LAN exemption on loopback, WAN chunk upload pacing, starter config `[network]` declarations | `cargo test --test bandwidth_throttling` |

Run everything at once with `cargo nextest run` (or `cargo test`).

> **Sandbox note:** A few tests in [tests/daemon.rs](../../tests/daemon.rs) call `local_ip_address::local_ip()`, which queries Linux netlink sockets. If you run inside a restricted sandbox that blocks netlink, run `cargo test` outside the sandbox to exercise those tests.
