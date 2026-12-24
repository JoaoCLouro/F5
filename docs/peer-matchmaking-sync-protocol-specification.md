# Peer Matchmaking & Synchronization Protocol Specification

**Version:** 2.0.0\
**Status:** Revised Architectural Specification

---

## 1. Executive Summary & Architectural Overview

This specification defines a secure, NAT-traversal-friendly peer discovery, authentication, and real-time directory synchronization protocol for `f5`. Rather than relying on inbound client ports, raw OS paths, or unauthenticated session tokens, clients maintain **outbound TLS/WebSocket streams** to a central **Broker/Relay Server** and authenticate using **Ed25519 cryptographic identities**.

### Core Architectural Principles

1. **Client-Initiated Bidirectional Streams (`wss://`):** Clients never register an inbound `IP:Port` for server-initiated push. Every client daemon opens a persistent outbound TLS WebSocket stream (`wss://server/ws`) to the server. All control messages, pairing events, and delta notifications travel over this outbound socket, working seamlessly behind NAT, CGNAT, firewalls, and roaming mobile networks.
2. **Cryptographic Node Identity (`NodeID`):** Machine identity is anchored to the local Ed25519 keypair (`src/config/identity.rs`), where `NodeID = client_id_hex(verifying_key)`. Every connection authenticates via a cryptographic challenge-response handshake, and the server persists node keys, folder memberships, and ACLs to durable storage (SQLite / `sled`).
3. **Strict Separation of `NodeID`, `FolderID`, and Local Paths:**
   * `NodeID`: Permanent Ed25519-derived machine identity.
   * `FolderID`: Random 128/256-bit workspace identifier shared among paired peers.
   * `local_root_path`: Stored **strictly locally** in each client's `config.toml` / `sled` (`FolderID -> PathBuf`). Wire messages only ever transmit `(FolderID, relative_path)`, ensuring cross-OS compatibility (`Linux <-> macOS <-> Windows`) and preventing filesystem layout leakage.
4. **Headless-Safe, Non-Blocking Pairing UX:** Because the `f5` daemon runs detached (`F5_DAEMON=1`) without a TTY, pairing never blocks HTTP/WS handlers on interactive daemon prompts. Operators pair folders asynchronously via CLI commands (`f5 pair create/join` or `f5 pair pending/approve`).
5. **Decoupled Fan-Out & Reconcile-on-Reconnect:** Senders receive immediate server receipt ACKs (`ServerAck`) without blocking on offline peers. Offline peers catch up upon reconnection via a bounded revision op-log or full manifest tree reconciliation (`src/sync/reconcile/`), eliminating weakest-link link shutdowns and silent divergence.
6. **Preconditioned, Content-Addressed Updates:** Mutations carry `(base_hash, new_hash, rev)` preconditions and content-addressed payloads (SHA-256 / BLAKE3) rather than blind line-offset diffs, preventing silent corruption on concurrent edits and supporting arbitrary binary files.

---

## 2. Transport, Heartbeats & Cryptographic Authentication

### 2.1 Outbound Stream & Presence Detection

1. The client daemon initiates an outbound TLS connection to `wss://<server>/ws`.
2. Both client and server exchange WebSocket `Ping`/`Pong` heartbeats every `15–30s` to maintain NAT bindings and detect offline peers rapidly without waiting for failed file transfers.
3. Local CLI diagnostics (`f5 status` / `f5 info`) inspect daemon state via local IPC, reporting connection status, `NodeID`, active `FolderID` mappings, and per-peer sync health.

### 2.2 Challenge-Response Handshake

Every new WebSocket connection or roaming reconnect executes an Ed25519 challenge-response handshake before any pairing or sync frames are accepted:

```text
Client Daemon (NodeID)                            Server (Broker & Relay)
        |                                                    |
        |-- 1. Hello(NodeID, VerifyingKey) ----------------->|
        |                                                    |-- [Generate Nonce + TS]
        |<-- 2. Challenge(nonce, server_timestamp) ----------|
        |                                                    |
  [Sign(nonce || ts || NodeID)]                              |
        |                                                    |
        |-- 3. AuthProof(Signature) ------------------------>|
        |                                                    |-- [Verify Ed25519 Sig]
        |                                                    |-- [Persist/Load NodeID]
        |<-- 4. AuthOk(SessionToken, ActiveFolders) ---------|
        |                                                    |
```

1. **Hello:** Client sends `Hello(NodeID, VerifyingKey)` where `NodeID == client_id_hex(VerifyingKey)`.
2. **Challenge:** Server generates a single-use cryptographic `nonce` and `server_timestamp`, returning `Challenge(nonce, server_timestamp)`.
3. **AuthProof:** Client signs `nonce || server_timestamp || NodeID` using its Ed25519 `SigningKey` and sends `AuthProof(Signature)`.
4. **Binding & Persistence:** Server verifies the signature against `VerifyingKey` (enforcing key pinning / TOFU if `NodeID` is already registered), binds the active WebSocket stream to `NodeID`, and returns `AuthOk` along with a short-lived `SessionToken` (used for out-of-band HTTP/QUIC blob transfers) and the node's subscribed `FolderID` list.

---

## 3. Headless-Safe Pairing Workflows

Once authenticated, operators link local directories across machines without exposing raw IP addresses or blocking detached daemons.

### 3.1 Mode A: Invite Token / URI (Recommended Default)

*Used for out-of-band pairing (e.g., copying a short-lived code between terminals or chat).*

```text
Initiator CLI / Daemon               Server (Durable Store)               Target CLI / Daemon
         |                                     |                                   |
  [f5 pair create /dir]                        |                                   |
         |-- 1. CreateInvite(NodeA, ACLs) ---->|                                   |
         |                                     |-- [Mint FolderID + Token]         |
         |<-- 2. InviteCreated(Token, F_ID) ---|                                   |
  [Print Token: F5-7492-XKQP]                  |                                   |
         |                                     |          [f5 pair join F5-7492-XKQP /dst]
         |                                     |<-- 3. RedeemInvite(Token, NodeB) -|
         |                                     |-- [Validate & Bind Membership]    |
         |<-- 4. FolderLinked(F_ID, Peers) ----|-- 5. FolderLinked(F_ID, Peers) -->|
         |                                     |                                   |
 [Save F_ID -> /dir locally]                   |                 [Save F_ID -> /dst locally]
```

1. **Create Invite:** On Machine A, the operator runs `f5 pair create /path/to/dir [--acl read-write]`. The daemon requests an invite from the server, which mints a new `FolderID` and a single-use, time-bounded token (e.g., `F5-7492-XKQP`, valid for 10 minutes).
2. **Local Mapping:** Machine A's daemon records `FolderID -> /path/to/dir` in its local `config.toml` / `sled` database and prints the token to the CLI.
3. **Redeem Invite:** On Machine B, the operator runs `f5 pair join F5-7492-XKQP /other/dir`. Machine B's daemon sends `RedeemInvite(Token, NodeB)` to the server.
4. **Link Finalization:** The server validates the token, adds `NodeB` to `FolderID` with the granted ACLs, invalidates the token, and pushes `FolderLinked(FolderID, Peers)` over both daemons' active WebSocket streams. Machine B saves `FolderID -> /other/dir` locally and initiates initial tree reconciliation.

---

### 3.2 Mode B: Scoped Pending Queue (Targeted Node Request)

*Used when pairing with a known `NodeID` within an authenticated Team/Namespace or temporary discoverability window.*

```text
Initiator CLI / Daemon               Server (Durable Store)               Target CLI / Daemon
         |                                     |                                   |
         |-- 1. PairRequest(TargetNode, F_ID)->|                                   |
         |                                     |-- [Persist Pending Request]       |
         |                                     |-- 2. PendingNotice(ReqID) ------->|
         |<-- 3. RequestQueued(ReqID) ---------|                                   |
         |                                     |          [f5 pair pending]        |
         |                                     |          [f5 pair approve <id> /dst]
         |                                     |<-- 4. ApprovePair(ReqID, NodeB) --|
         |<-- 5. FolderLinked(F_ID, Peers) ----|-- 6. FolderLinked(F_ID, Peers) -->|
```

1. **Scoped Discovery:** Discovery is strictly scoped to peers sharing an authenticated `Namespace` / `TeamID`, or peers that explicitly run `f5 discover --enable 5m`. Open global peer listings are disallowed.
2. **Non-Blocking Request:** Initiator sends `PairRequest(TargetNodeID, FolderID)`. The server persists the request in its database and pushes a non-blocking `PendingNotice` to `TargetNodeID` (if online).
3. **CLI Approval:** At any time, the target operator runs `f5 pair pending` to inspect queued requests and runs `f5 pair approve <req_id> /path/to/dir` (or `f5 pair reject <req_id>`), binding `FolderID -> /path/to/dir` locally and triggering `FolderLinked`.

---

## 4. Post-Handshake Data Routing, Reconciliation & Failure Model

### 4.1 Decoupled Sender ACK & Per-Peer Fan-Out (`1-to-N`)

Senders never block on slow or offline peers, and an offline peer never causes healthy links to tear down.

```text
Client A (Writer)               Server (Relay + Op-Log)           Client B (Online)   Client C (Offline)
        |                                  |                              |                   |
        |-- 1. Mutate(F_ID, path,          |                              |                   |
        |       base_h, new_h, rev) ------>|                              |                   |
        |                                  |-- [Validate ACL + Base]      |                   |
        |                                  |-- [Append Ring Buffer rev]   |                   |
        |<-- 2. ServerAck(F_ID, rev) ------|                              |                   |
        |                                  |                              |                   |
        |                                  |-- 3. ForwardMutate(rev) ---->|                   |
        |                                  |-- [Mark NodeC needs_sync] ---|------------------>X
        |                                  |<-- 4. PeerAck(F_ID, rev) ----|                   |
```

1. **Immediate Server Receipt ACK:** Client A transmits a mutation frame `(FolderID, rel_path, origin_node_id, base_hash, new_hash, rev)` (along with content-addressed chunks or verified diff). Once the server validates `NodeA`'s write ACL and appends the revision to the folder's bounded log, it immediately replies `ServerAck(FolderID, rev)`.
2. **Independent Per-Peer Delivery:** The server fans out `ForwardMutate` to all currently connected peers (`Client B`) while marking disconnected peers (`Client C`) as `needs_sync` for `FolderID`. `Client A` continues syncing normally with `Client B`.

---

### 4.2 Hybrid Catch-Up: Bounded Op-Log & Tree Reconciliation

When an offline peer reconnects—or immediately after two non-empty directories are newly paired—the protocol guarantees convergence without requiring unbounded server disk queues:

```text
Client C (Reconnected)                          Server (Relay)
        |                                              |
        |-- 1. Resume(FolderID, last_seen_rev) ------->|
        |                                              |-- [Check Op-Log Window]
        |   [Case A: Within Ring Buffer Window]        |
        |<-- 2a. StreamMissedOps(rev+1 .. latest) -----|
        |                                              |
        |   [Case B: Initial Pair or Log Evicted]      |
        |<-- 2b. RequireManifestReconcile(FolderID) ---|
        |-- 3. Manifest(rel_path, size, sha256, rev) ->|
        |<-- 4. ReconcilePlan(PullList, Conflicts) ----|
```

1. **Fast Op-Log Replay:** On reconnect, Client C sends `Resume(FolderID, last_seen_rev)`. If `last_seen_rev` falls within the server's bounded per-folder ring buffer, the server streams only the missed revisions in order.
2. **Manifest Tree Reconciliation:** On initial pairing (`last_seen_rev = 0`) or if Client C was offline longer than the op-log retention window, the server triggers manifest reconciliation. Client C exchanges its local file manifest `(rel_path, size, sha256, rev)` and uses `src/sync/reconcile/` to fetch only diverged content-addressed blobs and resolve conflicts.

---

### 4.3 Preconditioned, Content-Addressed Mutations

To support binary files, large files, and safe concurrent edits across full-duplex links, blind `u16` line-offset diffs are replaced by preconditioned content-addressed updates:

* **Mutation Envelope:**

  ```text
  (folder_id, rel_path, origin_node_id, base_hash, new_hash, rev, payload_ref)
  ```
* **Precondition Verification & Conflict Routing:** Before applying any update to `rel_path`, the receiving client hashes its local file (`current_local_hash`):
  1. `current_local_hash == new_hash`: **No-op** (file is already converged).
  2. `current_local_hash == base_hash`: **Safe Fast-Forward**—apply the payload and verify `sha256(result) == new_hash`.
  3. `current_local_hash != base_hash`: **Conflict Detected**—do not apply line offsets against mismatched base content. Route to the configured `ConflictStrategy` (`newer`, `source`, `dest`, or `manual`, which preserves both versions by writing a `.conflict-<origin_node_id>-<timestamp>` sibling file).
* **Binary & Large-File Transport:** File contents are transferred as content-addressed chunks (or compressed blobs over authenticated HTTP/QUIC using `SessionToken`) keyed by SHA-256 / BLAKE3 hash. Line-level diffs are permitted only as an optional text optimization and must still pass `sha256(patched) == new_hash` before commit.

---

### 4.4 Two-Layer Echo & Loop Prevention

Full-duplex links prevent infinite write-back loops through coordinated relay and client suppression:

1. **Relay Layer:** The server records `(origin_node_id, op_id)` and strictly enforces a rule never to forward a mutation back to `origin_node_id`.
2. **Client Layer (Atomic Stage-and-Rename):**
   * Incoming content is written to a hidden staging path (`.syncer_state/tmp/<uuid>`) and verified against `new_hash`.
   * The client registers `(rel_path, new_hash)` in an in-memory echo-suppression set.
   * The client atomically calls `rename()` over the target `rel_path` and immediately updates its local `sled` state.
   * When the OS filesystem watcher (`notify`) fires for that write, the watcher matches `(rel_path, current_hash)` against the suppression set and drops the echo event without re-uploading.

---

## 5. Security, Directional ACLs & Lifecycle Management

### 5.1 Transport & Application-Layer Security

* **Mandatory TLS:** All control streams (`wss://`) and out-of-band blob transfers (`https://`) require TLS 1.3.
* **Directional Access Control Lists (ACLs):** The server stores per-member permissions for each `(FolderID, NodeID)` pair:
  * `ReadWrite`: Full bidirectional sync (default).
  * `ReadOnly`: Node may receive deltas and reconcile from the folder, but any `Mutate` frames from this `NodeID` are rejected by the server.
  * `WriteOnly`: Node may push local changes to the folder without receiving remote overwrites.
* **Optional End-to-End Encryption (E2EE):** For zero-knowledge relay deployments, paired peers derive a shared symmetric `FolderKey` during the handshake via X25519 key exchange authenticated by their Ed25519 keys. File chunks are encrypted client-side before upload, and mutation headers `(folder_id, rel_path, new_hash, rev)` are signed with the writer's Ed25519 `SigningKey` so neither the network nor a compromised relay can read file contents or forge unauthorized writes.

### 5.2 Scoped Lifecycle Management

* **Pause / Resume (`f5 pause <folder>` / `f5 resume <folder>`):** Temporarily suspends watcher uploads or remote downloads for a specific `FolderID` while keeping the underlying WebSocket connection and other watched folders active.
* **Detach (`f5 unpair <folder>`):** Removes the local `FolderID -> local_root_path` binding and notifies the server to revoke `(FolderID, NodeID)` membership without affecting the daemon process or other pairings.

---

## 6. Current Implementation Status & Planned Improvements

The v2.0.0 protocol logic (`protocol::wire`, `sync::apply`, `net::server::{store, broker}`, `net::client::session`, daemon control handlers, and CLI commands) is implemented using the crate's existing zero-extra-dependency stack. The following gaps and next improvements remain between the current build and the full target specification:

### 6.1 Transport Upgrade: TLS 1.3 / `wss://` (Gap vs. Sections 1, 2.1, 5.1)

* **Current state:** The bidirectional control stream runs length-delimited `rkyv` frames over plaintext TCP (`server.protocol_port`), and blob transfers run over plaintext HTTP/1.1 (`PUT/GET /blobs/{hash}`).
* **Planned upgrade:** Add `tokio-rustls` (TLS 1.3), `axum`'s `ws` feature, and `tokio-tungstenite` so all control frames travel over a single `wss://<server>/ws` endpoint and blobs over `https://` on the same port. This encrypts traffic in transit, prevents MITM attacks, and simplifies NAT/firewall/reverse-proxy setup by eliminating the separate `protocol_port`.

### 6.2 Wiring `DirectoryWatcher` into `ClientSession::push_mutation`

* **Current state:** `daemon::pipeline` still drives the legacy `RequestAction` line-diff transport (`send_to_destination`). Remote v2.0.0 updates are applied via `sync::apply::apply_mutation` and populate `ClientSession::echo_suppressor()`, while local watcher events are not yet routed to `ClientSession::push_mutation`.
* **Planned upgrade:** When a watched directory matches a paired `FolderID` in `ClientSession`, route debounced `WatchBatch` events through a new v2.0.0 push path:
  1. Skip the folder if `paused` is `true` or ACL is `ReadOnly`.
  2. Hash the changed file (or `None` on deletion) and check `echo_suppressor().check_and_consume(folder_id, rel_path, current_hash)` so remote-applied writes are dropped without re-uploading.
  3. Look up the previous committed hash (`base_hash`) in the local `sled` store.
  4. Upload blob bytes (if any) via `ClientSession::upload_blob` and send `ClientSession::push_mutation`.
  5. Commit the updated `FileMetaData` (and `last_seen_rev`) only after `ServerAck` succeeds, preserving commit-after-delivery crash safety.

### 6.3 Additional Planned Hardening & Features

* **Automatic Reconnect & Heartbeat Timeout:** Wrap `ClientSession` in a supervisor with jittered exponential backoff and dead-peer timeout detection on missed `Ping`/`Pong` frames.
* **Replay-Window & Abuse Controls:** Enforce bounded skew on `server_timestamp` during handshake, per-node rate limiting, and session token revocation on `Unpair`/disconnect.
* **Streaming / Chunked Blob Transfers:** Replace whole-file buffered HTTP transfers (`MAX_BLOB_SIZE = 64 MiB`) with streaming bodies and content-addressed fixed-size chunks (1–4 MiB) for large files, resumable transfers, and deduplication.
* **Optional E2EE & Signed Mutation Headers (Section 5.1):** Add `x25519-dalek` and `chacha20poly1305` for client-side folder encryption and Ed25519 signatures over `(folder_id, rel_path, new_hash, rev)`.
* **Conflict Edge Cases & Server-Side Audit:** Handle remote-delete vs. local-modify explicitly under `ManualPrompt`, and add optional server-side `base_hash` optimistic concurrency tracking / audit history.