# `f5` Architecture & Internals

Welcome to the internals guide for `f5`. If you are trying to figure out where a piece of logic lives, how a file edit travels from one laptop to another, or what rules to keep in mind before editing code, this is the place to start.

## Where to Go Next

- [Daemon Lifecycle & UDS IPC](./daemon-and-ipc.md) — How one `f5` binary acts as both the CLI and the background daemon, how the lockfile and Unix socket stay safe, and how commands flow into the running process.
- [Sync Pipeline & State Storage](./sync-pipeline-and-state.md) — How file edits get picked up, ignored, hashed, pushed over the v2.0.0 protocol (or mirrored locally), applied safely on the other side without echo loops, and tracked in `sled`.
- [Networking, TLS, Configuration & Testing](./networking-and-config.md) — How TOML configs and Ed25519 keys work, how TLS 1.3 / `wss://` and the broker server fit together, how clients stay connected and catch up, and how to run the test suite.
- [Peer Matchmaking & Sync Protocol Specification](../peer-matchmaking-sync-protocol-specification.md) — The v2.0.0 wire protocol design, handshake diagrams, pairing flows, and remaining roadmap items.

## How the Crate Is Layered

Everything in [src/lib.rs](../../src/lib.rs) is arranged so dependencies only flow downward. That keeps low-level pieces easy to test and stops circular imports before they happen:

```mermaid
flowchart TD
    main["main.rs (CLI or daemon entrypoint)"] --> cli
    main --> daemon
    cli["cli (clap commands + UDS client)"] --> protocol
    cli --> error
    daemon["daemon (supervisor, UDS server, watch pipeline)"] --> config
    daemon --> net
    daemon --> sync
    daemon --> protocol
    daemon --> error
    net["net (TLS 1.3, Axum server, broker, client session)"] --> config
    net --> sync
    net --> protocol
    sync["sync (watcher, apply, diff, hash, store, transport, reconcile)"] --> protocol
    sync --> error
    config["config (TOML, NodeRole, Ed25519 identity)"] --> protocol
    config --> error
    protocol["protocol (rkyv helpers, IPC, sync types, v2 wire frames)"]
    error["error (SyncerError)"]
```

### A Few Simple Rules We Follow

1. **`protocol` and `error` live at the bottom.** They don't pull in Tokio runtimes, Axum, `notify`, or `sled`. Wire structs and shared constants (including `STATE_DIR_NAME = ".syncer_state"`) live in [protocol/](../../src/protocol/mod.rs) so any layer can share them cleanly.
2. **`sync` stays focused on files and local state.** It handles watching folders, computing hashes/diffs, storing metadata in `sled`, and safely applying incoming mutations—without needing to know anything about `daemon` or `net`.
3. **`net` handles talking over the wire.** That includes TLS 1.3 setup ([tls.rs](../../src/net/tls.rs)), the server broker and durable store ([server/](../../src/net/server/mod.rs)), and each client's outbound connection ([session.rs](../../src/net/client/session.rs)).
4. **`daemon` glues everything together; `cli` just talks to the user.** [main.rs](../../src/main.rs) checks `F5_DAEMON`: if it's set, we run as the background service; otherwise we parse CLI flags, send one request over the Unix socket, print the reply, and exit.

## Big-Picture Flow of a Synced File

When two machines are paired over TLS 1.3 (`wss://`), a normal edit looks like this:

1. You save `notes.md` on your desktop.
2. `DirectoryWatcher` notices the change, waits out a short debounce window, and drops anything inside `.syncer_state` or your `ignore_patterns`.
3. `daemon::pipeline` sees that the watched folder is paired with a `FolderID`, checks it isn't paused or `read-only`, streams the file through SHA-256 without buffering it, and makes sure it isn't just an echo from a recent download.
4. `ClientSession` uploads the file as resumable 1 MiB chunks to `https://<server>/blobs/<sha256>/manifest`, `/chunks/{index}`, and `/complete` using your session token (verifying per-chunk and whole-file SHA-256), then sends a `Mutate` envelope over `wss://<server>/ws`.
5. The broker checks your ACL and blob presence, bumps the folder's revision number, saves the op in its bounded log, and immediately sends `ServerAck` back to your desktop—never stalling just because another machine is asleep.
6. Your desktop commits the new hash to its local `sled` DB (only after `ServerAck` arrives).
7. The broker pushes `ForwardMutate` to every other online peer in that folder (never back to you). Your laptop streams `https://<server>/blobs/<sha256>` into a staging file, checks whole-file SHA-256 and `base_hash`, records an echo-suppression entry, writes to a temp file under `.syncer_state/tmp/`, atomically renames it into place, updates its local `sled` hash, and replies `PeerAck`.

If your laptop was offline, it catches up automatically on reconnect—either replaying the missed ops from the broker's ring buffer or running a manifest reconciliation if it was gone long enough for the log to roll over.
