# `f5` Architecture & Internals

This folder documents how `f5` is structured, how its subsystems interact, and the design invariants contributors should preserve.

## Contents

- [Daemon Lifecycle & UDS IPC](./daemon-and-ipc.md) — Single-binary CLI/daemon bootstrap, lockfile exclusivity, socket security, `rkyv` framing, and mode switching.
- [Sync Pipeline & State Storage](./sync-pipeline-and-state.md) — Event debouncing, ignore matching, `sled` schema, line-delta generation, delivery transport, and the standalone `sync::reconcile` engine.
- [Networking, Configuration & Testing](./networking-and-config.md) — `.env` vs `.toml` configuration, Axum client/server HTTP endpoints, Ed25519 identity helpers, and test execution notes.

## Crate Layering & Dependency Direction

The crate in [src/lib.rs](../../src/lib.rs) is organized so dependencies flow strictly downward without cycles:

```mermaid
flowchart TD
    main["main.rs (binary entrypoint)"] --> cli
    main --> daemon
    cli["cli (clap parsing + UDS client)"] --> protocol
    cli --> error
    daemon["daemon (supervisor, UDS server, batch pipeline)"] --> config
    daemon --> net
    daemon --> sync
    daemon --> protocol
    daemon --> error
    net["net (Axum client & server nodes)"] --> config
    net --> sync
    net --> protocol
    sync["sync (watcher, diff, store, transport, reconcile)"] --> protocol
    sync --> error
    config["config (env, TOML, NodeRole, Ed25519 identity)"] --> protocol
    config --> error
    protocol["protocol (rkyv IPC & sync wire types)"]
    error["error (SyncerError)"]
```

### Design Rules

1. **`protocol` and `error` sit at the bottom.** Neither depends on Tokio runtime internals, Axum, `notify`, or `sled`. Wire types (`ControlRequest`, `RequestAction`, `User`, `FileMetaData`) live here rather than inside `cli`, `net::client`, or `net::server`.
2. **`sync` has no upward dependency on `daemon` or `net`.** `WatchBatch` is defined in [src/sync/watcher.rs](../../src/sync/watcher.rs) and `RequestAction` comes from [src/protocol/sync.rs](../../src/protocol/sync.rs), keeping storage, diffing, and filesystem watching independent of the daemon loop.
3. **`daemon` owns orchestration; `cli` owns user interaction.** `main.rs` only chooses between spawning/connecting as a CLI client or entering `daemon::run` when `F5_DAEMON` is set.
