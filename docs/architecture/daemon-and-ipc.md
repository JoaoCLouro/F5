# Daemon Lifecycle & UDS IPC

`f5` ships as a single executable ([src/main.rs](../../src/main.rs)) that acts as either the short-lived CLI client or the long-lived background daemon depending on the `F5_DAEMON` environment variable.

## 1. Dual-Mode Entry & Auto-Spawn

1. `cli::client::runtime_paths()` determines the Unix socket (`f5.sock`) and lockfile (`f5.lock`) location:
   - Prefers `$XDG_RUNTIME_DIR` when set and non-empty.
   - Otherwise creates `<temp_dir>/f5-<uid>` with mode `0700` and verifies via `symlink_metadata` that it is a real directory (not a symlink) owned by `geteuid()` with no group/other permissions (`mode & 0o077 == 0`).
2. If `F5_DAEMON` is present, `main.rs` immediately calls `daemon::run(&sock_path, &lock_path)` before `clap` parses arguments.
3. Otherwise, `cli::parse_args()` validates arguments and `cli::into_control_request()` resolves relative filesystem paths (leaving `*://*` URLs intact) and returns `Ok(None)` if `--dry-run` is active.
4. `cli::client::connect_or_spawn_daemon()` tries `UnixStream::connect(&sock_path)`:
   - For `f5 stop`, `NotFound` or `ConnectionRefused` returns cleanly (`"Daemon is not running."`) without starting a daemon.
   - For `init` or `watch`, it spawns `current_exe()` in a new process group (`.process_group(0)`) with `F5_DAEMON=1` and stdio redirected to `/dev/null`, polling the socket until `DAEMON_STARTUP_TIMEOUT` (3 seconds).

## 2. Lockfile Exclusivity & Takeover

In [src/daemon/lock.rs](../../src/daemon/lock.rs) and [src/daemon/mod.rs](../../src/daemon/mod.rs):

- `acquire_lock()` opens `f5.lock` (`0o600`) and polls `File::try_lock()` every `LOCK_POLL` (20 ms) up to `LOCK_WAIT` (1 second):
  - Why wait 1 second? If a new daemon starts while the previous daemon is still tearing down (after replying `"Shutting down daemon"`), the newcomer waits for the lock to be released and takes over cleanly instead of exiting prematurely. Note that `DAEMON_STARTUP_TIMEOUT` (3s) must remain greater than `LOCK_WAIT` (1s).
  - If the lock remains held after `LOCK_WAIT`, `acquire_lock()` returns `Ok(None)` and the second daemon exits `Ok(())` without touching `f5.sock`.
- Drop order in `daemon::run()` is deliberate:
  1. The Tokio runtime drops first.
  2. `SocketGuard` removes `f5.sock` (even on panic unwind).
  3. `_lock_file` drops last, releasing the `flock`.
- Signal handlers (`SIGINT`, `SIGTERM`) are registered in `async_main()` **before** binding `UnixListener`, ensuring that once `f5.sock` is visible to callers, signals will trigger a graceful shutdown and socket cleanup.

## 3. UDS Framing & Protocol

Both CLI and daemon share `protocol::ipc::codec()` ([src/protocol/ipc.rs](../../src/protocol/ipc.rs)):

- Transport: length-delimited frames capped at `MAX_FRAME_LEN` (64 KiB).
- Payload: `rkyv` 0.8 serialized `ControlRequest` and `ControlResponse` decoded via `protocol::decode_rkyv()` ([src/protocol/mod.rs](../../src/protocol/mod.rs)), which aligns unaligned slices into `AlignedVec::<16>` before validation.
- Connection behavior in [src/daemon/control.rs](../../src/daemon/control.rs):
  - Multiple requests can share one UDS connection.
  - A malformed `rkyv` payload returns `ControlResponse::Err(...)` and keeps the connection open.
  - An oversized/broken frame sends a best-effort error response and closes that client connection without affecting other clients or the daemon.

## 4. `Init` Mode Switching & `Watch` Restrictions

The daemon runs a single active `ServiceRuntime` (`NodeRole::Client` or `NodeRole::Server`) managed in [src/daemon/control.rs](../../src/daemon/control.rs):

- **`ControlRequest::Init`**: Resolves `NodeRole` (`cli_node_type` -> local override TOML -> shared TOML `role` -> daemon `TYPE` env var), registers the active IP (and client `user_hash`) into the shared TOML file, and binds the HTTP listener before replying. Aborts any previous `ServiceRuntime` task and awaits it. When switching to `NodeRole::Server`, it also clears all active `watchers` and cached `dbs`.
- **`ControlRequest::Watch`**: Rejected in `Server` mode (`"Server mode only supports init and stop"`). Otherwise spawns a `DirectoryWatcher`, registers a per-`(source, destination)` `sync_lock`, and bridges events on a blocking worker thread.
- **`ControlRequest::Stop`**:
  - `source: None, destination: None` shuts down all watchers, DB handles, and the active `ServiceRuntime`, then exits the daemon loop (allowed in both Client and Server modes).
  - With `source` and/or `destination`, removes matching watchers while keeping the daemon alive (rejected in `Server` mode).
