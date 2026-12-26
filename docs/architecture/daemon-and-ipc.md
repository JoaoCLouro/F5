# Daemon Lifecycle & UDS IPC

`f5` ships as a single executable ([src/main.rs](../../src/main.rs)) so you never have to juggle separate client and server binaries. Depending on whether `F5_DAEMON` is set in the environment, it either runs as a quick CLI tool or becomes the long-lived background daemon.

## 1. Starting Up & Finding the Socket

1. `cli::client::runtime_paths()` picks where `f5.sock` and `f5.lock` live:
   - First choice: `$XDG_RUNTIME_DIR` (already private to your user on Linux).
   - Fallback: `<temp_dir>/f5-<uid>`, created with mode `0700` and double-checked with `symlink_metadata` so nobody else can plant a symlink or read your control socket.
2. If `F5_DAEMON` is set, [main.rs](../../src/main.rs) jumps straight into `daemon::run(&sock_path, &lock_path)` before `clap` even looks at arguments.
3. Otherwise, `cli::parse_args()` parses your command and `cli::into_control_request()` normalizes local paths against your current directory (leaving URLs like `http://...`, `wss://...`, and `folder://...` untouched). If `--dry-run` is set, it stops right there without touching the daemon.
4. `cli::client::connect_or_spawn_daemon()` tries to connect to `f5.sock`:
   - If you ran `f5 stop` and no daemon is listening, it simply prints `"Daemon is not running."` and exits cleanly.
   - For anything else, it spawns a detached copy of itself (`F5_DAEMON=1`, new process group, stdio pointed at `/dev/null`) and polls until the socket accepts connections (up to `DAEMON_STARTUP_TIMEOUT` = 3s).

## 2. Keeping One Daemon Per Runtime Dir

In [src/daemon/lock.rs](../../src/daemon/lock.rs) and [src/daemon/mod.rs](../../src/daemon/mod.rs):

- `acquire_lock()` opens `f5.lock` (`0o600`) and retries `try_lock()` every 20 ms for up to `LOCK_WAIT` (1 second).
  - That 1-second grace period matters when you restart quickly: if the old daemon is still cleaning up after replying `"Shutting down daemon"`, the new one waits briefly and takes over cleanly instead of bailing out.
  - Because `DAEMON_STARTUP_TIMEOUT` (3s) is longer than `LOCK_WAIT` (1s), the CLI always gives takeover enough time to finish.
  - If another daemon genuinely owns the lock past 1 second, the newcomer exits `Ok(())` without disturbing `f5.sock`.
- When shutting down, Rust drops guards in reverse declaration order:
  1. The Tokio runtime stops first.
  2. `SocketGuard` removes `f5.sock` (even during a panic unwind).
  3. `_lock_file` drops last, releasing the file lock.
- Signal handlers (`SIGINT`, `SIGTERM`) are registered **before** binding `f5.sock`, so once the socket exists, signals always shut the daemon down gracefully.

## 3. Talking Over the Unix Socket

Both ends share `protocol::ipc::codec()` ([src/protocol/ipc.rs](../../src/protocol/ipc.rs)):

- **Framing:** Length-delimited frames capped at `MAX_FRAME_LEN` (64 KiB).
- **Encoding:** `rkyv` 0.8 payloads decoded with `protocol::decode_rkyv()` ([src/protocol/mod.rs](../../src/protocol/mod.rs)), which copies into a 16-byte aligned buffer whenever a slice isn't already aligned.
- **Error handling in [control.rs](../../src/daemon/control.rs):**
  - One UDS connection can send multiple requests in a row.
  - A corrupted `rkyv` payload gets a `ControlResponse::Err(...)` reply and keeps the connection alive.
  - A broken or oversized frame gets a best-effort error reply and closes only that client connection.

## 4. What the Daemon Holds (`DaemonState`)

In [src/daemon/mod.rs](../../src/daemon/mod.rs), the running daemon coordinates four pieces of shared state:

- `runtime` — The active `ServiceRuntime` (`NodeRole::Client` or `NodeRole::Server`), its background listener task, and config path.
- `session` — `Arc<RwLock<Option<ClientSession>>>`, holding the active outbound connection to a broker server when running in client mode.
- `watchers` — Active `DirectoryWatcher` handles keyed by `(source, destination)`, each paired with its own async `sync_lock` so batches for the same folder never overlap.
- `dbs` — `Arc<DashMap<PathBuf, sled::Db>>`, shared between `daemon::pipeline` and `ClientSession::apply_and_ack` so both sides reuse the exact same open `sled` handle (opened atomically via `DashMap::entry`).

## 5. Commands & Mode Rules

| CLI Command | IPC Request | What It Does | Server Mode? |
|---|---|---|---|
| `f5 init ...` | `ControlRequest::Init` | Picks role (`--type` -> local TOML -> shared TOML -> `TYPE`), writes active IP/port, restarts listener, and connects client to broker if `[server].ip` is set. Switching to `server` clears watchers, DBs, and any client session. | Allowed |
| `f5 watch <src> <dst>` | `ControlRequest::Watch` | Starts watching `<src>`. Use `folder://<id>` (or `broker`) for v2.0.0 paired sync, or a local path / `http://...` for the legacy pipeline. | Rejected |
| `f5 stop` | `ControlRequest::Stop { None, None }` | Shuts down watchers, closes DB handles, drops client session, stops listener, and exits daemon. | Allowed |
| `f5 stop [src] [dst]` | `ControlRequest::Stop { Some(..), .. }` | Stops matching watchers while keeping the daemon running. | Rejected |
| `f5 pair create <dir> [--acl] [--ttl]` | `ControlRequest::PairCreate` | Asks broker for a single-use `F5-XXXX-XXXX` invite token and binds the new `FolderID` locally. | Rejected |
| `f5 pair join <token> <dir>` | `ControlRequest::PairJoin` | Redeems an invite token, saves `FolderID -> <dir>` locally, and kicks off initial catch-up. | Rejected |
| `f5 pair pending` | `ControlRequest::PairPending` | Lists targeted Mode B pairing requests waiting for your approval. | Rejected |
| `f5 pair approve <req_id> <dir>` | `ControlRequest::PairApprove` | Approves a pending request and binds its `FolderID` locally. | Rejected |
| `f5 pair reject <req_id>` | `ControlRequest::PairReject` | Declines and removes a pending request. | Rejected |
| `f5 pair request <node_id> <folder_id>` | `ControlRequest::PairRequest` | Sends a targeted pairing request to a discoverable peer (or someone who already shares a folder with you). | Rejected |
| `f5 discover --enable <secs>` | `ControlRequest::Discover` | Temporarily lets other authenticated nodes send you Mode B pairing requests. | Rejected |
| `f5 pause <folder_id>` | `ControlRequest::PauseFolder` | Suspends uploads and downloads for one folder without affecting other folders or your broker connection. | Rejected |
| `f5 resume <folder_id>` | `ControlRequest::ResumeFolder` | Unpauses a folder and asks the broker for anything missed while paused. | Rejected |
| `f5 unpair <folder_id>` | `ControlRequest::Unpair` | Removes your local `FolderID` mapping and revokes your membership on the server without stopping the daemon. | Rejected |
| `f5 status` | `ControlRequest::Status` | Shows daemon role, active watcher count, `NodeID`, broker URL/connection state, and every paired folder (`acl`, `rev`, `paused`). | Allowed (reports disconnected broker) |

Whenever a client command runs without an active broker connection, the daemon returns a clear error instead of hanging (`"Not connected to a broker server"`).
