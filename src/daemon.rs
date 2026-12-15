use crate::client::serve_client;
use crate::cli::{ControlRequest, ControlResponse};
use crate::db::{build_file_delta, get_or_open_db};
use crate::server::build_server;
use crate::types::SyncerError;
use crate::watcher::{DirectoryWatcher, bridge_watcher_events};
use bytes::Bytes;
use dashmap::DashMap;
use futures::{SinkExt, StreamExt};
use rkyv::rancor::Error as RkyvError;
use rkyv::util::AlignedVec;
use std::collections::HashSet;
use std::fs::{File, OpenOptions, TryLockError};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UnixListener, UnixStream};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use walkdir::WalkDir;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NodeRole {
    Client,
    Server,
}

impl std::fmt::Display for NodeRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NodeRole::Client => write!(f, "client"),
            NodeRole::Server => write!(f, "server"),
        }
    }
}


/// Resolves the node role from the provided configuration file path.
/// If the "TYPE" environment variable is not set, defaults to `NodeRole::Client`.
fn resolve_node_role(config_path: &Path, cli_node_type: Option<&str>) -> Result<NodeRole, String> {
    let _ = dotenv::from_path(config_path);

    let raw_type = cli_node_type
        .map(str::to_owned)
        .or_else(|| dotenv::var("TYPE").ok());

    match raw_type.as_deref().map(str::trim) {
        Some(t) if t.eq_ignore_ascii_case("client") => Ok(NodeRole::Client),
        Some(t) if t.eq_ignore_ascii_case("server") => Ok(NodeRole::Server),
        Some(other) => Err(format!(
            "Invalid TYPE '{other}': expected 'client' or 'server'"
        )),
        None => Err(
            "Missing TYPE environment variable (expected 'client' or 'server')".into(),
        ),
    }
}




/// Client Runtime Handler
struct ServiceRuntime {
    role: NodeRole,
    handler: JoinHandle<()>,
    _config: PathBuf,
}

/// Represents a batch of filesystem events to be processed together.
#[derive(Debug)]
pub struct WatchBatch {
    pub source: String,
    pub destination: String,
    pub paths: Vec<PathBuf>,
}

/// Represents an active watcher and its associated synchronization lock.
struct WatchEntry {
    _watcher: DirectoryWatcher,
    sync_lock: Arc<Mutex<()>>,
}

/// Shared Daemon State Handler
struct DaemonState {
    runtime: Mutex<Option<ServiceRuntime>>,
    watchers: DashMap<(String, String), WatchEntry>,
    dbs: DashMap<PathBuf, sled::Db>,
    fs_tx: mpsc::Sender<WatchBatch>,
}

/// Largest frame (one serialized request or response) either side will accept.
/// Shared by the daemon and the CLI so both ends always agree.
pub const MAX_FRAME_LEN: usize = 64 * 1024;

/// How long a freshly started daemon waits for the lock before concluding that
/// another daemon is genuinely running. This covers the window where a previous
/// daemon has already stopped serving but has not released the lock yet.
const LOCK_WAIT: Duration = Duration::from_secs(1);
const LOCK_POLL: Duration = Duration::from_millis(20);

/// Pause after a failed `accept()` so a persistent error cannot spin the loop.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

type BoxError = Box<dyn std::error::Error + Send + Sync>;
type ControlFramed = Framed<UnixStream, LengthDelimitedCodec>;

/// The codec both ends of the control socket must use.
pub fn codec() -> LengthDelimitedCodec {
    LengthDelimitedCodec::builder()
        .max_frame_length(MAX_FRAME_LEN)
        .new_codec()
}

/// Removes the socket file when dropped, including when unwinding from a panic.
struct SocketGuard(PathBuf);

impl Drop for SocketGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

pub fn run(sock_path: &Path, lock_path: &Path) -> Result<(), SyncerError> {
    // Acquire the exclusive lock before touching the socket or starting Tokio.
    // `None` means another daemon really is running, so exit cleanly.
    let Some(_lock_file) = acquire_lock(lock_path)? else {
        return Ok(());
    };

    // Drop order is reverse of declaration: the runtime goes first, then the
    // socket is removed, and the lock (declared above) is released last.
    let _socket_guard = SocketGuard(sock_path.to_path_buf());

    // Safe to remove any leftover socket from an earlier crash now that we hold the lock
    let _ = std::fs::remove_file(sock_path);

    let rt = tokio::runtime::Runtime::new()
        .map_err(|e| SyncerError::Daemon(format!("Tokio runtime error: {e}")))?;
    rt.block_on(async_main(sock_path))
}

/// Takes the daemon lock. Returns `Ok(None)` if another process keeps holding it
/// for longer than `LOCK_WAIT`; any other failure is a real error.
fn acquire_lock(lock_path: &Path) -> Result<Option<File>, SyncerError> {
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .mode(0o600)
        .open(lock_path)
        .map_err(|e| {
            SyncerError::Daemon(format!(
                "Failed to open lockfile {}: {e}",
                lock_path.display()
            ))
        })?;

    let deadline = Instant::now() + LOCK_WAIT;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(Some(file)),
            Err(TryLockError::WouldBlock) => {
                if Instant::now() >= deadline {
                    return Ok(None);
                }
                std::thread::sleep(LOCK_POLL);
            }
            Err(TryLockError::Error(e)) => {
                return Err(SyncerError::Daemon(format!(
                    "Failed to lock {}: {e}",
                    lock_path.display()
                )));
            }
        }
    }
}

async fn async_main(sock_path: &Path) -> Result<(), SyncerError> {
    // Register signal handlers before binding, so a visible socket implies
    // that SIGINT/SIGTERM are already handled.
    let mut sigint = signal(SignalKind::interrupt())
        .map_err(|e| SyncerError::Daemon(format!("Failed to register SIGINT handler: {e}")))?;
    let mut sigterm = signal(SignalKind::terminate())
        .map_err(|e| SyncerError::Daemon(format!("Failed to register SIGTERM handler: {e}")))?;

    // UDS listener
    let listener = UnixListener::bind(sock_path)
        .map_err(|e| SyncerError::Daemon(format!("Failed to bind UDS: {e}")))?;
    // Only the owning user may connect
    std::fs::set_permissions(sock_path, std::fs::Permissions::from_mode(0o600))
        .map_err(|e| SyncerError::Daemon(format!("Failed to restrict socket permissions: {e}")))?;

    // Channel for shutdown requests coming from `f5 stop`
    let (shutdown_tx, mut shutdown_rx) = mpsc::channel::<()>(1);
    let (fs_tx, mut fs_rx) = mpsc::channel::<WatchBatch>(256);

    let state = Arc::new(DaemonState {
        runtime: Mutex::new(None),
        watchers: DashMap::new(),
        dbs: DashMap::new(),
        fs_tx,
    });

    // Main daemon loop: CLI commands, filesystem events and shutdown triggers
    // are all raced in one select so no handler can starve another.
    loop {
        tokio::select! {
            // 1. Incoming CLI commands over the Unix Domain Socket
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let shut = shutdown_tx.clone();
                    let state = Arc::clone(&state);
                    tokio::spawn(async move {
                        if let Err(e) = handle_client(stream, state, shut).await {
                            eprintln!("UDS client error: {e}");
                        }
                    });
                }
                Err(e) => {
                    eprintln!("UDS accept error: {e}");
                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                }
            },

            // 2. Filesystem events emitted by watcher threads
            Some(batch) = fs_rx.recv() => {
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    if let Err(e) = process_watch_batch(state, batch).await {
                        eprintln!("Sync batch failed: {e}");
                    }
                });
            }

            // 3. Shutdown triggered by `f5 stop` (with no args) or a signal
            _ = shutdown_rx.recv() => break,
            _ = sigint.recv() => break,
            _ = sigterm.recv() => break,
        }
    }

    shutdown_subsystems(&state).await;
    Ok(())
}

/// Decode a request from a byte slice.
fn decode_request(bytes: &[u8]) -> Result<ControlRequest, String> {
    let mut aligned = AlignedVec::<16>::with_capacity(bytes.len());
    aligned.extend_from_slice(bytes);
    rkyv::from_bytes::<ControlRequest, RkyvError>(&aligned)
        .map_err(|e| format!("Invalid request archive: {e}"))
}

/// A wrapper around `notify::RecommendedWatcher` that filters events and sends them
async fn send_response(
    framed: &mut ControlFramed,
    response: &ControlResponse,
) -> Result<(), BoxError> {
    let bytes = rkyv::to_bytes::<RkyvError>(response)
        .map_err(|e| format!("Failed to serialize response: {e}"))?;
    framed.send(Bytes::copy_from_slice(&bytes)).await?;
    Ok(())
}

/// Responsible for handling filesystem events from the OS watcher thread and sending them to the async runtime.
/// Decides which events to ignore based on the provided ignore patterns and what to do with them.
/// Spawns a background thread that watches the given path and sends events to the returned channel.
/// The caller is responsible for filtering events and handling them appropriately.
async fn handle_client(
    stream: UnixStream,
    state: Arc<DaemonState>,
    shutdown_tx: mpsc::Sender<()>,
) -> Result<(), BoxError> {
    // Length-delimited frames let one connection carry several request/response
    // pairs. Each frame is one serialized `ControlRequest` or `ControlResponse`,
    // limited to MAX_FRAME_LEN bytes.
    let mut framed = Framed::new(stream, codec());

    // Read-Eval-Respond loop
    loop {
        let bytes = match framed.next().await {
            None => break, // client closed the connection
            Some(Ok(bytes)) => bytes,
            Some(Err(e)) => {
                // Oversized or broken framing: tell the client why (best effort), then hang up.
                let _ = send_response(
                    &mut framed,
                    &ControlResponse::Err(format!("Invalid frame: {e}")),
                )
                .await;
                return Err(e.into());
            }
        };

        // A bad payload is the client's mistake: report it and keep the connection usable.
        let req = match decode_request(&bytes) {
            Ok(req) => req,
            Err(msg) => {
                send_response(&mut framed, &ControlResponse::Err(msg)).await?;
                continue;
            }
        };

        let mut should_shutdown = false;

                let response = match req {
            ControlRequest::Init {
                config_path,
                node_type,
            } => {
                let cfg = PathBuf::from(&config_path);
                match resolve_node_role(&cfg, node_type.as_deref()) {
                    Err(msg) => ControlResponse::Err(msg),
                    Ok(role) => {
                        let mut guard = state.runtime.lock().await;
                        if let Some(prev) = guard.take() {
                            prev.handler.abort();
                            let _ = prev.handler.await;
                        }

                        if role == NodeRole::Server {
                            state.watchers.clear();
                            state.dbs.clear();
                        }

                        let cfg_for_task = cfg.clone();
                        let handler = match role {
                            NodeRole::Client => {
                                tokio::spawn(serve_client(cfg_for_task))
                            }
                            NodeRole::Server => {
                                tokio::spawn(build_server(cfg_for_task))
                            }
                        };

                        *guard = Some(ServiceRuntime {
                            role,
                            handler,
                            _config: cfg,
                        });
                        ControlResponse::Ok(format!("Initialized {role} with {config_path}"))
                    }
                }
            }

            ControlRequest::Watch {
                source,
                destination,
                config_path: _,
                debounce_ms,
            } => {
                let active_role = state.runtime.lock().await.as_ref().map(|r| r.role);
                if active_role == Some(NodeRole::Server) {
                    ControlResponse::Err("Server mode only supports `init` and `stop`".into())
                } else {
                    let key = (source.clone(), destination.clone());
                    if state.watchers.contains_key(&key) {
                        ControlResponse::Err(format!("Already watching {source} -> {destination}"))
                    } else {
                        match DirectoryWatcher::spawn(PathBuf::from(&source), Vec::new()) {
                            Ok((watcher, rx)) => {
                                state.watchers.insert(
                                    key,
                                    WatchEntry {
                                        _watcher: watcher,
                                        sync_lock: Arc::new(Mutex::new(())),
                                    },
                                );
                                let tx = state.fs_tx.clone();
                                let src = source.clone();
                                let dst = destination.clone();
                                tokio::task::spawn_blocking(move || {
                                    bridge_watcher_events(
                                        rx,
                                        tx,
                                        src,
                                        dst,
                                        Duration::from_millis(debounce_ms),
                                    );
                                });
                                ControlResponse::Ok(format!("Watching {source} -> {destination}"))
                            }
                            Err(e) => {
                                ControlResponse::Err(format!("Failed to watch {source}: {e}"))
                            }
                        }
                    }
                }
            }
            ControlRequest::Stop {
                source: None,
                destination: None,
            } => {
                shutdown_subsystems(&state).await;
                should_shutdown = true;
                ControlResponse::Ok("Shutting down daemon".into())
            }
            ControlRequest::Stop {
                source,
                destination,
            } => {
                let active_role = state.runtime.lock().await.as_ref().map(|r| r.role);
                if active_role == Some(NodeRole::Server) {
                    ControlResponse::Err("Server mode only supports `init` and `stop`".into())
                } else {
                    let mut removed = 0usize;
                    state.watchers.retain(|(src, dst), _| {
                        let matches = match (source.as_deref(), destination.as_deref()) {
                            (Some(s), Some(d)) => src == s && dst == d,
                            (Some(s), None) => src == s,
                            (None, Some(d)) => dst == d,
                            (None, None) => true,
                        };
                        if matches {
                            removed += 1;
                        }
                        !matches
                    });

                    if removed == 0 {
                        ControlResponse::Err("No matching active watchers found".into())
                    } else {
                        ControlResponse::Ok(format!("Stopped {removed} watcher(s)"))
                    }
                }
            }
        };

        send_response(&mut framed, &response).await?;

        if should_shutdown {
            let _ = shutdown_tx.send(()).await;
            break;
        }
    }

    Ok(())
}

async fn shutdown_subsystems(state: &DaemonState) {
    state.watchers.clear();
    state.dbs.clear();
    if let Some(runtime) = state.runtime.lock().await.take() {
        runtime.handler.abort();
        let _ = runtime.handler.await;
    }
}


/// Processes a batch of file system events.
/// Responsible for computing file deltas, sending them to the destination, and committing changes to the database.
async fn process_watch_batch(
    state: Arc<DaemonState>,
    batch: WatchBatch,
) -> Result<(), SyncerError> {
    // 1. Serialize batches targeting the same (source, destination) pair
    let sync_lock = match state
        .watchers
        .get(&(batch.source.clone(), batch.destination.clone()))
    {
        Some(entry) => Arc::clone(&entry.sync_lock),
        None => return Ok(()), // Watcher was stopped while batch was in flight
    };
    let _guard = sync_lock.lock().await;

    let source_root = PathBuf::from(&batch.source);
    let db = get_or_open_db(&state.dbs, &source_root)?;

    // Expand any newly created directories in case files were written before
    // `inotify` finished registering watches on the new subdirectory.
    let expanded_paths = tokio::task::spawn_blocking(move || expand_batch_paths(batch.paths))
        .await
        .map_err(|e| SyncerError::Daemon(format!("Path expansion panicked: {e}")))?;

    for abs_path in expanded_paths {
        let Ok(rel_path) = abs_path.strip_prefix(&source_root) else {
            continue;
        };
        let rel_str = rel_path.to_string_lossy().into_owned();

        // 2. Compare disk state against historical `FileMetaData` + snapshot in `sled`
        let db_diff = db.clone();
        let abs_clone = abs_path.clone();
        let rel_clone = rel_str.clone();
        let delta =
            tokio::task::spawn_blocking(move || build_file_delta(&db_diff, &abs_clone, &rel_clone))
                .await
                .map_err(|e| SyncerError::Daemon(format!("Diff worker panicked: {e}")))??;

        let Some((req_action, pending_snapshot)) = delta else {
            continue;
        };

        // 3. Serialize `RequestAction` with `rkyv` 0.8 and deliver to `batch.destination`
        let payload = rkyv::to_bytes::<RkyvError>(&req_action)
            .map_err(|e| SyncerError::Daemon(format!("Failed to serialize RequestAction: {e}")))?;
        send_to_destination(&batch.destination, &abs_path, &rel_str, &payload).await?;

        // 4. Commit updated `FileMetaData` and snapshot bytes (or remove keys on delete)
        let db_commit = db.clone();
        tokio::task::spawn_blocking(move || {
            crate::db::commit_snapshot(&db_commit, &rel_str, pending_snapshot)
        })
        .await
        .map_err(|e| SyncerError::Daemon(format!("DB commit panicked: {e}")))??;
    }

    Ok(())
}

fn expand_batch_paths(paths: Vec<PathBuf>) -> Vec<PathBuf> {
    let mut expanded = HashSet::new();
    for path in paths {
        if path.is_dir() {
            for entry in WalkDir::new(&path)
                .into_iter()
                .filter_entry(|e| !e.path().to_string_lossy().contains(".syncer_state"))
                .filter_map(Result::ok)
            {
                if entry.file_type().is_file() {
                    expanded.insert(entry.into_path());
                }
            }
        } else {
            expanded.insert(path);
        }
    }
    expanded.into_iter().collect()
}

/// Delivers serialized `RequestAction` bytes to a peer HTTP endpoint (`POST /load`
/// by default, or an explicit path such as `http://host:port/send`), or mirrors
/// locally when `destination` is a filesystem path.
async fn send_to_destination(
    destination: &str,
    abs_source: &Path,
    rel_path: &str,
    payload: &[u8],
) -> Result<(), SyncerError> {
    if let Some(target) = destination.strip_prefix("http://") {
        return post_rkyv_http(target, payload).await;
    }

    // Local filesystem destination fallback (e.g., `f5 watch /src /dst`)
    let dst_file = Path::new(destination).join(rel_path);
    let src_file = abs_source.to_path_buf();
    tokio::task::spawn_blocking(move || -> Result<(), SyncerError> {
        if src_file.exists() {
            if let Some(parent) = dst_file.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| SyncerError::Daemon(format!("Failed to create dir: {e}")))?;
            }
            std::fs::copy(&src_file, &dst_file)
                .map_err(|e| SyncerError::Daemon(format!("Failed to copy file: {e}")))?;
        } else if dst_file.exists() {
            std::fs::remove_file(&dst_file)
                .map_err(|e| SyncerError::Daemon(format!("Failed to remove file: {e}")))?;
        }
        Ok(())
    })
    .await
    .map_err(|e| SyncerError::Daemon(format!("Local sync task panicked: {e}")))?
}

/// Bridges daemon and peer over HTTP, sending serialized `RequestAction` bytes to the peer's `/load` endpoint.
async fn post_rkyv_http(target: &str, payload: &[u8]) -> Result<(), SyncerError> {
    let (authority, route) = match target.split_once('/') {
        Some((host, path)) if !path.is_empty() => (host, format!("/{path}")),
        Some((host, _)) => (host, "/load".to_string()),
        None => (target, "/load".to_string()),
    };

    let mut stream = TcpStream::connect(authority)
        .await
        .map_err(|e| SyncerError::Daemon(format!("Failed to connect to peer {authority}: {e}")))?;

    let header = format!(
        "POST {route} HTTP/1.1\r\n\
         Host: {authority}\r\n\
         Content-Type: application/octet-stream\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n",
        payload.len()
    );

    stream
        .write_all(header.as_bytes())
        .await
        .map_err(|e| SyncerError::Daemon(format!("Failed to write HTTP header: {e}")))?;
    stream
        .write_all(payload)
        .await
        .map_err(|e| SyncerError::Daemon(format!("Failed to write HTTP payload: {e}")))?;
    stream
        .flush()
        .await
        .map_err(|e| SyncerError::Daemon(format!("Failed to flush HTTP stream: {e}")))?;

    let mut response = Vec::with_capacity(256);
    stream
        .read_to_end(&mut response)
        .await
        .map_err(|e| SyncerError::Daemon(format!("Failed to read HTTP response: {e}")))?;

    let status_line = std::str::from_utf8(&response)
        .ok()
        .and_then(|s| s.lines().next())
        .unwrap_or("<invalid HTTP response>");

    if status_line.starts_with("HTTP/1.1 200")
        || status_line.starts_with("HTTP/1.1 202")
        || status_line.starts_with("HTTP/1.1 204")
    {
        Ok(())
    } else {
        Err(SyncerError::Daemon(format!(
            "Peer {authority}{route} rejected batch: {status_line}"
        )))
    }
}
