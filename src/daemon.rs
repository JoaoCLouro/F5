use crate::cli::{ControlRequest, ControlResponse};
use crate::client::{Action, Changes, RequestAction};
use crate::types::{FileMetaData, SyncerError};
use crate::watcher::DirectoryWatcher;
use bytes::Bytes;
use dashmap::DashMap;
use futures::{SinkExt, StreamExt};
use rkyv::rancor::Error as RkyvError;
use rkyv::util::AlignedVec;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fmt::Write as _;
use std::fs::{File, OpenOptions, TryLockError};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::RecvTimeoutError;
use std::time::{Duration, Instant, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UnixListener, UnixStream};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use walkdir::WalkDir;

/// Client Runtime Handler
struct ClientRuntime {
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
    client_server: Mutex<Option<ClientRuntime>>,
    watchers: DashMap<(String, String), WatchEntry>,
    dbs: DashMap<PathBuf, sled::Db>,
    fs_tx: mpsc::Sender<WatchBatch>,
}

/// Holds serialized `FileMetaData` and raw file bytes to commit after delivery succeeds.
struct PendingSnapshot {
    meta_bytes: Vec<u8>,
    content_bytes: Vec<u8>,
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
        client_server: Mutex::new(None),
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

fn decode_request(bytes: &[u8]) -> Result<ControlRequest, String> {
    let mut aligned = AlignedVec::<16>::with_capacity(bytes.len());
    aligned.extend_from_slice(bytes);
    rkyv::from_bytes::<ControlRequest, RkyvError>(&aligned)
        .map_err(|e| format!("Invalid request archive: {e}"))
}

async fn send_response(
    framed: &mut ControlFramed,
    response: &ControlResponse,
) -> Result<(), BoxError> {
    let bytes = rkyv::to_bytes::<RkyvError>(response)
        .map_err(|e| format!("Failed to serialize response: {e}"))?;
    framed.send(Bytes::copy_from_slice(&bytes)).await?;
    Ok(())
}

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
            ControlRequest::Init { config_path } => {
                let mut guard = state.client_server.lock().await;
                if let Some(prev) = guard.take() {
                    prev.handler.abort();
                    let _ = prev.handler.await;
                }

                let cfg = PathBuf::from(&config_path);
                let cfg_for_task = cfg.clone();
                let handler = tokio::spawn(async move {
                    let _ = &cfg_for_task;
                    // Uncomment once `serve_client(config_path: PathBuf)` is `pub` in `src/client.rs`:
                    // crate::client::serve_client(cfg_for_task).await;
                });

                *guard = Some(ClientRuntime {
                    handler,
                    _config: cfg,
                });
                ControlResponse::Ok(format!("Initialized with {config_path}"))
            }
            ControlRequest::Watch {
                source,
                destination,
                config_path: _,
                debounce_ms,
            } => {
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
                        Err(e) => ControlResponse::Err(format!("Failed to watch {source}: {e}")),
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
    if let Some(runtime) = state.client_server.lock().await.take() {
        runtime.handler.abort();
        let _ = runtime.handler.await;
    }
}

fn bridge_watcher_events(
    rx: std::sync::mpsc::Receiver<notify::Event>,
    tx: mpsc::Sender<WatchBatch>,
    source: String,
    destination: String,
    debounce: Duration,
) {
    while let Ok(first) = rx.recv() {
        let mut paths: HashSet<PathBuf> = first.paths.into_iter().collect();

        if !debounce.is_zero() {
            let deadline = Instant::now() + debounce;
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match rx.recv_timeout(remaining) {
                    Ok(ev) => paths.extend(ev.paths),
                    Err(RecvTimeoutError::Timeout) => break,
                    Err(RecvTimeoutError::Disconnected) => return,
                }
            }
        }

        if paths.is_empty() {
            continue;
        }

        let batch = WatchBatch {
            source: source.clone(),
            destination: destination.clone(),
            paths: paths.into_iter().collect(),
        };
        if tx.blocking_send(batch).is_err() {
            break;
        }
    }
}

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
        tokio::task::spawn_blocking(move || -> Result<(), SyncerError> {
            let snapshots = db_commit
                .open_tree("snapshots")
                .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
            match pending_snapshot {
                Some(snap) => {
                    db_commit
                        .insert(rel_str.as_bytes(), snap.meta_bytes)
                        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
                    snapshots
                        .insert(rel_str.as_bytes(), snap.content_bytes)
                        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
                }
                None => {
                    db_commit
                        .remove(rel_str.as_bytes())
                        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
                    snapshots
                        .remove(rel_str.as_bytes())
                        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
                }
            }
            Ok(())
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

fn get_or_open_db(
    dbs: &DashMap<PathBuf, sled::Db>,
    source_root: &Path,
) -> Result<sled::Db, SyncerError> {
    if let Some(db) = dbs.get(source_root) {
        return Ok(db.clone());
    }
    let db_path = source_root.join(".syncer_state");
    let db = sled::open(&db_path).map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
    dbs.insert(source_root.to_path_buf(), db.clone());
    Ok(db)
}

fn compute_hash(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

fn build_file_delta(
    db: &sled::Db,
    abs_path: &Path,
    rel_path: &str,
) -> Result<Option<(RequestAction, Option<PendingSnapshot>)>, SyncerError> {
    let snapshots = db
        .open_tree("snapshots")
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;

    let prev_meta = load_historical_meta(db, rel_path)?;

    // Deletion path: file removed from disk
    if !abs_path.exists() {
        let Some(_) = prev_meta else {
            return Ok(None);
        };

        let old_text = snapshots
            .get(rel_path.as_bytes())
            .map_err(|e| SyncerError::DatabaseError(e.to_string()))?
            .map(|ivec| String::from_utf8_lossy(&ivec).into_owned())
            .unwrap_or_default();

        let actions = diff_lines(&old_text, "");
        return Ok(Some((
            RequestAction {
                path: rel_path.to_string(),
                actions,
            },
            None,
        )));
    }

    let fs_meta = std::fs::metadata(abs_path)
        .map_err(|e| SyncerError::Daemon(format!("Failed to stat {}: {e}", abs_path.display())))?;

    if fs_meta.is_dir() {
        return Ok(None);
    }

    let size = fs_meta.len();
    let modified_time = fs_meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);

    // Fast-path: size and mtime match `FileMetaData` in `sled`
    if let Some(ref prev) = prev_meta {
        if prev.size == size && prev.modified_time == modified_time {
            return Ok(None);
        }
    }

    let content_bytes = std::fs::read(abs_path)
        .map_err(|e| SyncerError::Daemon(format!("Failed to read {}: {e}", abs_path.display())))?;
    let hash = compute_hash(&content_bytes);

    let next_meta = FileMetaData {
        relative_path: rel_path.to_string(),
        size,
        modified_time,
        hash: hash.clone(),
    };
    let meta_bytes = rkyv::to_bytes::<RkyvError>(&next_meta)
        .map_err(|e| SyncerError::Daemon(format!("Failed to serialize FileMetaData: {e}")))?
        .to_vec();

    // Content-unchanged path (e.g., `touch` changed mtime only): refresh metadata
    if let Some(ref prev) = prev_meta {
        if prev.hash == hash {
            db.insert(rel_path.as_bytes(), meta_bytes)
                .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
            return Ok(None);
        }
    }

    let old_text = snapshots
        .get(rel_path.as_bytes())
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?
        .map(|ivec| String::from_utf8_lossy(&ivec).into_owned())
        .unwrap_or_default();
    let new_text = String::from_utf8_lossy(&content_bytes);

    let actions = diff_lines(&old_text, &new_text);
    if actions.is_empty() {
        return Ok(None);
    }

    Ok(Some((
        RequestAction {
            path: rel_path.to_string(),
            actions,
        },
        Some(PendingSnapshot {
            meta_bytes,
            content_bytes,
        }),
    )))
}

fn load_historical_meta(
    db: &sled::Db,
    rel_path: &str,
) -> Result<Option<FileMetaData>, SyncerError> {
    let Some(raw) = db
        .get(rel_path.as_bytes())
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?
    else {
        return Ok(None);
    };

    let mut aligned = AlignedVec::<16>::with_capacity(raw.len());
    aligned.extend_from_slice(&raw);
    let meta = rkyv::from_bytes::<FileMetaData, RkyvError>(&aligned)
        .map_err(|e| SyncerError::DatabaseError(format!("Corrupt FileMetaData archive: {e}")))?;
    Ok(Some(meta))
}

fn diff_lines(old_text: &str, new_text: &str) -> Vec<Changes> {
    let old_lines: Vec<&str> = if old_text.is_empty() {
        Vec::new()
    } else {
        old_text.lines().collect()
    };
    let new_lines: Vec<&str> = if new_text.is_empty() {
        Vec::new()
    } else {
        new_text.lines().collect()
    };

    let max_len = old_lines.len().max(new_lines.len());
    let mut actions = Vec::new();

    for idx in 0..max_len {
        let Ok(line) = u16::try_from(idx) else {
            break;
        };
        match (old_lines.get(idx), new_lines.get(idx)) {
            (Some(&o), Some(&n)) if o != n => actions.push(Changes {
                line,
                content: n.to_string(),
                action: Action::Replace,
            }),
            (None, Some(&n)) => actions.push(Changes {
                line,
                content: n.to_string(),
                action: Action::Insert,
            }),
            (Some(_), None) => actions.push(Changes {
                line,
                content: String::new(),
                action: Action::Remove,
            }),
            _ => {}
        }
    }

    actions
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

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn compute_hash_produces_expected_sha256_hex() {
        assert_eq!(
            compute_hash(b"hello"),
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
    }

    #[test]
    fn diff_lines_covers_insert_replace_remove_and_noop() {
        // Initial file insertion
        let inserted = diff_lines("", "first\nsecond\n");
        assert_eq!(inserted.len(), 2);
        assert_eq!(inserted[0].line, 0);
        assert_eq!(inserted[0].content, "first");
        assert!(matches!(inserted[0].action, Action::Insert));
        assert_eq!(inserted[1].line, 1);
        assert_eq!(inserted[1].content, "second");
        assert!(matches!(inserted[1].action, Action::Insert));

        // Identical content produces no delta
        assert!(diff_lines("first\nsecond\n", "first\nsecond\n").is_empty());

        // Line replacement + trailing line removal
        let edited = diff_lines("first\nsecond\nthird\n", "first\nupdated\n");
        assert_eq!(edited.len(), 2);
        assert_eq!(edited[0].line, 1);
        assert_eq!(edited[0].content, "updated");
        assert!(matches!(edited[0].action, Action::Replace));
        assert_eq!(edited[1].line, 2);
        assert!(matches!(edited[1].action, Action::Remove));
    }

    #[test]
    fn build_file_delta_tracks_lifecycle_in_sled() {
        let dir = tempdir().unwrap();
        let db = sled::open(dir.path().join(".syncer_state")).unwrap();
        let snapshots = db.open_tree("snapshots").unwrap();
        let file = dir.path().join("notes.txt");

        // 1. Untracked deletion is a no-op
        assert!(build_file_delta(&db, &file, "notes.txt").unwrap().is_none());

        // 2. Initial creation produces Insert actions + PendingSnapshot
        std::fs::write(&file, "alpha\nbeta\n").unwrap();
        let (req, snap) = build_file_delta(&db, &file, "notes.txt")
            .unwrap()
            .expect("expected delta for newly created file");
        let snap = snap.expect("expected snapshot for existing file");
        assert_eq!(req.path, "notes.txt");
        assert_eq!(req.actions.len(), 2);

        // Commit snapshot (simulating successful delivery)
        db.insert(b"notes.txt", snap.meta_bytes).unwrap();
        snapshots.insert(b"notes.txt", snap.content_bytes).unwrap();

        // 3. Unmodified file hits fast-path and returns None
        assert!(build_file_delta(&db, &file, "notes.txt").unwrap().is_none());

        // 4. Editing line 2 emits a single Replace action
        std::fs::write(&file, "alpha\ngamma\n").unwrap();
        let (req, snap) = build_file_delta(&db, &file, "notes.txt")
            .unwrap()
            .expect("expected delta for edited file");
        let snap = snap.expect("expected updated snapshot");
        assert_eq!(req.actions.len(), 1);
        assert_eq!(req.actions[0].line, 1);
        assert_eq!(req.actions[0].content, "gamma");
        assert!(matches!(req.actions[0].action, Action::Replace));

        db.insert(b"notes.txt", snap.meta_bytes).unwrap();
        snapshots.insert(b"notes.txt", snap.content_bytes).unwrap();

        // 5. Deleting the file emits Remove actions and `None` snapshot
        std::fs::remove_file(&file).unwrap();
        let (req, snap) = build_file_delta(&db, &file, "notes.txt")
            .unwrap()
            .expect("expected delta for deleted file");
        assert!(snap.is_none());
        assert_eq!(req.actions.len(), 2);
        assert!(
            req.actions
                .iter()
                .all(|c| matches!(c.action, Action::Remove))
        );
    }
}
