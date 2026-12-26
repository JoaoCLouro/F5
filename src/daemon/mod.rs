pub mod control;
pub mod lock;
pub mod pipeline;

use crate::config::NodeRole;
use crate::error::SyncerError;
use crate::net::client::session::ClientSession;
use crate::sync::watcher::{DirectoryWatcher, WatchBatch};
use dashmap::DashMap;
use lock::{SocketGuard, acquire_lock};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UnixListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Mutex, RwLock, mpsc};
use tokio::task::JoinHandle;

pub use crate::protocol::ipc::{MAX_FRAME_LEN, codec};

/// Pause after a failed `accept()` so a persistent error cannot spin the loop.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

pub(crate) struct ServiceRuntime {
    pub(crate) role: NodeRole,
    pub(crate) handler: JoinHandle<()>,
    pub(crate) _config: PathBuf,
}

pub(crate) struct WatchEntry {
    pub(crate) _watcher: DirectoryWatcher,
    pub(crate) sync_lock: Arc<Mutex<()>>,
}

pub(crate) struct DaemonState {
    pub(crate) runtime: Mutex<Option<ServiceRuntime>>,
    pub(crate) session: Arc<RwLock<Option<ClientSession>>>,
    pub(crate) watchers: DashMap<(String, String), WatchEntry>,
    pub(crate) dbs: Arc<DashMap<PathBuf, sled::Db>>,
    pub(crate) fs_tx: mpsc::Sender<WatchBatch>,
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

async fn async_main(sock_path: &Path) -> Result<(), SyncerError> {
    let mut sigint = signal(SignalKind::interrupt())
        .map_err(|e| SyncerError::Daemon(format!("Failed to register SIGINT handler: {e}")))?;
    let mut sigterm = signal(SignalKind::terminate())
        .map_err(|e| SyncerError::Daemon(format!("Failed to register SIGTERM handler: {e}")))?;

    let listener = UnixListener::bind(sock_path)
        .map_err(|e| SyncerError::Daemon(format!("Failed to bind UDS: {e}")))?;
    std::fs::set_permissions(sock_path, std::fs::Permissions::from_mode(0o600))
        .map_err(|e| SyncerError::Daemon(format!("Failed to restrict socket permissions: {e}")))?;

    let (shutdown_tx, mut shutdown_rx) = mpsc::channel::<()>(1);
    let (fs_tx, mut fs_rx) = mpsc::channel::<WatchBatch>(256);

    let state = Arc::new(DaemonState {
        runtime: Mutex::new(None),
        session: Arc::new(RwLock::new(None)),
        watchers: DashMap::new(),
        dbs: Arc::new(DashMap::new()),
        fs_tx,
    });

    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let shut = shutdown_tx.clone();
                    let state = Arc::clone(&state);
                    tokio::spawn(async move {
                        if let Err(e) = control::handle_client(stream, state, shut).await {
                            eprintln!("UDS client error: {e}");
                        }
                    });
                }
                Err(e) => {
                    eprintln!("UDS accept error: {e}");
                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                }
            },

            Some(batch) = fs_rx.recv() => {
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    if let Err(e) = pipeline::process_watch_batch(state, batch).await {
                        eprintln!("Sync batch failed: {e}");
                    }
                });
            }

            _ = shutdown_rx.recv() => break,
            _ = sigint.recv() => break,
            _ = sigterm.recv() => break,
        }
    }

    shutdown_subsystems(&state).await;
    Ok(())
}

pub(crate) async fn shutdown_subsystems(state: &DaemonState) {
    state.watchers.clear();
    state.dbs.clear();
    *state.session.write().await = None;
    if let Some(runtime) = state.runtime.lock().await.take() {
        runtime.handler.abort();
        let _ = runtime.handler.await;
    }
}
