use crate::cli::{ControlRequest, ControlResponse};
use crate::types::SyncerError;
use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use rkyv::{AlignedVec, Deserialize, Infallible};
use std::fs::{File, OpenOptions, TryLockError};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::net::{UnixListener, UnixStream};
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::mpsc;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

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
    // Only the owning user may connect (defense in depth; the parent dir is private too)
    std::fs::set_permissions(sock_path, std::fs::Permissions::from_mode(0o600))
        .map_err(|e| SyncerError::Daemon(format!("Failed to restrict socket permissions: {e}")))?;

    // Channel for shutdown requests coming from `syncer stop`
    let (shutdown_tx, mut shutdown_rx) = mpsc::channel::<()>(1);
    // Channel where OS `notify` watcher threads will push raw filesystem events.
    // The sender is kept alive here until real watchers are wired up.
    let (_fs_tx, mut fs_rx) = mpsc::channel::<String>(256);

    // Main daemon loop: CLI commands, filesystem events and shutdown triggers
    // are all raced in one select so no handler can starve another.
    loop {
        tokio::select! {
            // 1. Incoming CLI commands over the Unix Domain Socket
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let shut = shutdown_tx.clone();
                    tokio::spawn(async move {
                        if let Err(e) = handle_client(stream, shut).await {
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
            Some(raw_event) = fs_rx.recv() => {
                // TODO: debounce -> diff against snapshot DB -> send update to server/destination.
                // Must not panic: that would take the whole daemon down.
                eprintln!("Ignoring filesystem event (pipeline not implemented yet): {raw_event}");
            }

            // 3. Shutdown triggered by `syncer stop` (with no args) or a signal
            _ = shutdown_rx.recv() => break,
            _ = sigint.recv() => break,
            _ = sigterm.recv() => break,
        }
    }

    Ok(())
}

fn decode_request(bytes: &[u8]) -> Result<ControlRequest, String> {
    // rkyv needs aligned memory to validate and deserialize
    let mut aligned = AlignedVec::with_capacity(bytes.len());
    aligned.extend_from_slice(bytes);
    let archived = rkyv::check_archived_root::<ControlRequest>(&aligned)
        .map_err(|e| format!("Invalid request archive: {e}"))?;
    let req: ControlRequest = archived
        .deserialize(&mut Infallible)
        .map_err(|e| format!("Failed to deserialize request: {e}"))?;
    Ok(req)
}

async fn send_response(
    framed: &mut ControlFramed,
    response: &ControlResponse,
) -> Result<(), BoxError> {
    // The 256 is rkyv's serializer scratch size, not a limit on the output.
    let bytes = rkyv::to_bytes::<_, 256>(response)
        .map_err(|e| format!("Failed to serialize response: {e}"))?;
    framed.send(Bytes::copy_from_slice(&bytes)).await?;
    Ok(())
}

async fn handle_client(
    stream: UnixStream,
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

        // Match the request and perform the corresponding action, returning a `ControlResponse`.
        // Specific actions should spawn threads or tasks (or await async work) so this
        // loop stays responsive to incoming requests.
        let response = match req {
            ControlRequest::Init { config_path } => {
                // Load config_path and initialize network/sync state
                ControlResponse::Ok(format!("Initialized with {config_path}"))
            }
            ControlRequest::Watch {
                source,
                destination,
                debounce_ms,
                ..
            } => {
                let _ = debounce_ms;
                // Spawn watcher thread for `source` -> `destination`
                ControlResponse::Ok(format!("Watching {source} -> {destination}"))
            }
            ControlRequest::Stop {
                source: None,
                destination: None,
            } => {
                should_shutdown = true;
                ControlResponse::Ok("Shutting down daemon".into())
            }
            ControlRequest::Stop {
                source,
                destination,
            } => {
                // Stop matching watcher(s) without shutting down the daemon
                ControlResponse::Ok(format!("Stopped watcher ({source:?} -> {destination:?})"))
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