use crate::cli::{ControlRequest, ControlResponse};
use crate::types::SyncerError;
use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use rkyv::{AlignedVec, Deserialize, Infallible};
use std::fs::File;
use std::path::Path;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

pub fn run(sock_path: &Path, lock_path: &Path) -> Result<(), SyncerError> {
    // 1. Acquire exclusive lock before touching the socket or starting Tokio
    let lock_file = File::create(lock_path)
        .map_err(|e| SyncerError::ValidationError(format!("Failed to open lockfile: {e}")))?;

    if lock_file.try_lock().is_err() {
        // Another racing daemon already holds the lock; exit cleanly
        return Ok(());
    }

    // Safe to remove any leftover socket from an earlier crash now that we hold the lock
    let _ = std::fs::remove_file(sock_path);

    // 2. Initialize the Tokio runtime (always AFTER daemonizing/forking)
    let rt = tokio::runtime::Runtime::new()
        .map_err(|e| SyncerError::ValidationError(format!("Tokio runtime error: {e}")))?;

    let result = rt.block_on(async_main(sock_path));

    // 3. Clean up socket on graceful exit and release lock
    let _ = std::fs::remove_file(sock_path);
    drop(lock_file);

    result
}

async fn async_main(sock_path: &Path) -> Result<(), SyncerError> {
    let listener = UnixListener::bind(sock_path)
        .map_err(|e| SyncerError::ValidationError(format!("Failed to bind UDS: {e}")))?;

    let (shutdown_tx, mut shutdown_rx) = mpsc::channel::<()>(1);

    // Channel where OS `notify` watcher threads will push raw filesystem events
    let (_fs_tx, mut fs_rx) = mpsc::channel::<String>(256);

    loop {
        tokio::select! {
            // 1. Incoming CLI commands over the Unix Domain Socket
            Ok((stream, _)) = listener.accept() => {
                let shut = shutdown_tx.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_client(stream, shut).await {
                        eprintln!("UDS client error: {e}");
                    }
                });
            }

            // 2. Filesystem events emitted by watcher threads
            Some(_raw_event) = fs_rx.recv() => {
                // Debounce -> diff against snapshot DB -> send update to server/destination
            }

            // 3. Shutdown triggered by `syncer stop` (with no args) or Ctrl+C
            _ = shutdown_rx.recv() => break,
            _ = tokio::signal::ctrl_c() => break,
        }
    }

    Ok(())
}

async fn handle_client(
    stream: UnixStream,
    shutdown_tx: mpsc::Sender<()>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut framed = Framed::new(stream, LengthDelimitedCodec::new());

    while let Some(frame) = framed.next().await {
        let bytes = frame?;

        let mut aligned = AlignedVec::with_capacity(bytes.len());
        aligned.extend_from_slice(&bytes);
        let archived = rkyv::check_archived_root::<ControlRequest>(&aligned)
            .map_err(|e| format!("Invalid request archive: {e}"))?;
        let req: ControlRequest = archived.deserialize(&mut Infallible)?;

        let mut should_shutdown = false;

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

        let reply_bytes = rkyv::to_bytes::<_, 256>(&response)
            .map_err(|e| format!("Failed to serialize response: {e}"))?;
        framed.send(Bytes::copy_from_slice(&reply_bytes)).await?;

        if should_shutdown {
            let _ = shutdown_tx.send(()).await;
            break;
        }
    }

    Ok(())
}
