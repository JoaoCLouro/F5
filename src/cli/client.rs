use crate::error::SyncerError;
use crate::protocol::ipc::{ControlRequest, ControlResponse, codec};
use crate::protocol::{decode_rkyv, encode_rkyv};
use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use std::env;
use std::fs::DirBuilder;
use std::io::ErrorKind;
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};
use tokio::net::UnixStream as TokioUnixStream;
use tokio_util::codec::Framed;

/// Must exceed the daemon's lock grace period (see `daemon::lock::LOCK_WAIT`) so a
/// daemon started while its predecessor is still shutting down can take over in time.
const DAEMON_STARTUP_TIMEOUT: Duration = Duration::from_secs(3);

/// Where the control socket and lockfile live.
///
/// Prefers `$XDG_RUNTIME_DIR` (private to the user by specification). Otherwise falls
/// back to a per-user directory under the temp dir, created with mode 0700 and verified,
/// so other local users can neither connect to the daemon nor plant files in its place.
pub fn runtime_paths() -> Result<(PathBuf, PathBuf), SyncerError> {
    let base_dir = match env::var_os("XDG_RUNTIME_DIR") {
        Some(dir) if !dir.is_empty() => PathBuf::from(dir),
        _ => private_fallback_dir()?,
    };

    Ok((base_dir.join("f5.sock"), base_dir.join("f5.lock")))
}

fn private_fallback_dir() -> Result<PathBuf, SyncerError> {
    // SAFETY: geteuid has no preconditions and cannot fail.
    let uid = unsafe { libc::geteuid() };
    let dir = env::temp_dir().join(format!("f5-{uid}"));

    match DirBuilder::new().mode(0o700).create(&dir) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
        Err(e) => {
            return Err(SyncerError::Daemon(format!(
                "Failed to create runtime dir {}: {e}",
                dir.display()
            )));
        }
    }

    // symlink_metadata: a symlink planted by someone else must not pass as our directory
    let meta = std::fs::symlink_metadata(&dir).map_err(|e| {
        SyncerError::Daemon(format!(
            "Failed to inspect runtime dir {}: {e}",
            dir.display()
        ))
    })?;
    if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(SyncerError::Daemon(format!(
            "Refusing to use {}: it must be a real directory owned by you with mode 0700",
            dir.display()
        )));
    }

    Ok(dir)
}

/// Connects to an already-running daemon or spawns a detached one when absent.
pub fn connect_or_spawn_daemon(
    sock_path: &Path,
    is_stop_command: bool,
) -> Result<Option<StdUnixStream>, SyncerError> {
    match StdUnixStream::connect(sock_path) {
        Ok(s) => Ok(Some(s)),
        Err(e)
            if is_stop_command
                && matches!(e.kind(), ErrorKind::NotFound | ErrorKind::ConnectionRefused) =>
        {
            Ok(None)
        }
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::ConnectionRefused) => {
            ensure_daemon_is_running(sock_path).map(Some)
        }
        Err(e) => Err(e.into()),
    }
}

/// Spawns the detached daemon process and polls until `sock_path` accepts connections.
/// Exclusivity is enforced inside `daemon::run` via the lockfile.
fn ensure_daemon_is_running(sock_path: &Path) -> Result<StdUnixStream, SyncerError> {
    let exe = env::current_exe()?;
    let mut child = std::process::Command::new(exe)
        .env("F5_DAEMON", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()?;

    let deadline = Instant::now() + DAEMON_STARTUP_TIMEOUT;
    loop {
        match StdUnixStream::connect(sock_path) {
            Ok(stream) => return Ok(stream),
            Err(_) if Instant::now() < deadline => {
                if let Some(status) = child.try_wait()? {
                    if !status.success() {
                        return Err(SyncerError::Daemon(format!(
                            "Daemon exited prematurely with {status}"
                        )));
                    }
                }
                std::thread::sleep(Duration::from_millis(15));
            }
            Err(e) => {
                return Err(SyncerError::Daemon(format!(
                    "Timed out after {}s waiting for the daemon at {}: {e}",
                    DAEMON_STARTUP_TIMEOUT.as_secs(),
                    sock_path.display()
                )));
            }
        }
    }
}

pub fn send_cli_request(
    std_stream: StdUnixStream,
    req: &ControlRequest,
) -> Result<ControlResponse, Box<dyn std::error::Error>> {
    std_stream.set_nonblocking(true)?;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()?;

    rt.block_on(async move {
        let stream = TokioUnixStream::from_std(std_stream)?;
        let mut framed = Framed::new(stream, codec());

        let encoded = encode_rkyv(req).map_err(|e| format!("Failed to serialize request: {e}"))?;
        framed.send(Bytes::copy_from_slice(&encoded)).await?;

        let reply_bytes = framed
            .next()
            .await
            .ok_or("Daemon closed UDS connection before replying")??;

        let response = decode_rkyv::<ControlResponse>(&reply_bytes)
            .map_err(|e| format!("Invalid response archive: {e}"))?;

        Ok(response)
    })
}
