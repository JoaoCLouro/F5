use bytes::Bytes;
use f5::{
    cli::{self, ControlRequest, ControlResponse},
    daemon,
    types::{Command, SyncerError},
};
use futures::{SinkExt, StreamExt};
use rkyv::{AlignedVec, Deserialize, Infallible};
use std::env;
use std::fs::DirBuilder;
use std::io::ErrorKind;
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{ExitCode, Stdio};
use std::time::{Duration, Instant};
use tokio::net::UnixStream as TokioUnixStream;
use tokio_util::codec::Framed;

/// Must exceed the daemon's lock grace period (see `daemon::LOCK_WAIT`) so a
/// daemon started while its predecessor is still shutting down can take over in time.
const DAEMON_STARTUP_TIMEOUT: Duration = Duration::from_secs(3);

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), SyncerError> {
    let (sock_path, lock_path) = runtime_paths()?;

    // Check SERVICE_FILE before clap parses CLI args (the spawned daemon receives no subcommand)
    if env::var_os("SERVICE_FILE").is_some() {
        return daemon::run(&sock_path, &lock_path);
    }

    // CLI invocation
    let cli_command = cli::parse_args()?;
    let is_stop_command = matches!(cli_command, Command::Stop { .. });
    let Some(request) = cli::into_control_request(cli_command)? else {
        return Ok(());
    };

    let stream = match StdUnixStream::connect(&sock_path) {
        Ok(s) => s,
        Err(e)
            if is_stop_command
                && matches!(e.kind(), ErrorKind::NotFound | ErrorKind::ConnectionRefused) =>
        {
            println!("Daemon is not running.");
            return Ok(());
        }
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::ConnectionRefused) => {
            ensure_daemon_is_running(&sock_path)?
        }
        Err(e) => return Err(e.into()),
    };

    match send_cli_request(stream, &request).map_err(|e| {
        SyncerError::Communication(format!("Failed to communicate with daemon: {e}"))
    })? {
        ControlResponse::Ok(msg) => {
            println!("{msg}");
            Ok(())
        }
        ControlResponse::Err(err_msg) => Err(SyncerError::Communication(err_msg)),
    }
}

/// Where the control socket and lockfile live.
///
/// Prefers `$XDG_RUNTIME_DIR` (private to the user by specification). Otherwise falls
/// back to a per-user directory under the temp dir, created with mode 0700 and verified,
/// so other local users can neither connect to the daemon nor plant files in its place.
fn runtime_paths() -> Result<(PathBuf, PathBuf), SyncerError> {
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

/// Spawns the detached daemon process and polls until `sock_path` accepts connections.
/// Exclusivity is enforced inside `daemon::run` via the lockfile.
fn ensure_daemon_is_running(sock_path: &Path) -> Result<StdUnixStream, SyncerError> {
    let exe = env::current_exe()?;
    std::process::Command::new(exe)
        .env(
            "SERVICE_FILE",
            format!("{:?}/.config/systemd/user/f5.service", env::var_os("HOME")),
        )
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

fn send_cli_request(
    std_stream: StdUnixStream,
    req: &ControlRequest,
) -> Result<ControlResponse, Box<dyn std::error::Error>> {
    std_stream.set_nonblocking(true)?;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()?;

    rt.block_on(async move {
        let stream = TokioUnixStream::from_std(std_stream)?;
        // Same codec (and frame limit) as the daemon
        let mut framed = Framed::new(stream, daemon::codec());

        // Serialize with rkyv 0.7
        let encoded = rkyv::to_bytes::<_, 256>(req)
            .map_err(|e| format!("Failed to serialize request: {e}"))?;
        framed.send(Bytes::copy_from_slice(&encoded)).await?;

        // Read frame into an AlignedVec before deserializing
        // Required because rkyv requires aligned memory for deserialization
        let reply_bytes = framed
            .next()
            .await
            .ok_or("Daemon closed UDS connection before replying")??;

        let mut aligned = AlignedVec::with_capacity(reply_bytes.len());
        aligned.extend_from_slice(&reply_bytes);

        let archived = rkyv::check_archived_root::<ControlResponse>(&aligned)
            .map_err(|e| format!("Invalid response archive: {e}"))?;
        let response: ControlResponse = archived.deserialize(&mut Infallible)?;

        Ok(response)
    })
}
