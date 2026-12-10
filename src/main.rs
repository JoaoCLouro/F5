use bytes::Bytes;
use file_syncer::{
    cli::{self, ControlRequest, ControlResponse},
    daemon,
    types::{Command, SyncerError},
};
use futures::{SinkExt, StreamExt};
use rkyv::{AlignedVec, Deserialize, Infallible};
use std::env;
use std::io::ErrorKind;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{ExitCode, Stdio};
use std::time::{Duration, Instant};
use tokio::net::UnixStream as TokioUnixStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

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
    let (sock_path, lock_path) = runtime_paths();

    // 1. Check F5_DAEMON *before* clap parses CLI args (the spawned daemon receives no subcommand)
    if env::var_os("F5_DAEMON").is_some() {
        return daemon::run(&sock_path, &lock_path)
            .map_err(|e| SyncerError::Daemon(format!("Daemon runtime error: {e}")));
    }

    // 2. Normal CLI invocation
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

    match send_cli_request(stream, &request)
        .map_err(|e| SyncerError::Communication(format!("Failed to communicate with daemon: {e}")))?
    {
        ControlResponse::Ok(msg) => {
            println!("{msg}");
            Ok(())
        }
        ControlResponse::Err(err_msg) => Err(SyncerError::Communication(err_msg)),
    }
}

fn runtime_paths() -> (PathBuf, PathBuf) {
    let base_dir = env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(env::temp_dir);

    (
        base_dir.join("file-syncer.sock"),
        base_dir.join("file-syncer.lock"),
    )
}

/// Spawns the detached daemon process and polls until `sock_path` accepts connections.
/// Exclusivity is enforced inside `daemon::run` via `lock_path`.
fn ensure_daemon_is_running(sock_path: &Path) -> Result<StdUnixStream, SyncerError> {
    let exe = env::current_exe()?;
    std::process::Command::new(exe)
        .env("F5_DAEMON", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()?;

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match StdUnixStream::connect(sock_path) {
            Ok(stream) => return Ok(stream),
            Err(_) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(15));
            }
            Err(e) => return Err(e.into()),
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
        let mut framed = Framed::new(stream, LengthDelimitedCodec::new());

        // 1. Serialize with rkyv 0.7
        let encoded = rkyv::to_bytes::<_, 256>(req)
            .map_err(|e| format!("Failed to serialize request: {e}"))?;
        framed.send(Bytes::copy_from_slice(&encoded)).await?;

        // 2. Read frame into an AlignedVec before deserializing
        let reply_bytes = framed
            .next()
            .await
            .ok_or("Daemon closed UDS connection before replying")??;

        let mut aligned = AlignedVec::with_capacity(reply_bytes.len());
        aligned.extend_from_slice(&reply_bytes);

        // Requires `features = ["validation"]` on `rkyv` in Cargo.toml:
        let archived = rkyv::check_archived_root::<ControlResponse>(&aligned)
            .map_err(|e| format!("Invalid response archive: {e}"))?;
        let response: ControlResponse = archived.deserialize(&mut Infallible)?;

        Ok(response)
    })
}