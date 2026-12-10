use file_syncer::{
    cli, client_config, executor, index, planner, server, state,
    types::{Command, SyncerError},
    watcher::DirectoryWatcher,
};

use std::os::unix::net::UnixStream as StdUnixStream;
use std::{
    env, io,
    path::{Path, PathBuf},
};

fn main() {
    let cli_command = cli::parse_args();
    let (sock_path, lock_path) = runtime_paths();

    match StdUnixStream::connect(&sock_path) {
        // Daemon is already active: send the CLI request over UDS and exit
        Ok(stream) => run_client(stream, cli_command),
        // No daemon listening: acquire lock_path, detach daemon, then connect
        Err(_) => bootstrap_daemon_and_run(&sock_path, &lock_path, cli_command),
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

fn bootstrap_daemon_and_run(sock_path: &Path, lock_path: &Path, cli_cmd: Cli) -> io::Result<()> {
    unimplemented!("Call `ensure_daemon_is_running` and then `run_daemon_runtime`");
}

/// Validates and ensures the daemon is already running
/// If not running previously it will be after
fn ensure_daemon_is_running(sock_path: &Path, lock_path: &Path) -> io::Result<()> {
    unimplemented!(
        "Probe for the daemon,
        Ensure it can be aquired dropping the lock and creating a new one,
        Bind the UnixListener to the `sock_path`
        Return a status"
    );
}

///
fn run_daemon_runtime(sock_path: &Path, _lock_guard: File) -> io::Result<()> {
    unimplemented!(
        "Create a new tokio runtime,
        create a new UnixListener and mpsc to communicate over it,
        create a minimal runtime loop:
            - Should spawn a watcher;
            - Should await a received request;
            - Should handle the received request;"
    );
}

fn send_cli_request(_stream: &mut UnixStream, _cmd: Cli) -> io::Result<()> {
    unimplemented!("Should fead the stream with the new cmd requested");
}
