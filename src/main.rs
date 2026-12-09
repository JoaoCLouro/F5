use file_syncer::{
    cli, client_config, executor, index, planner, server, state,
    types::{Command, SyncerError},
    watcher::DirectoryWatcher,
};

use std::io;

fn main() {
    let cli_command = cli::parse_args();

    todo!("Introduce logic to start server or start client at request");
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
