use f5::{
    cli::{self, Command, client},
    daemon,
    error::SyncerError,
    protocol::ipc::ControlResponse,
};
use std::env;
use std::process::ExitCode;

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
    let (sock_path, lock_path) = client::runtime_paths()?;

    // Check F5_DAEMON running indicator before clap parses CLI args (the spawned daemon receives no subcommand)
    if env::var_os("F5_DAEMON").is_some() {
        return daemon::run(&sock_path, &lock_path);
    }

    let cli_command = cli::parse_args()?;
    let is_stop_command = matches!(cli_command, Command::Stop { .. });
    let Some(request) = cli::into_control_request(cli_command)? else {
        return Ok(());
    };

    let Some(stream) = client::connect_or_spawn_daemon(&sock_path, is_stop_command)? else {
        println!("Daemon is not running.");
        return Ok(());
    };

    match client::send_cli_request(stream, &request).map_err(|e| {
        SyncerError::Communication(format!("Failed to communicate with daemon: {e}"))
    })? {
        ControlResponse::Ok(msg) => {
            println!("{msg}");
            Ok(())
        }
        ControlResponse::Err(err_msg) => Err(SyncerError::Communication(err_msg)),
    }
}
