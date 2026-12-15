use crate::types::{Command, SyncerError};
use clap::Parser;
use rkyv::{Archive, Deserialize, Serialize};
use std::path::Path;

#[derive(Parser)]
#[command(name = "syncer")]
#[command(about = "A local bidirectional file synchronization engine", long_about = None)]
struct Cli {
    #[command(subcommand)]
    event: Command,
}

/// Wire protocol sent from the CLI to the background daemon over UDS.
#[derive(Debug, Archive, Serialize, Deserialize)]
pub enum ControlRequest {
    Init {
        config_path: String,
        node_type: Option<String>,
    },
    Watch {
        source: String,
        destination: String,
        config_path: String,
        debounce_ms: u64,
    },
    Stop {
        source: Option<String>,
        destination: Option<String>,
    },
}

#[derive(Debug, Archive, Serialize, Deserialize)]
pub enum ControlResponse {
    Ok(String),
    Err(String),
}

pub fn parse_args() -> Result<Command, SyncerError> {
    let cli = Cli::parse();

    match &cli.event {
        Command::Init {
            config_path,
            verbose,
            dry_run,
        } => {
            if *verbose {
                println!("Initializing daemon with config: {config_path}");
            }
            if *dry_run {
                println!("[DRY RUN MODE ENABLED]");
            }
        }

        Command::Watch {
            source,
            destination,
            verbose,
            dry_run,
            ..
        } => {
            if *verbose {
                println!("Starting watcher...\nSource: {source}\nDestination: {destination}");
            }
            if *dry_run {
                println!("[DRY RUN MODE ENABLED]");
            }
            if !Path::new(source).exists() {
                return Err(SyncerError::ValidationError(format!(
                    "Source path does not exist: {source}"
                )));
            }
            // Only enforce local existence if destination is a filesystem path rather than a URL
            if !destination.contains("://") && !Path::new(destination).exists() {
                return Err(SyncerError::ValidationError(format!(
                    "Destination path does not exist: {destination}"
                )));
            }
        }

        Command::Stop { .. } => {}
    }

    Ok(cli.event)
}

/// Converts a parsed CLI `Command` into a UDS `ControlRequest`.
/// Returns `Ok(None)` when `--dry-run` is active so the CLI exits without touching the daemon.
pub fn into_control_request(cmd: Command) -> Result<Option<ControlRequest>, SyncerError> {
    match cmd {
        Command::Init {
            config_path,
            dry_run,
            ..
        } => {
            if dry_run {
                return Ok(None);
            }
            Ok(Some(ControlRequest::Init {
                config_path: normalize_location(&config_path),
                node_type: std::env::var("TYPE").ok(),
            }))
        }

        Command::Watch {
            source,
            destination,
            config_path,
            dry_run,
            debounce,
            ..
        } => {
            if dry_run {
                return Ok(None);
            }
            Ok(Some(ControlRequest::Watch {
                source: normalize_location(&source),
                destination: normalize_location(&destination),
                config_path: normalize_location(&config_path),
                debounce_ms: debounce,
            }))
        }

        Command::Stop {
            source,
            destination,
        } => Ok(Some(ControlRequest::Stop {
            source: source.map(|p| normalize_location(&p)),
            destination: destination.map(|p| normalize_location(&p)),
        })),
    }
}

/// Resolves relative filesystem paths against the CLI's working directory
/// while leaving remote URLs (e.g., `http://...`) untouched.
fn normalize_location(raw: &str) -> String {
    if raw.contains("://") {
        return raw.to_string();
    }
    let path = Path::new(raw);
    if let Ok(canon) = path.canonicalize() {
        return canon.to_string_lossy().into_owned();
    }
    if path.is_relative() {
        if let Ok(cwd) = std::env::current_dir() {
            return cwd.join(path).to_string_lossy().into_owned();
        }
    }
    raw.to_string()
}
