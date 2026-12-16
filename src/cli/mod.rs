pub mod client;

use crate::error::SyncerError;
use crate::protocol::ipc::ControlRequest;
use clap::{Parser, Subcommand};
use std::path::Path;

#[derive(Debug, Clone, Subcommand)]
pub enum Command {
    Init {
        #[arg(long, default_value = "config.toml")]
        config_path: String,
        #[arg(long)]
        local_config: Option<String>,
        #[arg(long = "type", value_name = "ROLE")]
        node_type: Option<String>,
        #[arg(short, long)]
        verbose: bool,
        #[arg(long)]
        dry_run: bool,
    },

    Watch {
        source: String,
        destination: String,
        #[arg(long, default_value = "config.toml")]
        config_path: String,
        #[arg(short, long)]
        verbose: bool,
        #[arg(long)]
        dry_run: bool,
        #[arg(long, default_value = "500")]
        debounce: u64,
    },

    Stop {
        source: Option<String>,
        destination: Option<String>,
    },
}

#[derive(Parser)]
#[command(name = "syncer")]
#[command(about = "A local bidirectional file synchronization engine", long_about = None)]
struct Cli {
    #[command(subcommand)]
    event: Command,
}

pub fn parse_args() -> Result<Command, SyncerError> {
    let cli = Cli::parse();

    match &cli.event {
        Command::Init {
            config_path,
            verbose,
            dry_run,
            ..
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
            local_config,
            node_type,
            dry_run,
            ..
        } => {
            if dry_run {
                return Ok(None);
            }
            let resolved_local = local_config
                .or_else(|| std::env::var("F5_LOCAL_CONFIG").ok())
                .map(|p| normalize_location(&p));
            Ok(Some(ControlRequest::Init {
                config_path: normalize_location(&config_path),
                local_config_path: resolved_local,
                node_type: node_type.or_else(|| std::env::var("TYPE").ok()),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dry_run_returns_none_control_request() {
        let init_dry = Command::Init {
            config_path: "config.toml".into(),
            local_config: None,
            node_type: None,
            verbose: false,
            dry_run: true,
        };
        assert!(into_control_request(init_dry).unwrap().is_none());

        let watch_dry = Command::Watch {
            source: ".".into(),
            destination: "http://127.0.0.1:3000/load".into(),
            config_path: "config.toml".into(),
            verbose: false,
            dry_run: true,
            debounce: 100,
        };
        assert!(into_control_request(watch_dry).unwrap().is_none());
    }

    #[test]
    fn normalize_location_preserves_urls_and_absolutizes_paths() {
        assert_eq!(
            normalize_location("http://127.0.0.1:3000/load"),
            "http://127.0.0.1:3000/load"
        );
        let normalized = normalize_location("relative/nonexistent/path");
        assert!(Path::new(&normalized).is_absolute());
    }
}
