use crate::types::{Command, SyncerError};
use clap::Parser;

/// Command Line Interface (CLI) configuration for the syncer application.
#[derive(Parser)]
#[command(name = "syncer")]
#[command(about = "A local bidirectional file synchronization engine", long_about = None)]
struct Cli {
    // Event log
    #[command(subcommand)]
    event: Command,
}

pub fn parse_args() -> Result<Command, SyncerError> {
    let cli = Cli::parse();

    match cli.event {
        Command::Watch {
            source,
            destination,
            verbose,
            dry_run,
            debounce,
            config_path,
        } => {
            if verbose {
                println!("Starting watcher...");
                println!("Source: {:?}", source);
                println!("Destination: {:?}", destination);
            }

            if dry_run {
                println!("[DRY RUN MODE ENABLED]");
            }

            if !source.exists() {
                return Err(SyncerError::ValidationError(format!(
                    "Source path does not exist: {:?}",
                    source
                )));
            }

            if !destination.exists() {
                return Err(SyncerError::ValidationError(format!(
                    "Destination path does not exist: {:?}",
                    destination
                )));
            }

            // If both checks pass, return the config directly
            Ok(Command::Watch {
                source,
                destination,
                config_path,
                verbose,
                dry_run,
                debounce,
            })
        }

        Command::StopSpecific {
            source,
            destination,
            config_path,
            verbose,
            dry_run,
            debounce,
        } => {
            if verbose {
                println!("Stoping watcher...");
                println!("Source: {:?}", source);
                println!("Destination: {:?}", destination)
            }

            if dry_run {
                println!("[DRY RUN MODE ENABLED]");
            }

            if !source.exists() {
                return Err(SyncerError::ValidationError(format!(
                    "Source path does not exist: {:?}",
                    source
                )));
            }

            if !destination.exists() {
                return Err(SyncerError::ValidationError(format!(
                    "Destination path does not exist: {:?}",
                    destination
                )));
            }

            // If both checks pass, return the config directly
            Ok(Command::StopSpecific {
                source,
                destination,
                config_path,
                verbose,
                dry_run,
                debounce,
            })
        }

        Command::StopAllFrom {
            source,
            config_path,
            verbose,
            dry_run,
            debounce,
        } => {
            if verbose {
                println!("Stoping watcher...");
                println!("Source: {:?}", source);
            }

            if dry_run {
                println!("[DRY RUN MODE ENABLED]");
            }

            if !source.exists() {
                return Err(SyncerError::ValidationError(format!(
                    "Source path does not exist: {:?}",
                    source
                )));
            }

            // If both checks pass, return the config directly
            Ok(Command::StopAllFrom {
                source,
                config_path,
                verbose,
                dry_run,
                debounce,
            })
        }

        Command::StopAllTo {
            destination,
            config_path,
            verbose,
            dry_run,
            debounce,
        } => {
            if verbose {
                println!("Stoping watcher...");
                println!("Destination: {:?}", destination);
            }

            if dry_run {
                println!("[DRY RUN MODE ENABLED]");
            }

            if !destination.exists() {
                return Err(SyncerError::ValidationError(format!(
                    "Destination path does not exist: {:?}",
                    destination
                )));
            }

            // If both checks pass, return the config directly
            Ok(Command::StopAllTo {
                destination,
                config_path,
                verbose,
                dry_run,
                debounce,
            })
        }

        Command::ServerInit { dry_run, verbose } => {
            if verbose {
                println!("Server Running");
            }
            if dry_run {
                println!("[DRY RUN MODE ON]");
            }

            Ok(Command::ServerInit { dry_run, verbose })
        }

        Command::ServerDrop { dry_run } => {
            println!("[DRY MODE RUNNING]");
            Ok(Command::ServerDrop { dry_run })
        }

        Command::ClientInit { dry_run, verbose } => {
            if verbose {
                println!("Server Running");
            }
            if dry_run {
                println!("[DRY RUN MODE ON]");
            }

            Ok(Command::ClientInit { dry_run, verbose })
        }

        Command::ClientDrop { dry_run } => {
            println!("[DRY MODE RUNNING]");
            Ok(Command::ClientDrop { dry_run })
        }
    }
}
