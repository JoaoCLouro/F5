use crate::types::{Command, ConflictStrategy, SyncerError};

use ed25519_dalek::{SigningKey, VerifyingKey};
use rand_core::OsRng;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    fs, io,
    io::Write,
    path::{Path, PathBuf},
};

/// Module for managing configuration of the syncer application, including command-line arguments and TOML configuration files.
/// This module provides functionality to parse command-line arguments using `clap`, load configuration from a TOML file, and combine both sources into a runtime configuration structure.
/// The configuration management is designed to be flexible, allowing users to specify settings via command-line arguments or a configuration file, with sensible defaults provided for missing values.

// ====================================================
// Structs and functions for configuration management
// ====================================================

/// Configuration loaded from a TOML file.
#[derive(Debug, Deserialize)]
pub struct TomlConfig {
    #[serde(default = "default_conflict_strategy")]
    pub conflict_strategy: ConflictStrategy,

    #[serde(default)]
    pub ignore_patterns: Vec<String>,
}

/// Returns the default conflict strategy.
/// Update this function to change the default conflict resolution behavior.
fn default_conflict_strategy() -> ConflictStrategy {
    ConflictStrategy::NewerWins
}

impl Default for TomlConfig {
    fn default() -> Self {
        Self {
            conflict_strategy: default_conflict_strategy(),
            ignore_patterns: Vec::new(),
        }
    }
}

#[derive(Debug, Clone)]
/// Runtime configuration that combines CLI arguments and TOML configuration.
pub struct RuntimeConfig {
    pub source: PathBuf,
    pub destination: PathBuf,
    pub verbose: bool,
    pub dry_run: bool,
    pub debounce: u64,
    pub conflict_strategy: ConflictStrategy,
    pub ignore_patterns: Vec<String>,
}

// ====================================================================
// Functions for parsing CLI arguments and loading TOML configuration
// ====================================================================

pub fn load_toml_config(path: &Path) -> Result<TomlConfig, SyncerError> {
    let toml_str = match fs::read_to_string(path) {
        Ok(content) => content,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // File is missing: return silent default
            return Ok(TomlConfig::default());
        }
        Err(e) => {
            // File exists but cannot be read
            return Err(SyncerError::Config(format!(
                "Failed to read config file at {:?}: {}",
                path, e
            )));
        }
    };

    let config: TomlConfig = toml::from_str(&toml_str)
        .map_err(|e| SyncerError::Config(format!("Failed to parse TOML syntax: {}", e)))?;

    Ok(config)
}

pub fn build_runtime(cli: Command, toml: TomlConfig) -> Result<RuntimeConfig, SyncerError> {
    match cli {
        Command::Watch {
            source,
            destination,
            verbose,
            dry_run,
            debounce,
            config_path: _,
        } => Ok(RuntimeConfig {
            source: source.into(),
            destination: destination.into(),
            verbose,
            dry_run,
            debounce,
            conflict_strategy: toml.conflict_strategy,
            ignore_patterns: toml.ignore_patterns,
        }),

        _ => {
            return Err(SyncerError::UnsupportedCommand(
                ("Command Config Not Buildable").to_string(),
            ));
        }
    }
}

/// Returns the result of hashing the public key of a client
/// Used for fast identification of clients by servers
pub fn client_id(public_key: &VerifyingKey) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(b"f5-client-id-v1");
    h.update(public_key.as_bytes());
    h.finalize().into()
}

/// Loads an existing signing key from the specified path
/// or generates a new one if the file does not exist.
pub fn load_or_create_key(path: &Path) -> io::Result<SigningKey> {
    if path.exists() {
        let bytes = fs::read(path)?;
        let arr: [u8; 32] = bytes
            .try_into()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad key file"))?;
        return Ok(SigningKey::from_bytes(&arr));
    }
    let key = SigningKey::generate(&mut OsRng);
    write_private(path, &key.to_bytes())?;
    Ok(key)
}

/// Writes data to a file with owner-only permissions on Unix systems.
#[cfg(unix)]
fn write_private(path: &Path, data: &[u8]) -> io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = fs::OpenOptions::new()
        .write(true)
        .create_new(true) // refuses to overwrite an existing key
        .mode(0o600) // owner-only
        .open(path)?;
    f.write_all(data)
}

/// Writes data to a file with owner-only permissions on non-Unix systems.
#[cfg(not(unix))]
fn write_private(path: &Path, data: &[u8]) -> io::Result<()> {
    fs::write(path, data) // on Windows, rely on the user-profile directory's ACLs
}
