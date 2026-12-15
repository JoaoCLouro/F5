pub mod identity;

use crate::cli::Command;
use crate::error::SyncerError;
use crate::protocol::sync::ConflictStrategy;
use serde::Deserialize;
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRole {
    Client,
    Server,
}

impl std::fmt::Display for NodeRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NodeRole::Client => write!(f, "client"),
            NodeRole::Server => write!(f, "server"),
        }
    }
}

/// Reads key-value pairs from a `.env`-style file without mutating process-wide environment variables.
pub fn read_env_file(path: &Path) -> HashMap<String, String> {
    let mut vars = HashMap::new();
    if let Ok(iter) = dotenvy::from_path_iter(path) {
        for item in iter.flatten() {
            vars.insert(item.0, item.1);
        }
    }
    vars
}

/// Resolves a setting from a `.env` file first, falling back to the process environment.
pub fn resolve_env_setting(config_path: &Path, key: &str) -> Option<String> {
    read_env_file(config_path)
        .remove(key)
        .or_else(|| std::env::var(key).ok())
}

/// Resolves the node role from an explicit CLI value, the config `.env` file, or process `TYPE`.
pub fn resolve_node_role(config_path: &Path, cli_node_type: Option<&str>) -> Result<NodeRole, String> {
    let raw_type = cli_node_type
        .map(str::to_owned)
        .or_else(|| resolve_env_setting(config_path, "TYPE"));

    match raw_type.as_deref().map(str::trim) {
        Some(t) if t.eq_ignore_ascii_case("client") => Ok(NodeRole::Client),
        Some(t) if t.eq_ignore_ascii_case("server") => Ok(NodeRole::Server),
        Some(other) => Err(format!(
            "Invalid TYPE '{other}': expected 'client' or 'server'"
        )),
        None => Err("Missing TYPE environment variable (expected 'client' or 'server')".into()),
    }
}

/// Parses a TCP port string, falling back to `default_port` on empty, zero, or invalid input.
pub fn validate_port(raw: &str, default_port: u16) -> u16 {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return default_port;
    }

    match trimmed.parse::<u16>() {
        Ok(0) => default_port,
        Ok(port) => port,
        Err(_) => default_port,
    }
}

/// Configuration loaded from a TOML file.
#[derive(Debug, Deserialize)]
pub struct TomlConfig {
    #[serde(default = "default_conflict_strategy")]
    pub conflict_strategy: ConflictStrategy,

    #[serde(default)]
    pub ignore_patterns: Vec<String>,
}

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

pub fn load_toml_config(path: &Path) -> Result<TomlConfig, SyncerError> {
    let toml_str = match fs::read_to_string(path) {
        Ok(content) => content,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(TomlConfig::default());
        }
        Err(e) => {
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

/// Loads `ignore_patterns` when `path` is an existing TOML config file.
/// Non-TOML files (e.g., `.env` configs) or missing files yield no extra ignore patterns.
pub fn load_watch_ignore_patterns(path: &Path) -> Result<Vec<String>, SyncerError> {
    if path.extension().and_then(|e| e.to_str()) != Some("toml") {
        return Ok(Vec::new());
    }
    Ok(load_toml_config(path)?.ignore_patterns)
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

        _ => Err(SyncerError::UnsupportedCommand(
            "Command Not Buildable".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn validate_port_handles_empty_zero_invalid_and_valid() {
        assert_eq!(validate_port("", 3000), 3000);
        assert_eq!(validate_port("   ", 3000), 3000);
        assert_eq!(validate_port("0", 3000), 3000);
        assert_eq!(validate_port("not-a-port", 8080), 8080);
        assert_eq!(validate_port(" 9090 ", 8080), 9090);
    }

    #[test]
    fn resolve_node_role_prioritizes_cli_over_file_and_validates() {
        let dir = tempdir().unwrap();
        let env_path = dir.path().join("node.env");
        fs::write(&env_path, "TYPE=server\n").unwrap();

        assert_eq!(
            resolve_node_role(&env_path, Some("client")).unwrap(),
            NodeRole::Client
        );
        assert_eq!(
            resolve_node_role(&env_path, None).unwrap(),
            NodeRole::Server
        );
        assert!(resolve_node_role(&env_path, Some("broker")).is_err());
    }

    #[test]
    fn load_toml_config_reads_patterns_and_defaults_on_missing_file() {
        let dir = tempdir().unwrap();
        let missing = dir.path().join("missing.toml");
        let default_cfg = load_toml_config(&missing).unwrap();
        assert!(default_cfg.ignore_patterns.is_empty());
        assert_eq!(default_cfg.conflict_strategy, ConflictStrategy::NewerWins);

        let toml_path = dir.path().join("f5.toml");
        fs::write(
            &toml_path,
            "conflict_strategy = \"source\"\nignore_patterns = [\".git\", \"target/\"]\n",
        )
        .unwrap();
        let parsed = load_toml_config(&toml_path).unwrap();
        assert_eq!(parsed.conflict_strategy, ConflictStrategy::SourceWins);
        assert_eq!(parsed.ignore_patterns, vec![".git", "target/"]);
    }
}
