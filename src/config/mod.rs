pub mod identity;

use crate::cli::Command;
use crate::error::SyncerError;
use crate::protocol::sync::ConflictStrategy;
use local_ip_address::local_ip;
use serde::{Deserialize, Serialize};
use std::fs;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

pub const DEFAULT_CLIENT_PORT: u16 = 3000;
pub const DEFAULT_SERVER_PORT: u16 = 8080;
pub const DEFAULT_PROTOCOL_PORT: u16 = 8081;

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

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

/// Shared client settings stored in the `[client]` table of the shared TOML config.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClientConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ip: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_ca_path: Option<PathBuf>,
}

/// Shared server settings stored in the `[server]` table of the shared TOML config.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ServerConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ip: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_cert_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_key_path: Option<PathBuf>,
}

/// Network pacing limits for the relay server. `0` means unlimited.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct NetworkConfig {
    /// Global sustained upload cap (server -> remote peers), in KiB/s. `0` = unlimited.
    #[serde(default)]
    pub max_upload_kbps: u64,
    /// Global sustained download cap (remote peers -> server), in KiB/s. `0` = unlimited.
    #[serde(default)]
    pub max_download_kbps: u64,
    /// When `false` (default), loopback and private/LAN peers are exempt from throttling.
    #[serde(default)]
    pub throttle_lan: bool,
}

impl NetworkConfig {
    /// Returns true when no throttling is configured.
    pub fn is_unlimited(&self) -> bool {
        self.max_upload_kbps == 0 && self.max_download_kbps == 0
    }
}

/// Shared configuration loaded from a single TOML file (`config.toml`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TomlConfig {
    #[serde(default, alias = "type", skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,

    #[serde(default = "default_conflict_strategy")]
    pub conflict_strategy: ConflictStrategy,

    #[serde(default)]
    pub ignore_patterns: Vec<String>,

    #[serde(default)]
    pub client: ClientConfig,

    #[serde(default)]
    pub server: ServerConfig,

    #[serde(default)]
    pub network: NetworkConfig,
}

pub type SharedConfig = TomlConfig;

fn default_conflict_strategy() -> ConflictStrategy {
    ConflictStrategy::NewerWins
}

impl Default for TomlConfig {
    fn default() -> Self {
        Self {
            role: None,
            conflict_strategy: default_conflict_strategy(),
            ignore_patterns: Vec::new(),
            client: ClientConfig::default(),
            server: ServerConfig::default(),
            network: NetworkConfig::default(),
        }
    }
}

/// Optional per-service local override config for node-only fields that should not be shared.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalConfig {
    #[serde(default, alias = "type", skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_path: Option<PathBuf>,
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

/// Returns the sibling `<stem>.local.toml` path for a shared config file, if derivable.
pub fn default_local_config_path(shared_path: &Path) -> Option<PathBuf> {
    let file_name = shared_path.file_name()?.to_string_lossy();
    if file_name.ends_with(".local.toml") {
        return None;
    }
    let stem = shared_path.file_stem()?.to_string_lossy();
    if stem.is_empty() {
        return None;
    }
    let local_name = format!("{stem}.local.toml");
    match shared_path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => Some(parent.join(local_name)),
        _ => Some(PathBuf::from(local_name)),
    }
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

/// Persists the shared TOML configuration atomically to `path`.
pub fn save_toml_config(path: &Path, config: &TomlConfig) -> Result<(), SyncerError> {
    let serialized = toml::to_string_pretty(config)
        .map_err(|e| SyncerError::Config(format!("Failed to serialize TOML config: {e}")))?;

    let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
    if let Some(dir) = parent {
        fs::create_dir_all(dir).map_err(|e| {
            SyncerError::Config(format!("Failed to create config directory {:?}: {e}", dir))
        })?;
    }

    let file_name = path
        .file_name()
        .map(|n| n.to_string_lossy())
        .unwrap_or_else(|| "config.toml".into());
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".{file_name}.{}.{seq}.tmp", std::process::id());
    let tmp_path = match parent {
        Some(dir) => dir.join(tmp_name),
        None => PathBuf::from(tmp_name),
    };

    fs::write(&tmp_path, serialized).map_err(|e| {
        SyncerError::Config(format!("Failed to write temp config {:?}: {e}", tmp_path))
    })?;

    if let Err(e) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(SyncerError::Config(format!(
            "Failed to save config file at {:?}: {e}",
            path
        )));
    }

    Ok(())
}

/// Loads optional node-local overrides from an explicit path or sibling `<stem>.local.toml`.
pub fn load_local_config(
    shared_path: &Path,
    explicit_local_path: Option<&Path>,
) -> Result<LocalConfig, SyncerError> {
    let target = match explicit_local_path {
        Some(path) => path.to_path_buf(),
        None => match default_local_config_path(shared_path) {
            Some(candidate) if candidate.exists() => candidate,
            _ => return Ok(LocalConfig::default()),
        },
    };

    let content = fs::read_to_string(&target).map_err(|e| {
        SyncerError::Config(format!("Failed to read local config at {:?}: {e}", target))
    })?;

    toml::from_str::<LocalConfig>(&content).map_err(|e| {
        SyncerError::Config(format!(
            "Failed to parse local TOML config at {:?}: {e}",
            target
        ))
    })
}

/// Loads `ignore_patterns` from the shared TOML configuration file.
pub fn load_watch_ignore_patterns(path: &Path) -> Result<Vec<String>, SyncerError> {
    Ok(load_toml_config(path)?.ignore_patterns)
}

/// Resolves the node role with priority:
/// explicit CLI/IPC `node_type` -> local override TOML -> shared TOML -> process `TYPE`.
pub fn resolve_node_role(
    config_path: &Path,
    local_config_path: Option<&Path>,
    cli_node_type: Option<&str>,
) -> Result<NodeRole, String> {
    resolve_node_role_with_env(
        config_path,
        local_config_path,
        cli_node_type,
        std::env::var("TYPE").ok().as_deref(),
    )
}

fn resolve_node_role_with_env(
    config_path: &Path,
    local_config_path: Option<&Path>,
    cli_node_type: Option<&str>,
    env_type: Option<&str>,
) -> Result<NodeRole, String> {
    let local_role = load_local_config(config_path, local_config_path)
        .map_err(|e| e.to_string())?
        .role;
    let shared_role = load_toml_config(config_path)
        .map_err(|e| e.to_string())?
        .role;

    let raw_type = cli_node_type
        .map(str::to_owned)
        .or(local_role)
        .or(shared_role)
        .or_else(|| env_type.map(str::to_owned));

    match raw_type.as_deref().map(str::trim) {
        Some(t) if t.eq_ignore_ascii_case("client") => Ok(NodeRole::Client),
        Some(t) if t.eq_ignore_ascii_case("server") => Ok(NodeRole::Server),
        Some(other) => Err(format!(
            "Invalid TYPE '{other}': expected 'client' or 'server'"
        )),
        None => Err("Missing TYPE (expected 'client' or 'server')".into()),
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

/// Resolves the port for `role`:
/// process env override (`CLIENT_PORT` / `SERVER_PORT`) -> local config `port` -> shared config section `port` -> default.
pub fn resolve_port(shared: &TomlConfig, local: &LocalConfig, role: NodeRole) -> u16 {
    let env_key = match role {
        NodeRole::Client => "CLIENT_PORT",
        NodeRole::Server => "SERVER_PORT",
    };
    resolve_port_with_env(shared, local, role, std::env::var(env_key).ok().as_deref())
}

fn resolve_port_with_env(
    shared: &TomlConfig,
    local: &LocalConfig,
    role: NodeRole,
    env_port: Option<&str>,
) -> u16 {
    let default_port = match role {
        NodeRole::Client => DEFAULT_CLIENT_PORT,
        NodeRole::Server => DEFAULT_SERVER_PORT,
    };

    if let Some(raw) = env_port {
        let trimmed = raw.trim();
        if !trimmed.is_empty()
            && let Ok(port) = trimmed.parse::<u16>()
            && port > 0
        {
            return port;
        }
    }

    if let Some(port) = local.port.filter(|&p| p > 0) {
        return port;
    }

    let shared_port = match role {
        NodeRole::Client => shared.client.port,
        NodeRole::Server => shared.server.port,
    };

    shared_port.filter(|&p| p > 0).unwrap_or(default_port)
}

/// Resolves the IP address to bind to:
/// `IP_ADD` env override -> `local_ip()` -> `configured_ip` fallback (for offline/cached starts).
pub fn resolve_bind_ip(configured_ip: Option<&str>) -> Result<IpAddr, String> {
    resolve_bind_ip_with(
        std::env::var("IP_ADD").ok().as_deref(),
        local_ip().map_err(|e| e.to_string()),
        configured_ip,
    )
}

fn resolve_bind_ip_with(
    env_ip: Option<&str>,
    detected_ip: Result<IpAddr, String>,
    configured_ip: Option<&str>,
) -> Result<IpAddr, String> {
    if let Some(raw) = env_ip.map(str::trim).filter(|s| !s.is_empty()) {
        return raw
            .parse::<IpAddr>()
            .map_err(|e| format!("Invalid IP_ADD '{raw}': {e}"));
    }

    if let Ok(ip) = detected_ip {
        return Ok(ip);
    }

    if let Some(raw) = configured_ip.map(str::trim).filter(|s| !s.is_empty())
        && let Ok(ip) = raw.parse::<IpAddr>()
    {
        return Ok(ip);
    }

    detected_ip
}

/// Resolves the path where the client's private Ed25519 signing key is stored.
pub fn resolve_client_key_path(
    shared_path: &Path,
    local_config_path: Option<&Path>,
    local_cfg: &LocalConfig,
) -> PathBuf {
    let base_dir = local_config_path
        .and_then(|p| p.parent())
        .filter(|p| !p.as_os_str().is_empty())
        .or_else(|| shared_path.parent().filter(|p| !p.as_os_str().is_empty()));

    if let Some(key_path) = &local_cfg.key_path {
        if key_path.is_absolute() {
            return key_path.clone();
        }
        return match base_dir {
            Some(dir) => dir.join(key_path),
            None => key_path.clone(),
        };
    }

    match base_dir {
        Some(dir) => dir.join("client.key"),
        None => PathBuf::from("client.key"),
    }
}

/// Returns the client's persistent `user_hash`, preserving any previously attributed hash in the
/// shared config or deriving a deterministic hash from the client's local Ed25519 identity key.
pub fn resolve_or_create_client_user_hash(
    shared_cfg: &TomlConfig,
    shared_path: &Path,
    local_config_path: Option<&Path>,
    local_cfg: &LocalConfig,
) -> Result<String, SyncerError> {
    if let Some(existing) = shared_cfg
        .client
        .user_hash
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Ok(existing.to_string());
    }

    let key_path = resolve_client_key_path(shared_path, local_config_path, local_cfg);
    if let Some(dir) = key_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(dir).map_err(|e| {
            SyncerError::Config(format!("Failed to create key directory {:?}: {e}", dir))
        })?;
    }

    let key = identity::load_or_create_key(&key_path)
        .map_err(|e| SyncerError::Config(format!("Failed to load/create client key: {e}")))?;
    Ok(identity::client_id_hex(&key.verifying_key()))
}

/// Registers the active client IP, port, and optional `user_hash` in the shared TOML config,
/// preserving all other shared settings and `[server]` fields.
pub fn register_client_config(
    shared_path: &Path,
    ip: IpAddr,
    port: u16,
    user_hash: Option<&str>,
) -> Result<TomlConfig, SyncerError> {
    let mut cfg = load_toml_config(shared_path)?;
    cfg.client.ip = Some(ip.to_string());
    cfg.client.port = Some(port);
    if let Some(hash) = user_hash.map(str::trim).filter(|s| !s.is_empty()) {
        cfg.client.user_hash = Some(hash.to_string());
    }
    save_toml_config(shared_path, &cfg)?;
    Ok(cfg)
}

/// Registers the active server IP and port in the shared TOML config,
/// preserving all other shared settings and `[client]` fields.
pub fn register_server_config(
    shared_path: &Path,
    ip: IpAddr,
    port: u16,
) -> Result<TomlConfig, SyncerError> {
    let mut cfg = load_toml_config(shared_path)?;
    cfg.server.ip = Some(ip.to_string());
    cfg.server.port = Some(port);
    save_toml_config(shared_path, &cfg)?;
    Ok(cfg)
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
    use std::net::Ipv4Addr;
    use tempfile::tempdir;

    #[test]
    fn network_config_defaults_and_toml_roundtrip() {
        let dir = tempdir().unwrap();
        let missing = dir.path().join("missing.toml");
        let cfg = load_toml_config(&missing).unwrap();
        assert_eq!(cfg.network.max_upload_kbps, 0);
        assert_eq!(cfg.network.max_download_kbps, 0);
        assert!(!cfg.network.throttle_lan);
        assert!(cfg.network.is_unlimited());

        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            r#"role = "server"

[network]
max_upload_kbps = 1024
max_download_kbps = 2048
throttle_lan = true
"#,
        )
        .unwrap();
        let cfg = load_toml_config(&path).unwrap();
        assert_eq!(cfg.network.max_upload_kbps, 1024);
        assert_eq!(cfg.network.max_download_kbps, 2048);
        assert!(cfg.network.throttle_lan);
        assert!(!cfg.network.is_unlimited());
    }

    #[test]
    fn validate_port_handles_empty_zero_invalid_and_valid() {
        assert_eq!(validate_port("", 3000), 3000);
        assert_eq!(validate_port("   ", 3000), 3000);
        assert_eq!(validate_port("0", 3000), 3000);
        assert_eq!(validate_port("not-a-port", 8080), 8080);
        assert_eq!(validate_port(" 9090 ", 8080), 9090);
    }

    #[test]
    fn resolve_node_role_prioritizes_cli_local_shared_then_env() {
        let dir = tempdir().unwrap();
        let shared_path = dir.path().join("config.toml");
        let local_path = dir.path().join("config.local.toml");

        fs::write(&shared_path, "role = \"client\"\n").unwrap();
        assert_eq!(
            resolve_node_role_with_env(&shared_path, None, None, Some("server")).unwrap(),
            NodeRole::Client
        );

        // Sibling config.local.toml overrides shared role without duplicating shared settings
        fs::write(&local_path, "type = \"server\"\n").unwrap();
        assert_eq!(
            resolve_node_role_with_env(&shared_path, None, None, None).unwrap(),
            NodeRole::Server
        );

        // Explicit CLI node_type overrides local & shared files
        assert_eq!(
            resolve_node_role_with_env(&shared_path, None, Some("client"), None).unwrap(),
            NodeRole::Client
        );

        // Invalid role fails validation
        assert!(resolve_node_role_with_env(&shared_path, None, Some("broker"), None).is_err());

        // Missing everywhere falls back to env_type or errors
        let empty_shared = dir.path().join("empty.toml");
        fs::write(&empty_shared, "ignore_patterns = []\n").unwrap();
        assert_eq!(
            resolve_node_role_with_env(&empty_shared, None, None, Some("server")).unwrap(),
            NodeRole::Server
        );
        assert!(resolve_node_role_with_env(&empty_shared, None, None, None).is_err());
    }

    #[test]
    fn load_toml_config_reads_shared_sections_and_defaults_on_missing_file() {
        let dir = tempdir().unwrap();
        let missing = dir.path().join("missing.toml");
        let default_cfg = load_toml_config(&missing).unwrap();
        assert!(default_cfg.ignore_patterns.is_empty());
        assert_eq!(default_cfg.conflict_strategy, ConflictStrategy::NewerWins);
        assert_eq!(default_cfg.client, ClientConfig::default());
        assert_eq!(default_cfg.server, ServerConfig::default());

        let toml_path = dir.path().join("f5.toml");
        fs::write(
            &toml_path,
            "conflict_strategy = \"source\"\nignore_patterns = [\".git\", \"target/\"]\n\n[client]\nip = \"10.0.0.2\"\nport = 3100\nuser_hash = \"abc123\"\n\n[server]\nip = \"10.0.0.1\"\nport = 8100\n",
        )
        .unwrap();
        let parsed = load_toml_config(&toml_path).unwrap();
        assert_eq!(parsed.conflict_strategy, ConflictStrategy::SourceWins);
        assert_eq!(parsed.ignore_patterns, vec![".git", "target/"]);
        assert_eq!(parsed.client.ip.as_deref(), Some("10.0.0.2"));
        assert_eq!(parsed.client.port, Some(3100));
        assert_eq!(parsed.client.user_hash.as_deref(), Some("abc123"));
        assert_eq!(parsed.server.ip.as_deref(), Some("10.0.0.1"));
        assert_eq!(parsed.server.port, Some(8100));
    }

    #[test]
    fn resolve_port_respects_env_local_shared_and_defaults() {
        let mut shared = TomlConfig::default();
        shared.client.port = Some(3200);
        shared.server.port = Some(8200);
        let local = LocalConfig {
            port: Some(3300),
            ..Default::default()
        };

        assert_eq!(
            resolve_port_with_env(&shared, &local, NodeRole::Client, Some("3400")),
            3400
        );
        assert_eq!(
            resolve_port_with_env(&shared, &local, NodeRole::Client, None),
            3300
        );
        assert_eq!(
            resolve_port_with_env(&shared, &LocalConfig::default(), NodeRole::Client, None),
            3200
        );
        assert_eq!(
            resolve_port_with_env(
                &TomlConfig::default(),
                &LocalConfig::default(),
                NodeRole::Client,
                None
            ),
            DEFAULT_CLIENT_PORT
        );
        assert_eq!(
            resolve_port_with_env(
                &TomlConfig::default(),
                &LocalConfig::default(),
                NodeRole::Server,
                None
            ),
            DEFAULT_SERVER_PORT
        );
    }

    #[test]
    fn resolve_bind_ip_prefers_env_then_detected_then_configured_fallback() {
        let detected = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50));
        assert_eq!(
            resolve_bind_ip_with(Some("10.1.2.3"), Ok(detected), Some("172.16.0.1")).unwrap(),
            IpAddr::V4(Ipv4Addr::new(10, 1, 2, 3))
        );
        // Live detected IP overrides stale configured IP when online
        assert_eq!(
            resolve_bind_ip_with(None, Ok(detected), Some("172.16.0.1")).unwrap(),
            detected
        );
        // Configured IP acts as fallback when detection fails
        assert_eq!(
            resolve_bind_ip_with(None, Err("netlink blocked".into()), Some("172.16.0.1")).unwrap(),
            IpAddr::V4(Ipv4Addr::new(172, 16, 0, 1))
        );
        assert!(resolve_bind_ip_with(None, Err("netlink blocked".into()), None).is_err());
    }

    #[test]
    fn register_client_and_server_preserve_shared_config_and_user_hash() {
        let dir = tempdir().unwrap();
        let cfg_path = dir.path().join("config.toml");
        fs::write(
            &cfg_path,
            "conflict_strategy = \"dest\"\nignore_patterns = [\".git\"]\n",
        )
        .unwrap();

        let local_cfg = LocalConfig::default();
        let initial = load_toml_config(&cfg_path).unwrap();
        let hash =
            resolve_or_create_client_user_hash(&initial, &cfg_path, None, &local_cfg).unwrap();
        assert_eq!(hash.len(), 64);

        // Register client IP #1 + hash
        register_client_config(
            &cfg_path,
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10)),
            3001,
            Some(&hash),
        )
        .unwrap();

        // Register server IP while preserving [client] and shared rules
        register_server_config(&cfg_path, IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2)), 8081).unwrap();

        // Simulate client going offline and coming back with a new IP: hash must remain identical
        let reloaded = load_toml_config(&cfg_path).unwrap();
        let hash_after =
            resolve_or_create_client_user_hash(&reloaded, &cfg_path, None, &local_cfg).unwrap();
        assert_eq!(hash_after, hash);

        register_client_config(
            &cfg_path,
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 99)),
            3001,
            Some(&hash_after),
        )
        .unwrap();

        let final_cfg = load_toml_config(&cfg_path).unwrap();
        assert_eq!(final_cfg.conflict_strategy, ConflictStrategy::DestWins);
        assert_eq!(final_cfg.ignore_patterns, vec![".git"]);
        assert_eq!(final_cfg.client.ip.as_deref(), Some("192.168.1.99"));
        assert_eq!(final_cfg.client.port, Some(3001));
        assert_eq!(final_cfg.client.user_hash.as_deref(), Some(hash.as_str()));
        assert_eq!(final_cfg.server.ip.as_deref(), Some("192.168.1.2"));
        assert_eq!(final_cfg.server.port, Some(8081));
    }
}
