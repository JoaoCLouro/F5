pub mod session;

use crate::config::{
    DEFAULT_SERVER_PORT, NodeRole, identity, load_local_config, load_toml_config,
    resolve_bind_ip, resolve_client_key_path, resolve_or_create_client_user_hash, resolve_port,
};
use crate::sync::STATE_DIR_NAME;
use session::ClientSession;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{RwLock, oneshot};

pub async fn serve_client(
    config_path: PathBuf,
    local_config_path: Option<PathBuf>,
    ready: Option<oneshot::Sender<Result<(), String>>>,
) {
    serve_client_with_session(config_path, local_config_path, ready, None, None).await;
}

/// Starts the client node and, when a server is configured, establishes an authenticated
/// broker `ClientSession` (TLS 1.3 `wss://` preferred; plaintext TCP fallback for local dev).
pub async fn serve_client_with_session(
    config_path: PathBuf,
    local_config_path: Option<PathBuf>,
    ready: Option<oneshot::Sender<Result<(), String>>>,
    session_slot: Option<Arc<RwLock<Option<ClientSession>>>>,
    local_dbs: Option<Arc<dashmap::DashMap<PathBuf, sled::Db>>>,
) {
    let shared_cfg = match load_toml_config(&config_path) {
        Ok(cfg) => cfg,
        Err(e) => {
            let msg = format!("Failed to load client config: {e}");
            eprintln!("{msg}");
            if let Some(tx) = ready {
                let _ = tx.send(Err(msg));
            }
            return;
        }
    };
    let local_cfg = match load_local_config(&config_path, local_config_path.as_deref()) {
        Ok(cfg) => cfg,
        Err(e) => {
            let msg = format!("Failed to load local client config: {e}");
            eprintln!("{msg}");
            if let Some(tx) = ready {
                let _ = tx.send(Err(msg));
            }
            return;
        }
    };

    let port = resolve_port(&shared_cfg, &local_cfg, NodeRole::Client);
    let ip = match resolve_bind_ip(shared_cfg.client.ip.as_deref()) {
        Ok(ip) => ip,
        Err(e) => {
            let msg = format!("Failed to resolve local IP: {e}");
            eprintln!("{msg}");
            if let Some(tx) = ready {
                let _ = tx.send(Err(msg));
            }
            return;
        }
    };

    let _ = resolve_or_create_client_user_hash(
        &shared_cfg,
        &config_path,
        local_config_path.as_deref(),
        &local_cfg,
    );

    if let Some(server_ip) = shared_cfg
        .server
        .ip
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && let Some(slot) = session_slot
    {
        let server_port = shared_cfg.server.port.unwrap_or(DEFAULT_SERVER_PORT);
        let key_path =
            resolve_client_key_path(&config_path, local_config_path.as_deref(), &local_cfg);
        if let Some(dir) = key_path.parent().filter(|p| !p.as_os_str().is_empty()) {
            let _ = std::fs::create_dir_all(dir);
        }
        if let Ok(signing_key) = identity::load_or_create_key(&key_path) {
            let http_authority = format_authority(server_ip, server_port);
            let folders_path = config_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .map(|p| p.join(STATE_DIR_NAME).join("folders.toml"))
                .unwrap_or_else(|| PathBuf::from(STATE_DIR_NAME).join("folders.toml"));

            let tls_ca = shared_cfg
                .client
                .tls_ca_path
                .as_deref()
                .or(shared_cfg.server.tls_cert_path.as_deref());

            let connected = if let Some(ca_path) = tls_ca {
                let ca_pem = std::fs::read(ca_path).ok();
                if let (Some(pem), Ok(server_name)) =
                    (ca_pem, crate::net::tls::parse_server_name(server_ip))
                    && let Ok(tls_cfg) = crate::net::tls::build_tls_client_config(Some(&pem))
                {
                    let ws_url = format!("wss://{http_authority}/ws");
                    tokio::time::timeout(
                        Duration::from_secs(2),
                        ClientSession::connect_wss(
                            ws_url,
                            http_authority,
                            tls_cfg,
                            server_name,
                            signing_key,
                            folders_path,
                        ),
                    )
                    .await
                    .ok()
                    .and_then(Result::ok)
                } else {
                    None
                }
            } else {
                let proto_port = shared_cfg
                    .server
                    .protocol_port
                    .unwrap_or_else(|| server_port.saturating_add(1));
                let proto_addr = format_authority(server_ip, proto_port);
                tokio::time::timeout(
                    Duration::from_secs(2),
                    ClientSession::connect(http_authority, proto_addr, signing_key, folders_path),
                )
                .await
                .ok()
                .and_then(Result::ok)
            };

            if let Some(session) = connected {
                if let Some(dbs) = local_dbs {
                    session.attach_local_dbs(dbs).await;
                }
                *slot.write().await = Some(session);
            }
        }
    }

    // Keep the daemon task alive in client mode (no legacy HTTP control plane).
    let _bound_addr = (ip, port);
    if let Some(tx) = ready {
        let _ = tx.send(Ok(()));
    }
    std::future::pending::<()>().await;
}

/// Formats an IP/hostname and port into an HTTP/TCP authority string (bracketing IPv6 addresses).
fn format_authority(ip: &str, port: u16) -> String {
    match ip.parse::<IpAddr>() {
        Ok(addr) => SocketAddr::new(addr, port).to_string(),
        Err(_) => format!("{ip}:{port}"),
    }
}
