pub mod routes;
pub mod session;

use crate::config::{
    DEFAULT_SERVER_PORT, NodeRole, identity, load_local_config, load_toml_config,
    register_client_config, resolve_bind_ip, resolve_client_key_path,
    resolve_or_create_client_user_hash, resolve_port,
};
use crate::protocol::encode_rkyv;
use crate::protocol::sync::{ClientRegistration, NetInfo, RequestAction};
use crate::sync::STATE_DIR_NAME;
use crate::sync::transport::post_rkyv_http;
use routes::build_client;
use session::{ClientSession, fetch_protocol_port};
use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::{
    net::TcpListener,
    sync::{
        RwLock,
        mpsc::{Receiver, Sender, channel},
        oneshot,
    },
};

#[derive(Debug, Clone)]
pub struct AppState<T> {
    pub tx: Sender<T>,
    pub rx: Arc<Mutex<Option<Receiver<T>>>>,
    pub requests: Arc<Mutex<VecDeque<RequestAction>>>,
}

pub async fn serve_client(
    config_path: PathBuf,
    local_config_path: Option<PathBuf>,
    ready: Option<oneshot::Sender<Result<(), String>>>,
) {
    serve_client_with_session(config_path, local_config_path, ready, None, None).await;
}

/// Starts the client HTTP node and optionally establishes a broker `ClientSession` if a server is configured.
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

    let user_hash = match resolve_or_create_client_user_hash(
        &shared_cfg,
        &config_path,
        local_config_path.as_deref(),
        &local_cfg,
    ) {
        Ok(hash) => Some(hash),
        Err(e) => {
            eprintln!("Failed to resolve client user hash: {e}");
            None
        }
    };

    if let Err(e) = register_client_config(&config_path, ip, port, user_hash.as_deref()) {
        eprintln!(
            "Failed to register client IP in config {:?}: {e}",
            config_path
        );
    }

    let (tx, rx) = channel::<RequestAction>(32);
    let state = AppState {
        tx,
        rx: Arc::new(Mutex::new(Some(rx))),
        requests: Arc::new(Mutex::new(VecDeque::<RequestAction>::new())),
    };

    if let Some(mut rx) = state.rx.lock().unwrap().take() {
        tokio::spawn(async move { while rx.recv().await.is_some() {} });
    }

    let app = build_client(state);
    let listener = match TcpListener::bind((ip, port)).await {
        Ok(l) => l,
        Err(e) => {
            let msg = format!("Failed to bind client on {ip}:{port}: {e}");
            eprintln!("{msg}");
            if let Some(tx) = ready {
                let _ = tx.send(Err(msg));
            }
            return;
        }
    };

    if let (Some(hash), Some(server_ip)) = (
        user_hash.as_deref(),
        shared_cfg
            .server
            .ip
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
    ) {
        let server_port = shared_cfg.server.port.unwrap_or(DEFAULT_SERVER_PORT);
        try_attach_to_server(server_ip, server_port, hash, ip, port).await;

        if let Some(slot) = session_slot {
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
                    {
                        if let Ok(tls_cfg) = crate::net::tls::build_tls_client_config(Some(&pem)) {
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
                        None
                    }
                } else {
                    let proto_port = match shared_cfg.server.protocol_port {
                        Some(p) if p > 0 => Some(p),
                        _ => tokio::time::timeout(
                            Duration::from_millis(500),
                            fetch_protocol_port(&http_authority),
                        )
                        .await
                        .ok()
                        .and_then(Result::ok),
                    };
                    if let Some(pp) = proto_port {
                        let proto_addr = format_authority(server_ip, pp);
                        tokio::time::timeout(
                            Duration::from_secs(2),
                            ClientSession::connect(
                                http_authority,
                                proto_addr,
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
                };

                if let Some(session) = connected {
                    if let Some(dbs) = local_dbs {
                        session.attach_local_dbs(dbs).await;
                    }
                    *slot.write().await = Some(session);
                }
            }
        }
    }

    if let Some(tx) = ready {
        let _ = tx.send(Ok(()));
    }

    if let Err(e) = axum::serve(listener, app).await {
        eprintln!("Client server error: {e}");
    }
}

/// Formats an IP/hostname and port into an HTTP/TCP authority string (bracketing IPv6 addresses).
fn format_authority(ip: &str, port: u16) -> String {
    match ip.parse::<IpAddr>() {
        Ok(addr) => SocketAddr::new(addr, port).to_string(),
        Err(_) => format!("{ip}:{port}"),
    }
}

async fn try_attach_to_server(
    server_ip: &str,
    server_port: u16,
    user_hash: &str,
    client_ip: IpAddr,
    client_port: u16,
) {
    let authority = format_authority(server_ip, server_port);
    let target = format!("{authority}/clients");
    let reg = ClientRegistration {
        user_hash: user_hash.to_string(),
        net: NetInfo {
            ip: client_ip.to_string(),
            port: client_port,
        },
    };
    let Ok(payload) = encode_rkyv(&reg) else {
        eprintln!("Failed to encode ClientRegistration for {target}");
        return;
    };
    let err_log = format!("/tmp/f5_attach_err_{server_port}.log");
    match tokio::time::timeout(Duration::from_secs(2), post_rkyv_http(&target, &payload)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            let msg = format!("Failed to attach client to server {target}: {e}\n");
            eprint!("{msg}");
            let _ = std::fs::write(&err_log, msg);
        }
        Err(_) => {
            let msg = format!("Timed out attaching client to server {target}\n");
            eprint!("{msg}");
            let _ = std::fs::write(&err_log, msg);
        }
    }
}
