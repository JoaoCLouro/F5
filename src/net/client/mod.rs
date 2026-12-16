pub mod routes;

use crate::config::{
    DEFAULT_SERVER_PORT, NodeRole, load_local_config, load_toml_config, register_client_config,
    resolve_bind_ip, resolve_or_create_client_user_hash, resolve_port,
};
use crate::protocol::encode_rkyv;
use crate::protocol::sync::{ClientRegistration, NetInfo, RequestAction};
use crate::sync::transport::post_rkyv_http;
use routes::build_client;
use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::{
    net::TcpListener,
    sync::{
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
    ready: Option<oneshot::Sender<()>>,
) {
    let shared_cfg = match load_toml_config(&config_path) {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("Failed to load client config: {e}");
            if let Some(tx) = ready {
                let _ = tx.send(());
            }
            return;
        }
    };
    let local_cfg = match load_local_config(&config_path, local_config_path.as_deref()) {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("Failed to load local client config: {e}");
            if let Some(tx) = ready {
                let _ = tx.send(());
            }
            return;
        }
    };

    let port = resolve_port(&shared_cfg, &local_cfg, NodeRole::Client);
    let ip = match resolve_bind_ip(shared_cfg.client.ip.as_deref()) {
        Ok(ip) => ip,
        Err(e) => {
            eprintln!("Failed to resolve local IP: {e}");
            if let Some(tx) = ready {
                let _ = tx.send(());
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
        tokio::spawn(async move {
            while rx.recv().await.is_some() {}
        });
    }

    let app = build_client(state);
    let listener = match TcpListener::bind((ip, port)).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("Failed to bind client on {ip}:{port}: {e}");
            if let Some(tx) = ready {
                let _ = tx.send(());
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
    }

    if let Some(tx) = ready {
        let _ = tx.send(());
    }

    if let Err(e) = axum::serve(listener, app).await {
        eprintln!("Client server error: {e}");
    }
}

async fn try_attach_to_server(
    server_ip: &str,
    server_port: u16,
    user_hash: &str,
    client_ip: IpAddr,
    client_port: u16,
) {
    let authority = match server_ip.parse::<IpAddr>() {
        Ok(addr) => SocketAddr::new(addr, server_port).to_string(),
        Err(_) => format!("{server_ip}:{server_port}"),
    };
    let target = format!("{authority}/clients");
    let reg = ClientRegistration {
        user_hash: user_hash.to_string(),
        net: NetInfo {
            ip: client_ip.to_string(),
            port: client_port,
        },
    };
    let Ok(payload) = encode_rkyv(&reg) else {
        return;
    };
    let _ = tokio::time::timeout(
        Duration::from_millis(500),
        post_rkyv_http(&target, &payload),
    )
    .await;
}
