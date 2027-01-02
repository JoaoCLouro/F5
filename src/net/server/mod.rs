pub mod broker;
pub mod routes;
pub mod store;

use crate::config::{
    NodeRole, load_local_config, load_toml_config, register_server_config, resolve_bind_ip,
    resolve_port,
};
use crate::net::rate_limit::RateLimiter;
use crate::net::tls::{ensure_server_tls_files, load_tls_acceptor, serve_axum_tls};
use crate::sync::STATE_DIR_NAME;
use axum::extract::FromRef;
use routes::setup_routes_with_state;
use std::{path::PathBuf, sync::Arc};
use store::BrokerStore;
use tokio::net::TcpListener;

#[derive(Clone)]
pub struct ServerState {
    pub broker: Arc<BrokerStore>,
    /// Global server->peer upload cap (applies to blob downloads / WS sends to remote peers).
    pub upload_limiter: Option<Arc<RateLimiter>>,
    /// Global peer->server download cap (applies to blob uploads / reads from remote peers).
    pub download_limiter: Option<Arc<RateLimiter>>,
    /// When false (default), loopback/private peers are exempt from throttling.
    pub throttle_lan: bool,
}

impl Default for ServerState {
    fn default() -> Self {
        let tmp_blobs = std::env::temp_dir().join(format!(
            "f5-broker-tmp-{}-{}",
            std::process::id(),
            store::random_hex::<4>()
        ));
        let broker = Arc::new(
            BrokerStore::open_temporary(tmp_blobs)
                .expect("failed to initialize temporary broker store"),
        );
        Self {
            broker,
            upload_limiter: None,
            download_limiter: None,
            throttle_lan: false,
        }
    }
}

impl FromRef<ServerState> for Arc<BrokerStore> {
    fn from_ref(state: &ServerState) -> Self {
        Arc::clone(&state.broker)
    }
}

pub async fn build_server(
    config_path: PathBuf,
    local_config_path: Option<PathBuf>,
    ready: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
) {
    let shared_cfg = match load_toml_config(&config_path) {
        Ok(cfg) => cfg,
        Err(e) => {
            let msg = format!("Failed to load server config: {e}");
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
            let msg = format!("Failed to load local server config: {e}");
            eprintln!("{msg}");
            if let Some(tx) = ready {
                let _ = tx.send(Err(msg));
            }
            return;
        }
    };

    let port = resolve_port(&shared_cfg, &local_cfg, NodeRole::Server);
    let ip = match resolve_bind_ip(shared_cfg.server.ip.as_deref()) {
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

    if let Err(e) = register_server_config(&config_path, ip, port) {
        eprintln!(
            "Failed to register server IP in config {:?}: {e}",
            config_path
        );
    }

    let state_dir = config_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(|p| p.join(STATE_DIR_NAME))
        .unwrap_or_else(|| PathBuf::from(STATE_DIR_NAME));

    let broker_store = match BrokerStore::open(&state_dir) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            let msg = format!("Failed to open broker store at {:?}: {e}", state_dir);
            eprintln!("{msg}");
            if let Some(tx) = ready {
                let _ = tx.send(Err(msg));
            }
            return;
        }
    };

    let tls_acceptor = match (
        shared_cfg.server.tls_cert_path.as_deref(),
        shared_cfg.server.tls_key_path.as_deref(),
    ) {
        (Some(cert_path), Some(key_path)) => {
            if let Err(e) = ensure_server_tls_files(
                cert_path,
                key_path,
                vec![ip.to_string(), "localhost".into()],
            ) {
                let msg = format!("Failed to prepare TLS certificate files: {e}");
                eprintln!("{msg}");
                if let Some(tx) = ready {
                    let _ = tx.send(Err(msg));
                }
                return;
            }
            match load_tls_acceptor(cert_path, key_path) {
                Ok(a) => Some(a),
                Err(e) => {
                    let msg = format!("Failed to load TLS acceptor: {e}");
                    eprintln!("{msg}");
                    if let Some(tx) = ready {
                        let _ = tx.send(Err(msg));
                    }
                    return;
                }
            }
        }
        (Some(_), None) | (None, Some(_)) => {
            let msg = "Both server.tls_cert_path and server.tls_key_path must be set".to_string();
            eprintln!("{msg}");
            if let Some(tx) = ready {
                let _ = tx.send(Err(msg));
            }
            return;
        }
        (None, None) => None,
    };

    // When TLS is enabled, both `wss://<server>/ws` and `https://<server>/blobs/{hash}` share
    // the single server port. Otherwise keep the plaintext TCP protocol listener for local dev.
    let proto_listener = if tls_acceptor.is_some() {
        None
    } else {
        let requested_proto_port = shared_cfg
            .server
            .protocol_port
            .unwrap_or_else(|| port.saturating_add(1));
        let proto_listener = match TcpListener::bind((ip, requested_proto_port)).await {
            Ok(l) => l,
            Err(_) => match TcpListener::bind((ip, 0)).await {
                Ok(l) => l,
                Err(e) => {
                    let msg = format!("Failed to bind protocol listener on {ip}: {e}");
                    eprintln!("{msg}");
                    if let Some(tx) = ready {
                        let _ = tx.send(Err(msg));
                    }
                    return;
                }
            },
        };
        Some(proto_listener)
    };

    let upload_limiter = RateLimiter::from_kbps(shared_cfg.network.max_upload_kbps);
    let download_limiter = RateLimiter::from_kbps(shared_cfg.network.max_download_kbps);
    if let Some(l) = &upload_limiter {
        eprintln!(
            "Network upload cap enabled: {} KiB/s (burst ~{} KiB)",
            shared_cfg.network.max_upload_kbps,
            (l.burst_bytes() / 1024.0) as u64
        );
    }
    if let Some(l) = &download_limiter {
        eprintln!(
            "Network download cap enabled: {} KiB/s (burst ~{} KiB)",
            shared_cfg.network.max_download_kbps,
            (l.burst_bytes() / 1024.0) as u64
        );
    }

    let state = ServerState {
        broker: Arc::clone(&broker_store),
        upload_limiter: upload_limiter.clone(),
        download_limiter: download_limiter.clone(),
        throttle_lan: shared_cfg.network.throttle_lan,
    };
    let app = setup_routes_with_state(state);

    let listener = match TcpListener::bind((ip, port)).await {
        Ok(l) => l,
        Err(e) => {
            let msg = format!("Failed to bind server on {ip}:{port}: {e}");
            eprintln!("{msg}");
            if let Some(tx) = ready {
                let _ = tx.send(Err(msg));
            }
            return;
        }
    };

    let broker_task = proto_listener.map(|pl| {
        tokio::spawn(broker::serve_broker(
            pl,
            broker_store,
            upload_limiter.clone(),
            download_limiter.clone(),
            shared_cfg.network.throttle_lan,
        ))
    });

    if let Some(tx) = ready {
        let _ = tx.send(Ok(()));
    }

    match tls_acceptor {
        Some(acceptor) => serve_axum_tls(listener, app, acceptor).await,
        None => {
            let make_svc = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
            if let Err(e) = axum::serve(listener, make_svc).await {
                eprintln!("Server error: {e}");
            }
        }
    }
    if let Some(task) = broker_task {
        task.abort();
    }
}
