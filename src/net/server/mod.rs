pub mod routes;

use crate::config::{
    NodeRole, load_local_config, load_toml_config, register_server_config, resolve_bind_ip,
    resolve_port,
};
use crate::protocol::sync::{NetInfo, User};
use axum::extract::FromRef;
use dashmap::DashMap;
use routes::setup_routes_with_state;
use std::{path::PathBuf, sync::Arc};
use tokio::net::TcpListener;

pub type UserPool = Arc<DashMap<String, (User, User)>>;
pub type ClientPool = Arc<DashMap<String, NetInfo>>;

#[derive(Clone, Default)]
pub struct ServerState {
    pub users: UserPool,
    pub clients: ClientPool,
}

impl FromRef<ServerState> for UserPool {
    fn from_ref(state: &ServerState) -> Self {
        Arc::clone(&state.users)
    }
}

impl FromRef<ServerState> for ClientPool {
    fn from_ref(state: &ServerState) -> Self {
        Arc::clone(&state.clients)
    }
}

pub async fn build_server(
    config_path: PathBuf,
    local_config_path: Option<PathBuf>,
    ready: Option<tokio::sync::oneshot::Sender<()>>,
) {
    let shared_cfg = match load_toml_config(&config_path) {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("Failed to load server config: {e}");
            if let Some(tx) = ready {
                let _ = tx.send(());
            }
            return;
        }
    };
    let local_cfg = match load_local_config(&config_path, local_config_path.as_deref()) {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("Failed to load local server config: {e}");
            if let Some(tx) = ready {
                let _ = tx.send(());
            }
            return;
        }
    };

    let port = resolve_port(&shared_cfg, &local_cfg, NodeRole::Server);
    let ip = match resolve_bind_ip(shared_cfg.server.ip.as_deref()) {
        Ok(ip) => ip,
        Err(e) => {
            eprintln!("Failed to resolve local IP: {e}");
            if let Some(tx) = ready {
                let _ = tx.send(());
            }
            return;
        }
    };

    if let Err(e) = register_server_config(&config_path, ip, port) {
        eprintln!("Failed to register server IP in config {:?}: {e}", config_path);
    }

    let state = ServerState::default();
    let app = setup_routes_with_state(state);

    let listener = match TcpListener::bind((ip, port)).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("Failed to bind server on {ip}:{port}: {e}");
            if let Some(tx) = ready {
                let _ = tx.send(());
            }
            return;
        }
    };

    if let Some(tx) = ready {
        let _ = tx.send(());
    }

    if let Err(e) = axum::serve(listener, app).await {
        eprintln!("Server error: {e}");
    }
}
