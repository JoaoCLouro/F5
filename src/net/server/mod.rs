pub mod broker;
pub mod routes;
pub mod store;

use crate::config::{
    NodeRole, load_local_config, load_toml_config, register_server_config, resolve_bind_ip,
    resolve_port,
};
use crate::protocol::sync::{NetInfo, User};
use crate::sync::STATE_DIR_NAME;
use axum::extract::FromRef;
use dashmap::DashMap;
use routes::setup_routes_with_state;
use std::{path::PathBuf, sync::Arc};
use store::BrokerStore;
use tokio::net::TcpListener;

pub type UserPool = Arc<DashMap<String, (User, User)>>;
pub type ClientPool = Arc<DashMap<String, NetInfo>>;

#[derive(Clone)]
pub struct ServerState {
    pub users: UserPool,
    pub clients: ClientPool,
    pub broker: Arc<BrokerStore>,
    pub protocol_port: u16,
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
            users: Arc::new(DashMap::new()),
            clients: Arc::new(DashMap::new()),
            broker,
            protocol_port: 0,
        }
    }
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

impl FromRef<ServerState> for Arc<BrokerStore> {
    fn from_ref(state: &ServerState) -> Self {
        Arc::clone(&state.broker)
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
            eprintln!("Failed to open broker store at {:?}: {e}", state_dir);
            if let Some(tx) = ready {
                let _ = tx.send(());
            }
            return;
        }
    };

    // Bind the persistent bidirectional protocol listener alongside the HTTP API.
    let requested_proto_port = shared_cfg
        .server
        .protocol_port
        .unwrap_or_else(|| port.saturating_add(1));
    let proto_listener = match TcpListener::bind((ip, requested_proto_port)).await {
        Ok(l) => l,
        Err(_) => match TcpListener::bind((ip, 0)).await {
            Ok(l) => l,
            Err(e) => {
                eprintln!("Failed to bind protocol listener on {ip}: {e}");
                if let Some(tx) = ready {
                    let _ = tx.send(());
                }
                return;
            }
        },
    };
    let actual_proto_port = proto_listener
        .local_addr()
        .map(|a| a.port())
        .unwrap_or(requested_proto_port);

    let state = ServerState {
        users: Arc::new(DashMap::new()),
        clients: Arc::new(DashMap::new()),
        broker: Arc::clone(&broker_store),
        protocol_port: actual_proto_port,
    };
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

    let broker_task = tokio::spawn(broker::serve_broker(proto_listener, broker_store));

    if let Some(tx) = ready {
        let _ = tx.send(());
    }

    if let Err(e) = axum::serve(listener, app).await {
        eprintln!("Server error: {e}");
    }
    broker_task.abort();
}
