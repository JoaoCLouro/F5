pub mod routes;

use crate::config::{resolve_env_setting, validate_port};
use crate::protocol::sync::User;
use dashmap::DashMap;
use local_ip_address::local_ip;
use routes::setup_routes;
use std::{path::PathBuf, sync::Arc};
use tokio::net::TcpListener;

pub type UserPool = Arc<DashMap<String, (User, User)>>;

const DEFAULT_PORT: u16 = 8080;

pub async fn build_server(config_path: PathBuf) {
    let raw_port = resolve_env_setting(&config_path, "SERVER_PORT").unwrap_or_default();
    let port = validate_port(&raw_port, DEFAULT_PORT);

    let ip = match local_ip() {
        Ok(ip) => ip,
        Err(e) => {
            eprintln!("Failed to resolve local IP: {e}");
            return;
        }
    };

    let pool: UserPool = Arc::new(DashMap::new());
    let app = setup_routes(pool);

    let listener = match TcpListener::bind((ip, port)).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("Failed to bind server on {ip}:{port}: {e}");
            return;
        }
    };

    if let Err(e) = axum::serve(listener, app).await {
        eprintln!("Server error: {e}");
    }
}
