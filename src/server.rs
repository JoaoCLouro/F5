use dashmap::DashMap;
use local_ip_address::local_ip;
use rkyv::{Archive, Deserialize, Serialize};
use tokio::net::TcpListener;

use std::{path::PathBuf, sync::Arc};

use crate::types::EventLog;
use server_routes::setup_routes;

pub mod server_routes;

#[derive(Debug, Clone, Hash, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct User {
    pub net: NetInfo,
    pub path: String,
}

#[derive(Debug, Clone, Hash, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct NetInfo {
    pub ip: String,
    pub port: u16,
}

#[derive(Debug, Clone, Hash, Archive, Serialize, Deserialize)]
pub struct RequestInfo {
    pub hash: String,
    pub event: EventLog,
}

type UserPool = Arc<DashMap<String, (User, User)>>;

const DEFAULT_PORT: u16 = 8080;

pub async fn build_server(config_path: PathBuf) {
    let _ = dotenvy::from_path_override(&config_path);
    let port = validate_port(&dotenv::var("SERVER_PORT").unwrap_or_default());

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

fn validate_port(s: &str) -> u16 {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return DEFAULT_PORT;
    }

    match trimmed.parse::<u16>() {
        Ok(0) => DEFAULT_PORT,
        Ok(port) => port,
        Err(_) => DEFAULT_PORT,
    }
}
