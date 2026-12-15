pub mod routes;

use crate::config::{resolve_env_setting, validate_port};
use crate::protocol::sync::RequestAction;
use local_ip_address::local_ip;
use routes::build_client;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::{
    net::TcpListener,
    sync::mpsc::{Receiver, Sender, channel},
};

#[derive(Debug, Clone)]
pub struct AppState<T> {
    pub tx: Sender<T>,
    pub rx: Arc<Mutex<Option<Receiver<T>>>>,
    pub requests: Arc<Mutex<VecDeque<RequestAction>>>,
}

const DEFAULT_PORT: u16 = 3000;

pub async fn serve_client(config_path: PathBuf) {
    let raw_port = resolve_env_setting(&config_path, "CLIENT_PORT").unwrap_or_default();
    let port = validate_port(&raw_port, DEFAULT_PORT);

    let ip = match local_ip() {
        Ok(ip) => ip,
        Err(e) => {
            eprintln!("Failed to resolve local IP: {e}");
            return;
        }
    };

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
            return;
        }
    };

    if let Err(e) = axum::serve(listener, app).await {
        eprintln!("Client server error: {e}");
    }
}
