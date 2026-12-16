use crate::config::{NodeRole, load_watch_ignore_patterns, resolve_node_role};
use crate::daemon::{DaemonState, ServiceRuntime, WatchEntry, shutdown_subsystems};
use crate::net::client::serve_client;
use crate::net::server::build_server;
use crate::protocol::ipc::{ControlRequest, ControlResponse, codec};
use crate::protocol::{decode_rkyv, encode_rkyv};
use crate::sync::watcher::{DirectoryWatcher, bridge_watcher_events};
use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UnixStream;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio_util::codec::{Framed, LengthDelimitedCodec};

type BoxError = Box<dyn std::error::Error + Send + Sync>;
type ControlFramed = Framed<UnixStream, LengthDelimitedCodec>;

async fn send_response(
    framed: &mut ControlFramed,
    response: &ControlResponse,
) -> Result<(), BoxError> {
    let bytes = encode_rkyv(response).map_err(|e| format!("Failed to serialize response: {e}"))?;
    framed.send(Bytes::copy_from_slice(&bytes)).await?;
    Ok(())
}

pub(crate) async fn handle_client(
    stream: UnixStream,
    state: Arc<DaemonState>,
    shutdown_tx: mpsc::Sender<()>,
) -> Result<(), BoxError> {
    let mut framed = Framed::new(stream, codec());

    loop {
        let bytes = match framed.next().await {
            None => break,
            Some(Ok(bytes)) => bytes,
            Some(Err(e)) => {
                let _ = send_response(
                    &mut framed,
                    &ControlResponse::Err(format!("Invalid frame: {e}")),
                )
                .await;
                return Err(e.into());
            }
        };

        let req = match decode_rkyv::<ControlRequest>(&bytes) {
            Ok(req) => req,
            Err(msg) => {
                send_response(
                    &mut framed,
                    &ControlResponse::Err(format!("Invalid request archive: {msg}")),
                )
                .await?;
                continue;
            }
        };

        let (response, should_shutdown) = dispatch_request(req, &state).await;
        send_response(&mut framed, &response).await?;

        if should_shutdown {
            let _ = shutdown_tx.send(()).await;
            break;
        }
    }

    Ok(())
}

async fn dispatch_request(req: ControlRequest, state: &DaemonState) -> (ControlResponse, bool) {
    match req {
        ControlRequest::Init {
            config_path,
            local_config_path,
            node_type,
        } => (
            handle_init(state, config_path, local_config_path, node_type).await,
            false,
        ),

        ControlRequest::Watch {
            source,
            destination,
            config_path,
            debounce_ms,
        } => (
            handle_watch(state, source, destination, config_path, debounce_ms).await,
            false,
        ),

        ControlRequest::Stop {
            source: None,
            destination: None,
        } => {
            shutdown_subsystems(state).await;
            (ControlResponse::Ok("Shutting down daemon".into()), true)
        }

        ControlRequest::Stop {
            source,
            destination,
        } => (handle_stop(state, source, destination).await, false),
    }
}

async fn handle_init(
    state: &DaemonState,
    config_path: String,
    local_config_path: Option<String>,
    node_type: Option<String>,
) -> ControlResponse {
    let cfg = PathBuf::from(&config_path);
    let local_cfg = local_config_path.map(PathBuf::from);
    let role = match resolve_node_role(&cfg, local_cfg.as_deref(), node_type.as_deref()) {
        Ok(role) => role,
        Err(msg) => return ControlResponse::Err(msg),
    };

    let mut guard = state.runtime.lock().await;
    if let Some(prev) = guard.take() {
        prev.handler.abort();
        let _ = prev.handler.await;
    }

    if role == NodeRole::Server {
        state.watchers.clear();
        state.dbs.clear();
    }

    let cfg_for_task = cfg.clone();
    let (ready_tx, ready_rx) = oneshot::channel();
    let handler = match role {
        NodeRole::Client => tokio::spawn(serve_client(cfg_for_task, local_cfg, Some(ready_tx))),
        NodeRole::Server => tokio::spawn(build_server(cfg_for_task, local_cfg, Some(ready_tx))),
    };
    let _ = ready_rx.await;

    *guard = Some(ServiceRuntime {
        role,
        handler,
        _config: cfg,
    });
    ControlResponse::Ok(format!("Initialized {role} with {config_path}"))
}

async fn handle_watch(
    state: &DaemonState,
    source: String,
    destination: String,
    config_path: String,
    debounce_ms: u64,
) -> ControlResponse {
    let active_role = state.runtime.lock().await.as_ref().map(|r| r.role);
    if active_role == Some(NodeRole::Server) {
        return ControlResponse::Err("Server mode only supports `init` and `stop`".into());
    }

    let key = (source.clone(), destination.clone());
    if state.watchers.contains_key(&key) {
        return ControlResponse::Err(format!("Already watching {source} -> {destination}"));
    }

    let ignore_patterns = match load_watch_ignore_patterns(&PathBuf::from(&config_path)) {
        Ok(patterns) => patterns,
        Err(e) => return ControlResponse::Err(format!("Failed to load config: {e}")),
    };

    match DirectoryWatcher::spawn(PathBuf::from(&source), ignore_patterns.clone()) {
        Ok((watcher, rx)) => {
            let reply = format!("Watching {source} -> {destination}");
            state.watchers.insert(
                key,
                WatchEntry {
                    _watcher: watcher,
                    sync_lock: Arc::new(Mutex::new(())),
                },
            );
            let tx = state.fs_tx.clone();
            tokio::task::spawn_blocking(move || {
                bridge_watcher_events(
                    rx,
                    tx,
                    source,
                    destination,
                    ignore_patterns,
                    Duration::from_millis(debounce_ms),
                );
            });
            ControlResponse::Ok(reply)
        }
        Err(e) => ControlResponse::Err(format!("Failed to watch {source}: {e}")),
    }
}

async fn handle_stop(
    state: &DaemonState,
    source: Option<String>,
    destination: Option<String>,
) -> ControlResponse {
    let active_role = state.runtime.lock().await.as_ref().map(|r| r.role);
    if active_role == Some(NodeRole::Server) {
        return ControlResponse::Err("Server mode only supports `init` and `stop`".into());
    }

    let mut removed = 0usize;
    state.watchers.retain(|(src, dst), _| {
        let matches = match (source.as_deref(), destination.as_deref()) {
            (Some(s), Some(d)) => src == s && dst == d,
            (Some(s), None) => src == s,
            (None, Some(d)) => dst == d,
            (None, None) => true,
        };
        if matches {
            removed += 1;
        }
        !matches
    });

    if removed == 0 {
        ControlResponse::Err("No matching active watchers found".into())
    } else {
        ControlResponse::Ok(format!("Stopped {removed} watcher(s)"))
    }
}
