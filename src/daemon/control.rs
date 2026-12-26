use crate::config::{NodeRole, load_toml_config, load_watch_ignore_patterns, resolve_node_role};
use crate::daemon::{DaemonState, ServiceRuntime, WatchEntry, shutdown_subsystems};
use crate::net::client::serve_client_with_session;
use crate::net::client::session::ClientSession;
use crate::net::server::build_server;
use crate::protocol::ipc::{ControlRequest, ControlResponse, codec};
use crate::protocol::wire::FolderAcl;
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

        ControlRequest::PairCreate {
            path,
            acl,
            ttl_secs,
            config_path,
        } => (
            handle_pair_create(state, path, acl, ttl_secs, config_path).await,
            false,
        ),

        ControlRequest::PairJoin {
            token,
            path,
            config_path,
        } => (
            handle_pair_join(state, token, path, config_path).await,
            false,
        ),

        ControlRequest::PairPending => (handle_pair_pending(state).await, false),

        ControlRequest::PairApprove {
            req_id,
            path,
            config_path,
        } => (
            handle_pair_approve(state, req_id, path, config_path).await,
            false,
        ),

        ControlRequest::PairReject { req_id } => (handle_pair_reject(state, req_id).await, false),

        ControlRequest::PairRequest {
            target_node_id,
            folder_id,
            acl,
            ttl_secs,
        } => (
            handle_pair_request(state, target_node_id, folder_id, acl, ttl_secs).await,
            false,
        ),

        ControlRequest::Discover { ttl_secs } => (handle_discover(state, ttl_secs).await, false),

        ControlRequest::PauseFolder { folder_id } => (handle_pause(state, folder_id).await, false),

        ControlRequest::ResumeFolder { folder_id } => {
            (handle_resume(state, folder_id).await, false)
        }

        ControlRequest::Unpair { folder_id } => (handle_unpair(state, folder_id).await, false),

        ControlRequest::Status => (handle_status(state).await, false),
    }
}

/// Ensures the daemon is in client mode and returns the active broker `ClientSession`.
async fn require_session(state: &DaemonState) -> Result<ClientSession, ControlResponse> {
    let active_role = state.runtime.lock().await.as_ref().map(|r| r.role);
    if active_role == Some(NodeRole::Server) {
        return Err(ControlResponse::Err(
            "Server mode only supports `init` and `stop`".into(),
        ));
    }
    state
        .session
        .read()
        .await
        .clone()
        .ok_or_else(|| ControlResponse::Err("Not connected to a broker server".into()))
}

/// Handles Mode A invite creation and binds the new `FolderID` to the local directory.
async fn handle_pair_create(
    state: &DaemonState,
    path: String,
    acl: String,
    ttl_secs: u64,
    config_path: String,
) -> ControlResponse {
    let session = match require_session(state).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    let parsed_acl = match FolderAcl::parse(&acl) {
        Ok(a) => a,
        Err(e) => return ControlResponse::Err(e),
    };
    let strategy = load_toml_config(&PathBuf::from(&config_path))
        .map(|c| c.conflict_strategy)
        .unwrap_or(crate::protocol::sync::ConflictStrategy::NewerWins);

    match session
        .create_invite(PathBuf::from(&path), parsed_acl, ttl_secs, strategy)
        .await
    {
        Ok((token, folder_id, expires_at)) => ControlResponse::Ok(format!(
            "Invite created\ntoken: {token}\nfolder_id: {folder_id}\nexpires_at: {expires_at}"
        )),
        Err(e) => ControlResponse::Err(e.to_string()),
    }
}

/// Handles Mode A invite redemption and initiates catch-up for the local directory.
async fn handle_pair_join(
    state: &DaemonState,
    token: String,
    path: String,
    config_path: String,
) -> ControlResponse {
    let session = match require_session(state).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    let strategy = load_toml_config(&PathBuf::from(&config_path))
        .map(|c| c.conflict_strategy)
        .unwrap_or(crate::protocol::sync::ConflictStrategy::NewerWins);

    match session
        .redeem_invite(&token, PathBuf::from(&path), strategy)
        .await
    {
        Ok((folder_id, acl)) => ControlResponse::Ok(format!(
            "Paired folder {folder_id} -> {path} [acl={}]",
            acl.as_str()
        )),
        Err(e) => ControlResponse::Err(e.to_string()),
    }
}

/// Lists pending Mode B pairing requests targeting this client node.
async fn handle_pair_pending(state: &DaemonState) -> ControlResponse {
    let session = match require_session(state).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    match session.list_pending().await {
        Ok(list) if list.is_empty() => ControlResponse::Ok("No pending pairing requests.".into()),
        Ok(list) => {
            let lines: Vec<String> = list
                .into_iter()
                .map(|r| {
                    format!(
                        "{} from={} folder={} acl={} expires_at={}",
                        r.req_id,
                        r.from_node_id,
                        r.folder_id,
                        r.acl.as_str(),
                        r.expires_at
                    )
                })
                .collect();
            ControlResponse::Ok(lines.join("\n"))
        }
        Err(e) => ControlResponse::Err(e.to_string()),
    }
}

/// Approves a pending Mode B pairing request and binds the folder locally.
async fn handle_pair_approve(
    state: &DaemonState,
    req_id: String,
    path: String,
    config_path: String,
) -> ControlResponse {
    let session = match require_session(state).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    let strategy = load_toml_config(&PathBuf::from(&config_path))
        .map(|c| c.conflict_strategy)
        .unwrap_or(crate::protocol::sync::ConflictStrategy::NewerWins);

    match session
        .approve_pair(&req_id, PathBuf::from(&path), strategy)
        .await
    {
        Ok((folder_id, acl)) => ControlResponse::Ok(format!(
            "Approved {req_id}: folder {folder_id} -> {path} [acl={}]",
            acl.as_str()
        )),
        Err(e) => ControlResponse::Err(e.to_string()),
    }
}

/// Rejects a pending Mode B pairing request by ID.
async fn handle_pair_reject(state: &DaemonState, req_id: String) -> ControlResponse {
    let session = match require_session(state).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    match session.reject_pair(&req_id).await {
        Ok(id) => ControlResponse::Ok(format!("Rejected pairing request {id}")),
        Err(e) => ControlResponse::Err(e.to_string()),
    }
}

/// Queues a targeted Mode B pairing request for a discoverable peer `NodeID`.
async fn handle_pair_request(
    state: &DaemonState,
    target_node_id: String,
    folder_id: String,
    acl: String,
    ttl_secs: u64,
) -> ControlResponse {
    let session = match require_session(state).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    let parsed_acl = match FolderAcl::parse(&acl) {
        Ok(a) => a,
        Err(e) => return ControlResponse::Err(e),
    };
    match session
        .pair_request(target_node_id, folder_id, parsed_acl, ttl_secs)
        .await
    {
        Ok((req_id, expires_at)) => ControlResponse::Ok(format!(
            "Pairing request queued: req_id={req_id} expires_at={expires_at}"
        )),
        Err(e) => ControlResponse::Err(e.to_string()),
    }
}

/// Enables this node's scoped discoverability window on the broker server.
async fn handle_discover(state: &DaemonState, ttl_secs: u64) -> ControlResponse {
    let session = match require_session(state).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    match session.set_discoverable(ttl_secs).await {
        Ok(expires_at) => ControlResponse::Ok(format!(
            "Node {} is discoverable until {expires_at}",
            session.node_id()
        )),
        Err(e) => ControlResponse::Err(e.to_string()),
    }
}

/// Pauses sync for one local `FolderID` without affecting other folders or the broker stream.
async fn handle_pause(state: &DaemonState, folder_id: String) -> ControlResponse {
    let session = match require_session(state).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    match session.pause_folder(&folder_id) {
        Ok(()) => ControlResponse::Ok(format!("Paused folder {folder_id}")),
        Err(e) => ControlResponse::Err(e.to_string()),
    }
}

/// Resumes sync for a paused `FolderID` and triggers catch-up from the server.
async fn handle_resume(state: &DaemonState, folder_id: String) -> ControlResponse {
    let session = match require_session(state).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    match session.resume_folder(&folder_id).await {
        Ok(()) => ControlResponse::Ok(format!("Resumed folder {folder_id}")),
        Err(e) => ControlResponse::Err(e.to_string()),
    }
}

/// Detaches a `FolderID` locally and revokes this node's membership on the broker server.
async fn handle_unpair(state: &DaemonState, folder_id: String) -> ControlResponse {
    let session = match require_session(state).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    match session.unpair_folder(&folder_id).await {
        Ok(()) => ControlResponse::Ok(format!("Unpaired folder {folder_id}")),
        Err(e) => ControlResponse::Err(e.to_string()),
    }
}

/// Reports the daemon's active role, watcher count, `NodeID`, broker connection, and paired folders.
async fn handle_status(state: &DaemonState) -> ControlResponse {
    let role = state
        .runtime
        .lock()
        .await
        .as_ref()
        .map(|r| r.role.to_string())
        .unwrap_or_else(|| "uninitialized".into());
    let watchers = state.watchers.len();
    let session_info = match state.session.read().await.clone() {
        Some(s) => format!("\n{}", s.status_summary()),
        None => "\nbroker: disconnected".into(),
    };
    ControlResponse::Ok(format!("role: {role}\nwatchers: {watchers}{session_info}"))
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

    *state.session.write().await = None;
    if role == NodeRole::Server {
        state.watchers.clear();
        state.dbs.clear();
    }

    let cfg_for_task = cfg.clone();
    let (ready_tx, ready_rx) = oneshot::channel();
    let session_slot = Arc::clone(&state.session);
    let dbs_for_client = Arc::clone(&state.dbs);
    let handler = match role {
        NodeRole::Client => tokio::spawn(serve_client_with_session(
            cfg_for_task,
            local_cfg,
            Some(ready_tx),
            Some(session_slot),
            Some(dbs_for_client),
        )),
        NodeRole::Server => tokio::spawn(build_server(cfg_for_task, local_cfg, Some(ready_tx))),
    };
    match ready_rx.await {
        Ok(Ok(())) => {}
        Ok(Err(msg)) => return ControlResponse::Err(msg),
        Err(_) => return ControlResponse::Err(format!("{role} stopped before it was ready")),
    }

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
