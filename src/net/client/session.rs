//! Client-side outbound protocol session and local folder state management.
//!
//! Connects to the server broker, performs the Ed25519 challenge-response handshake, maintains
//! heartbeats, exposes RPC helpers for pairing, lifecycle management, and preconditioned pushes,
//! persists strictly local `FolderID -> local_root_path` mappings, and applies incoming remote
//! mutations and reconciliation plans using authenticated blob transfers and echo suppression.

use crate::config::identity::client_id_hex;
use crate::error::SyncerError;
use crate::protocol::sync::ConflictStrategy;
use crate::protocol::wire::{
    DEFAULT_HEARTBEAT_INTERVAL_SECS, FolderAcl, FolderSummary, LocalFolderState, ManifestEntry,
    MutationEnvelope, PROTOCOL_VERSION, PendingPairNotice, WireFrame, auth_signing_message,
    normalize_rel_path, wire_codec,
};
use crate::protocol::{decode_rkyv, encode_rkyv};
use crate::sync::apply::{EchoSuppressor, apply_mutation};
use crate::sync::hash::{sha256_bytes, sha256_file};
use crate::sync::should_ignore_path;
use bytes::Bytes;
use dashmap::DashMap;
use ed25519_dalek::{Signer, SigningKey};
use futures::{SinkExt, StreamExt};
use rustls::ClientConfig;
use rustls::pki_types::ServerName;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, RwLock, mpsc, oneshot};
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
};
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use walkdir::WalkDir;

/// Bidirectional client frame transport over either length-delimited TCP or `wss://`.
enum ClientTransport {
    Tcp(Framed<TcpStream, LengthDelimitedCodec>),
    Ws(Box<WebSocketStream<MaybeTlsStream<TcpStream>>>),
}

impl ClientTransport {
    /// Serializes and sends a single `WireFrame`.
    async fn send_wire(&mut self, frame: &WireFrame) -> Result<(), SyncerError> {
        let encoded = encode_rkyv(frame).map_err(SyncerError::Communication)?;
        let bytes = Bytes::copy_from_slice(&encoded);
        match self {
            ClientTransport::Tcp(framed) => framed
                .send(bytes)
                .await
                .map_err(|e| SyncerError::Communication(format!("Failed to send frame: {e}"))),
            ClientTransport::Ws(ws) => ws
                .send(WsMessage::Binary(bytes))
                .await
                .map_err(|e| SyncerError::Communication(format!("Failed to send WS frame: {e}"))),
        }
    }

    /// Sends a WebSocket-level `Ping` when running over `wss://`, or a `WireFrame::Ping` on TCP.
    async fn send_heartbeat(&mut self) -> Result<(), SyncerError> {
        match self {
            ClientTransport::Tcp(_) => {
                self.send_wire(&WireFrame::Ping {
                    timestamp: now_secs(),
                })
                .await
            }
            ClientTransport::Ws(ws) => ws
                .send(WsMessage::Ping(Bytes::new()))
                .await
                .map_err(|e| SyncerError::Communication(format!("Failed to send WS ping: {e}"))),
        }
    }

    /// Receives and decodes the next `WireFrame`, returning `Ok(None)` on clean EOF.
    async fn recv_wire(&mut self) -> Result<Option<WireFrame>, SyncerError> {
        match self {
            ClientTransport::Tcp(framed) => match framed.next().await {
                None => Ok(None),
                Some(Ok(bytes)) => decode_rkyv::<WireFrame>(&bytes)
                    .map(Some)
                    .map_err(SyncerError::Communication),
                Some(Err(e)) => Err(SyncerError::Communication(format!(
                    "Transport framing error: {e}"
                ))),
            },
            ClientTransport::Ws(ws) => loop {
                match ws.next().await {
                    None => return Ok(None),
                    Some(Ok(WsMessage::Binary(bytes))) => {
                        return decode_rkyv::<WireFrame>(&bytes)
                            .map(Some)
                            .map_err(SyncerError::Communication);
                    }
                    Some(Ok(WsMessage::Ping(payload))) => {
                        let _ = ws.send(WsMessage::Pong(payload)).await;
                    }
                    Some(Ok(WsMessage::Pong(_))) | Some(Ok(WsMessage::Frame(_))) => continue,
                    Some(Ok(WsMessage::Close(_))) => return Ok(None),
                    Some(Ok(WsMessage::Text(_))) => {
                        return Err(SyncerError::Communication(
                            "Expected binary WebSocket frame".into(),
                        ));
                    }
                    Some(Err(e)) => {
                        return Err(SyncerError::Communication(format!("WebSocket error: {e}")));
                    }
                }
            },
        }
    }
}

/// Out-of-band blob transfer transport supporting plaintext HTTP/1.1 or TLS 1.3 HTTPS.
#[derive(Clone)]
enum BlobTransport {
    Http {
        authority: String,
    },
    Https {
        authority: String,
        server_name: ServerName<'static>,
        connector: TlsConnector,
    },
}

impl BlobTransport {
    /// Uploads bytes to `PUT /blobs/{hash}` authenticated with a bearer session token.
    async fn put(&self, hash: &str, bearer_token: &str, payload: &[u8]) -> Result<(), SyncerError> {
        match self {
            BlobTransport::Http { authority } => {
                let mut stream = TcpStream::connect(authority).await.map_err(|e| {
                    SyncerError::Communication(format!("Failed to connect for blob upload: {e}"))
                })?;
                blob_put_on_stream(&mut stream, authority, hash, bearer_token, payload).await
            }
            BlobTransport::Https {
                authority,
                server_name,
                connector,
            } => {
                let tcp = TcpStream::connect(authority).await.map_err(|e| {
                    SyncerError::Communication(format!(
                        "Failed to connect for TLS blob upload: {e}"
                    ))
                })?;
                let mut tls = connector
                    .connect(server_name.clone(), tcp)
                    .await
                    .map_err(|e| {
                        SyncerError::Communication(format!("TLS handshake failed: {e}"))
                    })?;
                blob_put_on_stream(&mut tls, authority, hash, bearer_token, payload).await
            }
        }
    }

    /// Downloads bytes from `GET /blobs/{hash}` with bearer auth and verifies SHA-256.
    async fn get(&self, hash: &str, bearer_token: &str) -> Result<Vec<u8>, SyncerError> {
        match self {
            BlobTransport::Http { authority } => {
                let mut stream = TcpStream::connect(authority).await.map_err(|e| {
                    SyncerError::Communication(format!("Failed to connect for blob download: {e}"))
                })?;
                blob_get_on_stream(&mut stream, authority, hash, bearer_token).await
            }
            BlobTransport::Https {
                authority,
                server_name,
                connector,
            } => {
                let tcp = TcpStream::connect(authority).await.map_err(|e| {
                    SyncerError::Communication(format!(
                        "Failed to connect for TLS blob download: {e}"
                    ))
                })?;
                let mut tls = connector
                    .connect(server_name.clone(), tcp)
                    .await
                    .map_err(|e| {
                        SyncerError::Communication(format!("TLS handshake failed: {e}"))
                    })?;
                blob_get_on_stream(&mut tls, authority, hash, bearer_token).await
            }
        }
    }
}

static OP_SEQ: AtomicU64 = AtomicU64::new(0);
const RPC_TIMEOUT: Duration = Duration::from_secs(10);

/// Handle to an authenticated client protocol session with a broker server.
/// Cloning shares the same underlying connection and local folder state.
#[derive(Clone)]
pub struct ClientSession {
    inner: Arc<SessionInner>,
}

/// Shared internal state for a `ClientSession`, referenced weakly by the IO loop so
/// dropping the last external handle closes the socket cleanly.
struct SessionInner {
    node_id: String,
    blob: BlobTransport,
    server_proto_addr: String,
    folders_path: PathBuf,
    folders: DashMap<String, LocalFolderState>,
    echo: EchoSuppressor,
    local_dbs: RwLock<Option<Arc<DashMap<PathBuf, sled::Db>>>>,
    session_token: RwLock<Option<String>>,
    connected: AtomicBool,
    out_tx: mpsc::Sender<WireFrame>,
    rpc_lock: Mutex<()>,
    rpc_waiter: Mutex<Option<oneshot::Sender<Result<WireFrame, String>>>>,
    link_waiter: Mutex<Option<oneshot::Sender<Result<WireFrame, String>>>>,
    unpair_waiter: Mutex<Option<oneshot::Sender<Result<WireFrame, String>>>>,
    pending_notices: DashMap<String, PendingPairNotice>,
}

impl ClientSession {
    /// Connects to the server broker over plaintext TCP, completes the Ed25519 challenge-response
    /// handshake, spawns the bidirectional reader/writer/heartbeat tasks, and resumes active folders.
    pub async fn connect(
        server_http_authority: String,
        server_proto_addr: String,
        signing_key: SigningKey,
        folders_path: PathBuf,
    ) -> Result<Self, SyncerError> {
        let stream = TcpStream::connect(&server_proto_addr).await.map_err(|e| {
            SyncerError::Communication(format!(
                "Failed to connect to broker at {server_proto_addr}: {e}"
            ))
        })?;
        let transport = ClientTransport::Tcp(Framed::new(stream, wire_codec()));
        let blob = BlobTransport::Http {
            authority: server_http_authority,
        };
        Self::finish_connect(
            transport,
            blob,
            server_proto_addr,
            signing_key,
            folders_path,
        )
        .await
    }

    /// Connects to the server broker over TLS 1.3 WebSocket (`wss://<server>/ws`) and transfers
    /// content-addressed blobs over TLS 1.3 HTTPS on the same server authority.
    pub async fn connect_wss(
        ws_url: String,
        server_https_authority: String,
        tls_client_config: Arc<ClientConfig>,
        server_name: ServerName<'static>,
        signing_key: SigningKey,
        folders_path: PathBuf,
    ) -> Result<Self, SyncerError> {
        let connector = TlsConnector::from(Arc::clone(&tls_client_config));
        let (ws_stream, _) = connect_async_tls_with_config(
            &ws_url,
            None,
            false,
            Some(Connector::Rustls(tls_client_config)),
        )
        .await
        .map_err(|e| {
            SyncerError::Communication(format!("Failed to connect WSS to {ws_url}: {e}"))
        })?;
        let transport = ClientTransport::Ws(Box::new(ws_stream));
        let blob = BlobTransport::Https {
            authority: server_https_authority,
            server_name,
            connector,
        };
        Self::finish_connect(transport, blob, ws_url, signing_key, folders_path).await
    }

    /// Shared handshake, state setup, IO loop spawn, and resume sequence for TCP and WSS sessions.
    async fn finish_connect(
        mut transport: ClientTransport,
        blob: BlobTransport,
        server_proto_addr: String,
        signing_key: SigningKey,
        folders_path: PathBuf,
    ) -> Result<Self, SyncerError> {
        let node_id = client_id_hex(&signing_key.verifying_key());
        let (session_token, active_folders) =
            perform_client_handshake(&mut transport, &node_id, &signing_key).await?;

        let folders = load_local_folders(&folders_path);
        let (out_tx, out_rx) = mpsc::channel::<WireFrame>(256);

        let inner = Arc::new(SessionInner {
            node_id,
            blob,
            server_proto_addr,
            folders_path,
            folders,
            echo: EchoSuppressor::new(),
            local_dbs: RwLock::new(None),
            session_token: RwLock::new(Some(session_token)),
            connected: AtomicBool::new(true),
            out_tx: out_tx.clone(),
            rpc_lock: Mutex::new(()),
            rpc_waiter: Mutex::new(None),
            link_waiter: Mutex::new(None),
            unpair_waiter: Mutex::new(None),
            pending_notices: DashMap::new(),
        });

        let session = Self { inner };
        session.spawn_io_loop(transport, out_rx);
        session.resume_known_folders(active_folders).await;
        Ok(session)
    }

    /// Returns this client's Ed25519-derived `NodeID`.
    pub fn node_id(&self) -> &str {
        &self.inner.node_id
    }

    /// Returns `true` while the outbound protocol stream is active.
    pub fn is_connected(&self) -> bool {
        self.inner.connected.load(Ordering::Relaxed)
    }

    /// Returns a handle to this session's echo suppressor for watcher integration.
    pub fn echo_suppressor(&self) -> EchoSuppressor {
        self.inner.echo.clone()
    }

    /// Attaches the daemon's shared `sled` DB cache so remote applies immediately keep
    /// local `base_hash` metadata in sync without racing the watcher debounce window.
    pub async fn attach_local_dbs(&self, dbs: Arc<DashMap<PathBuf, sled::Db>>) {
        *self.inner.local_dbs.write().await = Some(dbs);
    }

    /// Returns a snapshot of all locally mapped folders (`FolderID -> local_root_path`).
    pub fn list_folders(&self) -> Vec<LocalFolderState> {
        self.inner
            .folders
            .iter()
            .map(|e| e.value().clone())
            .collect()
    }

    /// Looks up a single locally mapped folder by its `FolderID`.
    pub fn get_folder(&self, folder_id: &str) -> Option<LocalFolderState> {
        self.inner.folders.get(folder_id).map(|e| e.value().clone())
    }

    /// Finds the locally mapped folder whose root path matches `path` (comparing canonical paths when possible).
    pub fn find_folder_by_path(&self, path: &Path) -> Option<LocalFolderState> {
        let target = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
        self.inner.folders.iter().find_map(|entry| {
            let root = Path::new(&entry.local_root_path);
            let root_canon = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
            if root_canon == target {
                Some(entry.value().clone())
            } else {
                None
            }
        })
    }

    /// Formats a human-readable summary of node identity, broker state, and paired folders.
    pub fn status_summary(&self) -> String {
        let mut lines = vec![
            format!("node_id: {}", self.inner.node_id),
            format!(
                "broker: {} ({})",
                self.inner.server_proto_addr,
                if self.is_connected() {
                    "connected"
                } else {
                    "disconnected"
                }
            ),
            format!("folders: {}", self.inner.folders.len()),
        ];
        for f in self.list_folders() {
            lines.push(format!(
                "  - {} -> {} [acl={}, rev={}, paused={}]",
                f.folder_id,
                f.local_root_path,
                f.acl.as_str(),
                f.last_seen_rev,
                f.paused
            ));
        }
        lines.join("\n")
    }

    /// Mode A: creates a single-use invite token on the server and records local folder mapping.
    pub async fn create_invite(
        &self,
        local_path: PathBuf,
        acl: FolderAcl,
        ttl_secs: u64,
        conflict_strategy: ConflictStrategy,
    ) -> Result<(String, String, u64), SyncerError> {
        let resp = self
            .send_rpc(WireFrame::CreateInvite { acl, ttl_secs })
            .await?;
        match resp {
            WireFrame::InviteCreated {
                token,
                folder_id,
                expires_at,
            } => {
                self.save_folder_mapping(
                    &folder_id,
                    &local_path,
                    FolderAcl::ReadWrite,
                    0,
                    conflict_strategy,
                )?;
                Ok((token, folder_id, expires_at))
            }
            WireFrame::Error { code, message } => {
                Err(SyncerError::Communication(format!("{code:?}: {message}")))
            }
            other => Err(SyncerError::Communication(format!(
                "Unexpected InviteCreated response: {other:?}"
            ))),
        }
    }

    /// Mode A: redeems an invite token, saves local folder mapping, and initiates catch-up.
    pub async fn redeem_invite(
        &self,
        token: &str,
        local_path: PathBuf,
        conflict_strategy: ConflictStrategy,
    ) -> Result<(String, FolderAcl), SyncerError> {
        let _guard = self.inner.rpc_lock.lock().await;
        let (tx, rx) = oneshot::channel();
        *self.inner.link_waiter.lock().await = Some(tx);
        if let Err(e) = self
            .inner
            .out_tx
            .send(WireFrame::RedeemInvite {
                token: token.to_string(),
            })
            .await
        {
            *self.inner.link_waiter.lock().await = None;
            return Err(SyncerError::Communication(format!(
                "Failed to send RedeemInvite: {e}"
            )));
        }

        let resp = await_waiter(rx, &self.inner.link_waiter).await?;
        drop(_guard);

        match resp {
            WireFrame::FolderLinked { folder_id, acl, .. } => {
                self.save_folder_mapping(&folder_id, &local_path, acl, 0, conflict_strategy)?;
                let _ = self
                    .inner
                    .out_tx
                    .send(WireFrame::Resume {
                        folder_id: folder_id.clone(),
                        last_seen_rev: 0,
                    })
                    .await;
                Ok((folder_id, acl))
            }
            WireFrame::Error { code, message } => {
                Err(SyncerError::Communication(format!("{code:?}: {message}")))
            }
            other => Err(SyncerError::Communication(format!(
                "Unexpected RedeemInvite response: {other:?}"
            ))),
        }
    }

    /// Mode B: enables scoped discoverability for `ttl_secs`.
    pub async fn set_discoverable(&self, ttl_secs: u64) -> Result<u64, SyncerError> {
        match self
            .send_rpc(WireFrame::SetDiscoverable { ttl_secs })
            .await?
        {
            WireFrame::DiscoverableAck { expires_at } => Ok(expires_at),
            WireFrame::Error { code, message } => {
                Err(SyncerError::Communication(format!("{code:?}: {message}")))
            }
            other => Err(SyncerError::Communication(format!(
                "Unexpected DiscoverableAck response: {other:?}"
            ))),
        }
    }

    /// Mode B: sends a targeted pairing request.
    pub async fn pair_request(
        &self,
        target_node_id: String,
        folder_id: String,
        acl: FolderAcl,
        ttl_secs: u64,
    ) -> Result<(String, u64), SyncerError> {
        match self
            .send_rpc(WireFrame::PairRequest {
                target_node_id,
                folder_id,
                acl,
                ttl_secs,
            })
            .await?
        {
            WireFrame::RequestQueued { req_id, expires_at } => Ok((req_id, expires_at)),
            WireFrame::Error { code, message } => {
                Err(SyncerError::Communication(format!("{code:?}: {message}")))
            }
            other => Err(SyncerError::Communication(format!(
                "Unexpected RequestQueued response: {other:?}"
            ))),
        }
    }

    /// Mode B: lists pending pairing requests targeting this node.
    pub async fn list_pending(&self) -> Result<Vec<PendingPairNotice>, SyncerError> {
        match self.send_rpc(WireFrame::ListPending).await? {
            WireFrame::PendingList { requests } => {
                for req in &requests {
                    self.inner
                        .pending_notices
                        .insert(req.req_id.clone(), req.clone());
                }
                Ok(requests)
            }
            WireFrame::Error { code, message } => {
                Err(SyncerError::Communication(format!("{code:?}: {message}")))
            }
            other => Err(SyncerError::Communication(format!(
                "Unexpected PendingList response: {other:?}"
            ))),
        }
    }

    /// Mode B: approves a pending pairing request and binds the folder locally.
    pub async fn approve_pair(
        &self,
        req_id: &str,
        local_path: PathBuf,
        conflict_strategy: ConflictStrategy,
    ) -> Result<(String, FolderAcl), SyncerError> {
        let _guard = self.inner.rpc_lock.lock().await;
        let (tx, rx) = oneshot::channel();
        *self.inner.link_waiter.lock().await = Some(tx);
        if let Err(e) = self
            .inner
            .out_tx
            .send(WireFrame::ApprovePair {
                req_id: req_id.to_string(),
            })
            .await
        {
            *self.inner.link_waiter.lock().await = None;
            return Err(SyncerError::Communication(format!(
                "Failed to send ApprovePair: {e}"
            )));
        }

        let resp = await_waiter(rx, &self.inner.link_waiter).await?;
        drop(_guard);

        match resp {
            WireFrame::FolderLinked { folder_id, acl, .. } => {
                self.inner.pending_notices.remove(req_id);
                self.save_folder_mapping(&folder_id, &local_path, acl, 0, conflict_strategy)?;
                let _ = self
                    .inner
                    .out_tx
                    .send(WireFrame::Resume {
                        folder_id: folder_id.clone(),
                        last_seen_rev: 0,
                    })
                    .await;
                Ok((folder_id, acl))
            }
            WireFrame::Error { code, message } => {
                Err(SyncerError::Communication(format!("{code:?}: {message}")))
            }
            other => Err(SyncerError::Communication(format!(
                "Unexpected ApprovePair response: {other:?}"
            ))),
        }
    }

    /// Mode B: rejects a pending pairing request.
    pub async fn reject_pair(&self, req_id: &str) -> Result<String, SyncerError> {
        match self
            .send_rpc(WireFrame::RejectPair {
                req_id: req_id.to_string(),
            })
            .await?
        {
            WireFrame::PairRejected { req_id } => {
                self.inner.pending_notices.remove(&req_id);
                Ok(req_id)
            }
            WireFrame::Error { code, message } => {
                Err(SyncerError::Communication(format!("{code:?}: {message}")))
            }
            other => Err(SyncerError::Communication(format!(
                "Unexpected RejectPair response: {other:?}"
            ))),
        }
    }

    /// Pauses sync for a single folder without tearing down the connection.
    pub fn pause_folder(&self, folder_id: &str) -> Result<(), SyncerError> {
        let mut entry = self.inner.folders.get_mut(folder_id).ok_or_else(|| {
            SyncerError::ValidationError(format!("Unknown local folder {folder_id}"))
        })?;
        entry.paused = true;
        drop(entry);
        persist_local_folders(&self.inner.folders_path, &self.inner.folders)
    }

    /// Resumes sync for a paused folder and requests missed ops from the server.
    pub async fn resume_folder(&self, folder_id: &str) -> Result<(), SyncerError> {
        let last_seen_rev = {
            let mut entry = self.inner.folders.get_mut(folder_id).ok_or_else(|| {
                SyncerError::ValidationError(format!("Unknown local folder {folder_id}"))
            })?;
            entry.paused = false;
            entry.last_seen_rev
        };
        persist_local_folders(&self.inner.folders_path, &self.inner.folders)?;
        self.inner
            .out_tx
            .send(WireFrame::Resume {
                folder_id: folder_id.to_string(),
                last_seen_rev,
            })
            .await
            .map_err(|e| SyncerError::Communication(format!("Failed to send Resume: {e}")))?;
        Ok(())
    }

    /// Unpairs a folder locally and revokes membership on the server.
    pub async fn unpair_folder(&self, folder_id: &str) -> Result<(), SyncerError> {
        let _guard = self.inner.rpc_lock.lock().await;
        let (tx, rx) = oneshot::channel();
        *self.inner.unpair_waiter.lock().await = Some(tx);
        if let Err(e) = self
            .inner
            .out_tx
            .send(WireFrame::Unpair {
                folder_id: folder_id.to_string(),
            })
            .await
        {
            *self.inner.unpair_waiter.lock().await = None;
            return Err(SyncerError::Communication(format!(
                "Failed to send Unpair: {e}"
            )));
        }

        let resp = await_waiter(rx, &self.inner.unpair_waiter).await?;
        drop(_guard);

        match resp {
            WireFrame::FolderUnpaired { .. } => {
                self.inner.folders.remove(folder_id);
                persist_local_folders(&self.inner.folders_path, &self.inner.folders)?;
                Ok(())
            }
            WireFrame::Error { code, message } => {
                Err(SyncerError::Communication(format!("{code:?}: {message}")))
            }
            other => Err(SyncerError::Communication(format!(
                "Unexpected Unpair response: {other:?}"
            ))),
        }
    }

    /// Uploads content-addressed bytes (if `new_hash` is present) and sends a preconditioned
    /// `MutationEnvelope`, returning the assigned server revision from `ServerAck`.
    pub async fn push_mutation(
        &self,
        folder_id: &str,
        rel_path: &str,
        base_hash: Option<String>,
        new_bytes: Option<&[u8]>,
        modified_time: u64,
    ) -> Result<u64, SyncerError> {
        let norm_rel = normalize_rel_path(rel_path).map_err(SyncerError::ValidationError)?;
        let (new_hash, size, payload_ref) = match new_bytes {
            Some(bytes) => {
                let hash = sha256_bytes(bytes);
                self.upload_blob(&hash, bytes).await?;
                (Some(hash.clone()), bytes.len() as u64, Some(hash))
            }
            None => (None, 0, None),
        };

        let seq = OP_SEQ.fetch_add(1, Ordering::Relaxed);
        let op_id = format!(
            "{}-{seq}",
            &self.inner.node_id[..8.min(self.inner.node_id.len())]
        );
        let envelope = MutationEnvelope {
            folder_id: folder_id.to_string(),
            op_id,
            rel_path: norm_rel,
            origin_node_id: self.inner.node_id.clone(),
            base_hash,
            new_hash,
            rev: 0,
            size,
            modified_time,
            payload_ref,
        };

        match self.send_rpc(WireFrame::Mutate { envelope }).await? {
            WireFrame::ServerAck { rev, .. } => {
                self.inner.advance_rev(folder_id, rev);
                Ok(rev)
            }
            WireFrame::Error { code, message } => {
                Err(SyncerError::Communication(format!("{code:?}: {message}")))
            }
            other => Err(SyncerError::Communication(format!(
                "Unexpected ServerAck response: {other:?}"
            ))),
        }
    }

    /// Uploads a content-addressed blob to the server using the active bearer session token.
    pub async fn upload_blob(&self, hash: &str, bytes: &[u8]) -> Result<(), SyncerError> {
        let token = self
            .inner
            .session_token
            .read()
            .await
            .clone()
            .ok_or_else(|| SyncerError::Communication("Missing session token".into()))?;
        self.inner.blob.put(hash, &token, bytes).await
    }

    /// Downloads and SHA-256-verifies a content-addressed blob using the active bearer session token.
    pub async fn download_blob(&self, hash: &str) -> Result<Vec<u8>, SyncerError> {
        let token = self
            .inner
            .session_token
            .read()
            .await
            .clone()
            .ok_or_else(|| SyncerError::Communication("Missing session token".into()))?;
        self.inner.blob.get(hash, &token).await
    }

    /// Saves or updates a local `FolderID -> local_root_path` mapping in memory and on disk.
    fn save_folder_mapping(
        &self,
        folder_id: &str,
        local_path: &Path,
        acl: FolderAcl,
        last_seen_rev: u64,
        conflict_strategy: ConflictStrategy,
    ) -> Result<(), SyncerError> {
        let state = LocalFolderState {
            folder_id: folder_id.to_string(),
            local_root_path: local_path.to_string_lossy().into_owned(),
            acl,
            last_seen_rev,
            paused: false,
            conflict_strategy,
        };
        self.inner.folders.insert(folder_id.to_string(), state);
        persist_local_folders(&self.inner.folders_path, &self.inner.folders)
    }

    /// Sends `Resume` for any known unpaused folders whose server revision is ahead of local state.
    async fn resume_known_folders(&self, active_folders: Vec<FolderSummary>) {
        for summary in active_folders {
            if let Some(entry) = self.inner.folders.get(&summary.folder_id)
                && !entry.paused
                && summary.latest_rev > entry.last_seen_rev
            {
                let _ = self
                    .inner
                    .out_tx
                    .send(WireFrame::Resume {
                        folder_id: summary.folder_id,
                        last_seen_rev: entry.last_seen_rev,
                    })
                    .await;
            }
        }
    }

    /// Serializes a single request-reply RPC over the stream so `Error` frames always match the active call.
    async fn send_rpc(&self, frame: WireFrame) -> Result<WireFrame, SyncerError> {
        let _guard = self.inner.rpc_lock.lock().await;
        let (tx, rx) = oneshot::channel();
        *self.inner.rpc_waiter.lock().await = Some(tx);
        if let Err(e) = self.inner.out_tx.send(frame).await {
            *self.inner.rpc_waiter.lock().await = None;
            return Err(SyncerError::Communication(format!(
                "Failed to send protocol frame: {e}"
            )));
        }
        await_waiter(rx, &self.inner.rpc_waiter).await
    }

    /// Spawns the background task driving heartbeats, outbound writes, and incoming frame dispatch.
    fn spawn_io_loop(&self, mut transport: ClientTransport, mut out_rx: mpsc::Receiver<WireFrame>) {
        let weak_inner = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            let mut heartbeat =
                tokio::time::interval(Duration::from_secs(DEFAULT_HEARTBEAT_INTERVAL_SECS));
            heartbeat.tick().await;

            loop {
                tokio::select! {
                    _ = heartbeat.tick() => {
                        if weak_inner.upgrade().is_none() {
                            break;
                        }
                        if transport.send_heartbeat().await.is_err() {
                            break;
                        }
                    }
                    outbound = out_rx.recv() => match outbound {
                        Some(frame) => {
                            if transport.send_wire(&frame).await.is_err() {
                                break;
                            }
                        }
                        None => break,
                    },
                    incoming = transport.recv_wire() => match incoming {
                        Ok(Some(frame)) => {
                            let Some(inner) = weak_inner.upgrade() else {
                                break;
                            };
                            inner.handle_incoming_frame(frame).await;
                        }
                        Ok(None) | Err(_) => break,
                    }
                }
            }

            if let Some(inner) = weak_inner.upgrade() {
                inner.connected.store(false, Ordering::Relaxed);
                // Fail any in-flight waiters immediately so callers don't hang until timeout.
                if let Some(tx) = inner.rpc_waiter.lock().await.take() {
                    let _ = tx.send(Err("Disconnected from broker".into()));
                }
                if let Some(tx) = inner.link_waiter.lock().await.take() {
                    let _ = tx.send(Err("Disconnected from broker".into()));
                }
                if let Some(tx) = inner.unpair_waiter.lock().await.take() {
                    let _ = tx.send(Err("Disconnected from broker".into()));
                }
            }
        });
    }
}

impl SessionInner {
    /// Advances the persisted `last_seen_rev` for `folder_id` if `rev` is newer.
    fn advance_rev(&self, folder_id: &str, rev: u64) {
        if let Some(mut entry) = self.folders.get_mut(folder_id)
            && rev > entry.last_seen_rev
        {
            entry.last_seen_rev = rev;
            drop(entry);
            let _ = persist_local_folders(&self.folders_path, &self.folders);
        }
    }

    /// Resolves whichever RPC waiter is currently awaiting a reply with an error message.
    async fn deliver_error(self: &Arc<Self>, msg: String) {
        if let Some(tx) = self.rpc_waiter.lock().await.take() {
            let _ = tx.send(Err(msg));
            return;
        }
        if let Some(tx) = self.link_waiter.lock().await.take() {
            let _ = tx.send(Err(msg));
            return;
        }
        if let Some(tx) = self.unpair_waiter.lock().await.take() {
            let _ = tx.send(Err(msg));
        }
    }

    /// Handles incoming server frames, separating unsolicited pushes from RPC replies.
    async fn handle_incoming_frame(self: &Arc<Self>, frame: WireFrame) {
        match frame {
            WireFrame::Ping { timestamp } => {
                let _ = self.out_tx.send(WireFrame::Pong { timestamp }).await;
            }
            WireFrame::Pong { .. } => {}

            WireFrame::PendingNotice { notice } => {
                self.pending_notices.insert(notice.req_id.clone(), notice);
            }

            WireFrame::FolderLinked { .. } => {
                if let Some(tx) = self.link_waiter.lock().await.take() {
                    let _ = tx.send(Ok(frame));
                }
            }

            WireFrame::FolderUnpaired {
                ref folder_id,
                ref node_id,
            } => {
                if node_id == &self.node_id {
                    self.folders.remove(folder_id);
                    let _ = persist_local_folders(&self.folders_path, &self.folders);
                }
                if let Some(tx) = self.unpair_waiter.lock().await.take() {
                    let _ = tx.send(Ok(frame));
                }
            }

            WireFrame::ForwardMutate { envelope } => {
                let inner = Arc::clone(self);
                tokio::spawn(async move {
                    inner.apply_and_ack(envelope).await;
                });
            }

            WireFrame::MissedOps {
                folder_id,
                ops,
                latest_rev,
            } => {
                let inner = Arc::clone(self);
                tokio::spawn(async move {
                    for op in ops {
                        inner.apply_and_ack(op).await;
                    }
                    inner.advance_rev(&folder_id, latest_rev);
                });
            }

            WireFrame::RequireManifestReconcile { folder_id, .. } => {
                let inner = Arc::clone(self);
                tokio::spawn(async move {
                    let Some(folder) = inner.folders.get(&folder_id).map(|e| e.value().clone())
                    else {
                        return;
                    };
                    if folder.paused {
                        return;
                    }
                    let root = PathBuf::from(&folder.local_root_path);
                    let entries =
                        tokio::task::spawn_blocking(move || scan_local_manifest(&root, &[]))
                            .await
                            .unwrap_or_default();
                    let _ = inner
                        .out_tx
                        .send(WireFrame::SubmitManifest { folder_id, entries })
                        .await;
                });
            }

            WireFrame::ReconcilePlanReady { plan } => {
                let inner = Arc::clone(self);
                tokio::spawn(async move {
                    inner.execute_reconcile_plan(plan).await;
                });
            }

            WireFrame::Error { code, message } => {
                self.deliver_error(format!("{code:?}: {message}")).await;
            }

            other => {
                if let Some(tx) = self.rpc_waiter.lock().await.take() {
                    let _ = tx.send(Ok(other));
                }
            }
        }
    }

    /// Downloads a remote mutation's blob (if any), applies it safely with echo suppression, and sends `PeerAck`.
    async fn apply_and_ack(&self, envelope: MutationEnvelope) {
        let Some(folder) = self
            .folders
            .get(&envelope.folder_id)
            .map(|e| e.value().clone())
        else {
            return;
        };
        if folder.paused || !folder.acl.can_read() {
            return;
        }

        let payload_bytes = if let Some(ref hash) = envelope.payload_ref {
            let Some(token) = self.session_token.read().await.clone() else {
                return;
            };
            match self.blob.get(hash, &token).await {
                Ok(bytes) => Some(bytes),
                Err(e) => {
                    eprintln!("Failed to download blob {hash}: {e}");
                    return;
                }
            }
        } else {
            None
        };

        let root = PathBuf::from(&folder.local_root_path);
        let strategy = folder.conflict_strategy.clone();
        let echo = self.echo.clone();
        let env_clone = envelope.clone();
        let res = tokio::task::spawn_blocking(move || {
            apply_mutation(
                &root,
                &env_clone,
                payload_bytes.as_deref(),
                &strategy,
                &echo,
            )
        })
        .await;

        if let Ok(Ok(outcome)) = res {
            use crate::sync::apply::ApplyOutcome;
            if matches!(
                outcome,
                ApplyOutcome::Applied | ApplyOutcome::Deleted | ApplyOutcome::ConflictAppliedRemote
            ) && let Some(dbs) = self.local_dbs.read().await.clone()
            {
                let root_db = PathBuf::from(&folder.local_root_path);
                let rel = envelope.rel_path.clone();
                let new_hash = envelope.new_hash.clone();
                let size = envelope.size;
                let modified_time = envelope.modified_time;
                let _ = tokio::task::spawn_blocking(move || {
                    if let Ok(db) = crate::sync::store::get_or_open_db(&dbs, &root_db) {
                        match new_hash {
                            Some(hash) => {
                                let meta = crate::protocol::sync::FileMetaData {
                                    relative_path: rel.clone(),
                                    size,
                                    modified_time,
                                    hash,
                                };
                                if let Ok(bytes) = encode_rkyv(&meta) {
                                    let _ = crate::sync::store::save_raw_meta(
                                        &db,
                                        &rel,
                                        bytes.as_ref(),
                                    );
                                }
                            }
                            None => {
                                let _ = crate::sync::store::remove_meta(&db, &rel);
                            }
                        }
                    }
                })
                .await;
            }
            self.advance_rev(&envelope.folder_id, envelope.rev);
            let _ = self
                .out_tx
                .send(WireFrame::PeerAck {
                    folder_id: envelope.folder_id,
                    op_id: envelope.op_id,
                    rev: envelope.rev,
                })
                .await;
        }
    }

    /// Runs the pulls, conflict resolutions, and pushes specified by a server `ReconcilePlan`.
    async fn execute_reconcile_plan(&self, plan: crate::protocol::wire::ReconcilePlan) {
        let Some(folder) = self.folders.get(&plan.folder_id).map(|e| e.value().clone()) else {
            return;
        };
        if folder.paused {
            return;
        }
        let Some(token) = self.session_token.read().await.clone() else {
            return;
        };

        // Pull missing remote files
        for entry in plan.pull_list {
            let Ok(bytes) = self.blob.get(&entry.sha256, &token).await else {
                continue;
            };
            let env = MutationEnvelope {
                folder_id: plan.folder_id.clone(),
                op_id: format!("reconcile-{}", entry.rev),
                rel_path: entry.rel_path,
                origin_node_id: "server".into(),
                base_hash: None,
                new_hash: Some(entry.sha256.clone()),
                rev: entry.rev,
                size: entry.size,
                modified_time: entry.modified_time,
                payload_ref: Some(entry.sha256),
            };
            let root = PathBuf::from(&folder.local_root_path);
            let strategy = folder.conflict_strategy.clone();
            let echo = self.echo.clone();
            let _ = tokio::task::spawn_blocking(move || {
                apply_mutation(&root, &env, Some(&bytes), &strategy, &echo)
            })
            .await;
        }

        // Resolve conflicts via configured strategy
        for conflict in plan.conflicts {
            let Ok(bytes) = self.blob.get(&conflict.remote.sha256, &token).await else {
                continue;
            };
            let env = MutationEnvelope {
                folder_id: plan.folder_id.clone(),
                op_id: format!("conflict-{}", conflict.remote.rev),
                rel_path: conflict.rel_path,
                origin_node_id: conflict.origin_node_id,
                base_hash: None, // forces conflict branch against existing local hash
                new_hash: Some(conflict.remote.sha256.clone()),
                rev: conflict.remote.rev,
                size: conflict.remote.size,
                modified_time: conflict.remote.modified_time,
                payload_ref: Some(conflict.remote.sha256),
            };
            let root = PathBuf::from(&folder.local_root_path);
            let strategy = folder.conflict_strategy.clone();
            let echo = self.echo.clone();
            let _ = tokio::task::spawn_blocking(move || {
                apply_mutation(&root, &env, Some(&bytes), &strategy, &echo)
            })
            .await;
        }

        // Push local-only files
        for rel_path in plan.push_list {
            let abs = PathBuf::from(&folder.local_root_path).join(&rel_path);
            let Ok(bytes) = fs::read(&abs) else {
                continue;
            };
            let hash = sha256_bytes(&bytes);
            if self.blob.put(&hash, &token, &bytes).await.is_err() {
                continue;
            }
            let modified_time = fs::metadata(&abs)
                .ok()
                .and_then(|m| m.modified().ok())
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let seq = OP_SEQ.fetch_add(1, Ordering::Relaxed);
            let _ = self
                .out_tx
                .send(WireFrame::Mutate {
                    envelope: MutationEnvelope {
                        folder_id: plan.folder_id.clone(),
                        op_id: format!("push-{seq}"),
                        rel_path,
                        origin_node_id: self.node_id.clone(),
                        base_hash: None,
                        new_hash: Some(hash.clone()),
                        rev: 0,
                        size: bytes.len() as u64,
                        modified_time,
                        payload_ref: Some(hash),
                    },
                })
                .await;
        }

        self.advance_rev(&plan.folder_id, plan.latest_rev);
    }
}

/// Executes the client side of the Ed25519 challenge-response handshake (`Hello` -> `Challenge` -> `AuthProof` -> `AuthOk`).
async fn perform_client_handshake(
    transport: &mut ClientTransport,
    node_id: &str,
    signing_key: &SigningKey,
) -> Result<(String, Vec<FolderSummary>), SyncerError> {
    let hello = WireFrame::Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: node_id.to_string(),
        verifying_key: signing_key.verifying_key().to_bytes(),
    };
    transport.send_wire(&hello).await?;

    let challenge = transport
        .recv_wire()
        .await?
        .ok_or_else(|| SyncerError::Communication("Broker closed before Challenge".into()))?;
    let (nonce, server_timestamp) = match challenge {
        WireFrame::Challenge {
            nonce,
            server_timestamp,
        } => (nonce, server_timestamp),
        WireFrame::Error { code, message } => {
            return Err(SyncerError::Communication(format!("{code:?}: {message}")));
        }
        other => {
            return Err(SyncerError::Communication(format!(
                "Expected Challenge, got {other:?}"
            )));
        }
    };

    let msg = auth_signing_message(&nonce, server_timestamp, node_id);
    let sig = signing_key.sign(&msg);
    let proof = WireFrame::AuthProof {
        signature: sig.to_bytes(),
    };
    transport.send_wire(&proof).await?;

    let auth = transport
        .recv_wire()
        .await?
        .ok_or_else(|| SyncerError::Communication("Broker closed before AuthOk".into()))?;
    match auth {
        WireFrame::AuthOk {
            session_token,
            active_folders,
            ..
        } => Ok((session_token, active_folders)),
        WireFrame::Error { code, message } => {
            Err(SyncerError::Communication(format!("{code:?}: {message}")))
        }
        other => Err(SyncerError::Communication(format!(
            "Expected AuthOk, got {other:?}"
        ))),
    }
}

/// Waits for a correlated reply frame with `RPC_TIMEOUT`, clearing the waiter slot on timeout.
async fn await_waiter(
    rx: oneshot::Receiver<Result<WireFrame, String>>,
    slot: &Mutex<Option<oneshot::Sender<Result<WireFrame, String>>>>,
) -> Result<WireFrame, SyncerError> {
    match tokio::time::timeout(RPC_TIMEOUT, rx).await {
        Ok(Ok(Ok(frame))) => Ok(frame),
        Ok(Ok(Err(msg))) => Err(SyncerError::Communication(msg)),
        Ok(Err(_)) => Err(SyncerError::Communication("Protocol waiter dropped".into())),
        Err(_) => {
            *slot.lock().await = None;
            Err(SyncerError::Communication("Protocol RPC timed out".into()))
        }
    }
}

/// Walks a local folder and builds a normalized SHA-256 manifest for full-tree reconciliation.
fn scan_local_manifest(root: &Path, ignore_patterns: &[String]) -> Vec<ManifestEntry> {
    let mut entries = Vec::new();
    for entry in WalkDir::new(root)
        .into_iter()
        .filter_entry(|e| !should_ignore_path(e.path(), Some(root), ignore_patterns))
        .filter_map(Result::ok)
    {
        if !entry.file_type().is_file() {
            continue;
        }
        let Ok(rel) = entry.path().strip_prefix(root) else {
            continue;
        };
        let Ok(rel_str) = normalize_rel_path(&rel.to_string_lossy()) else {
            continue;
        };
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        let Ok(sha256) = sha256_file(entry.path()) else {
            continue;
        };
        let modified_time = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0);
        entries.push(ManifestEntry {
            rel_path: rel_str,
            size: meta.len(),
            sha256,
            rev: 0,
            modified_time,
        });
    }
    entries
}

/// Loads persisted local folder mappings from TOML, returning an empty map if missing or invalid.
fn load_local_folders(path: &Path) -> DashMap<String, LocalFolderState> {
    let map = DashMap::new();
    let Ok(raw) = fs::read_to_string(path) else {
        return map;
    };
    if let Ok(list) = toml::from_str::<LocalFolderFile>(&raw) {
        for f in list.folders {
            map.insert(f.folder_id.clone(), f);
        }
    }
    map
}

/// On-disk TOML wrapper storing client-only `FolderID -> local_root_path` bindings.
#[derive(serde::Serialize, serde::Deserialize, Default)]
struct LocalFolderFile {
    #[serde(default)]
    folders: Vec<LocalFolderState>,
}

/// Atomically writes local folder mappings to disk via a temp file and rename.
fn persist_local_folders(
    path: &Path,
    map: &DashMap<String, LocalFolderState>,
) -> Result<(), SyncerError> {
    let mut folders: Vec<LocalFolderState> = map.iter().map(|e| e.value().clone()).collect();
    folders.sort_by(|a, b| a.folder_id.cmp(&b.folder_id));
    let file = LocalFolderFile { folders };
    let serialized = toml::to_string_pretty(&file)
        .map_err(|e| SyncerError::Config(format!("Failed to serialize folders state: {e}")))?;
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, serialized)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Fetches the server's bidirectional protocol listener port via `GET /protocol/info`.
pub async fn fetch_protocol_port(authority: &str) -> Result<u16, SyncerError> {
    let mut stream = TcpStream::connect(authority).await.map_err(|e| {
        SyncerError::Communication(format!("Failed to connect to server {authority}: {e}"))
    })?;
    let req =
        format!("GET /protocol/info HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await?;
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await?;
    let (status, body) = parse_http_response(&resp)?;
    if status != 200 {
        return Err(SyncerError::Communication(format!(
            "Server /protocol/info returned HTTP {status}"
        )));
    }
    let text = String::from_utf8_lossy(body).trim().to_string();
    text.parse::<u16>()
        .map_err(|e| SyncerError::Communication(format!("Invalid protocol port '{text}': {e}")))
}

/// Sends `PUT /blobs/{hash}` with bearer authentication over any async byte stream (TCP or TLS).
async fn blob_put_on_stream<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    authority: &str,
    hash: &str,
    bearer_token: &str,
    payload: &[u8],
) -> Result<(), SyncerError> {
    let header = format!(
        "PUT /blobs/{hash} HTTP/1.1\r\n\
         Host: {authority}\r\n\
         Authorization: Bearer {bearer_token}\r\n\
         Content-Type: application/octet-stream\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n",
        payload.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(payload).await?;
    stream.flush().await?;
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await?;
    let (status, _) = parse_http_response(&resp)?;
    if status == 200 || status == 201 {
        Ok(())
    } else {
        Err(SyncerError::Communication(format!(
            "Blob upload {hash} failed with HTTP {status}"
        )))
    }
}

/// Sends `GET /blobs/{hash}` with bearer authentication over any async byte stream (TCP or TLS)
/// and verifies the returned bytes match the requested SHA-256 digest.
async fn blob_get_on_stream<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    authority: &str,
    hash: &str,
    bearer_token: &str,
) -> Result<Vec<u8>, SyncerError> {
    let req = format!(
        "GET /blobs/{hash} HTTP/1.1\r\n\
         Host: {authority}\r\n\
         Authorization: Bearer {bearer_token}\r\n\
         Connection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await?;
    stream.flush().await?;
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await?;
    let (status, body) = parse_http_response(&resp)?;
    if status == 200 {
        let actual = sha256_bytes(body);
        if actual != hash {
            return Err(SyncerError::HashError(format!(
                "Downloaded blob {hash} failed integrity check (got {actual})"
            )));
        }
        Ok(body.to_vec())
    } else {
        Err(SyncerError::Communication(format!(
            "Blob download {hash} failed with HTTP {status}"
        )))
    }
}

/// Parses the HTTP status code and body slice from a raw HTTP/1.1 response buffer.
fn parse_http_response(raw: &[u8]) -> Result<(u16, &[u8]), SyncerError> {
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| SyncerError::Communication("Malformed HTTP response".into()))?;
    let header_bytes = &raw[..sep];
    let body = &raw[sep + 4..];
    let status_line = std::str::from_utf8(header_bytes)
        .map_err(|_| SyncerError::Communication("Non-UTF8 HTTP headers".into()))?
        .lines()
        .next()
        .unwrap_or("");
    let code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse::<u16>().ok())
        .ok_or_else(|| {
            SyncerError::Communication(format!("Invalid HTTP status line: '{status_line}'"))
        })?;
    Ok((code, body))
}

/// Returns the current Unix timestamp in seconds.
fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
