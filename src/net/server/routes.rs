use crate::error::SyncerError;
use crate::net::rate_limit::{RateLimiter, pace_chunk_bytes, should_throttle};
use crate::net::server::ServerState;
use crate::net::server::broker::handle_ws_connection;
use crate::net::server::store::{BrokerStore, is_valid_sha256_hex};
use crate::protocol::wire::{ChunkManifest, ChunkUploadStatus};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{
        ConnectInfo, FromRequestParts, Path, Request, State, WebSocketUpgrade,
        connect_info::MockConnectInfo,
    },
    http::{HeaderMap, StatusCode, header, request::Parts},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use futures::StreamExt;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use tokio_util::io::ReaderStream;

pub fn setup_routes_with_state(state: ServerState) -> Router {
    let blob_routes = Router::new()
        .route("/{hash}", put(upload_blob).get(download_blob))
        .route(
            "/{hash}/manifest",
            post(put_chunk_manifest).get(get_chunk_manifest),
        )
        .route(
            "/{hash}/chunks/{index}",
            put(upload_chunk).get(download_chunk),
        )
        .route("/{hash}/status", get(chunk_status))
        .route("/{hash}/complete", post(complete_blob))
        .layer(axum::middleware::from_fn_with_state(
            Arc::clone(&state.broker),
            require_blob_session,
        ));

    Router::new()
        .route("/", get(root))
        .route("/ws", get(ws_upgrade))
        .nest("/blobs", blob_routes)
        .with_state(state)
}

pub async fn root() -> &'static str {
    "f5 broker serving"
}

/// Upgrades an incoming HTTP/HTTPS connection to a persistent bidirectional WebSocket
/// stream handled by the broker protocol (`wss://<server>/ws`).
pub async fn ws_upgrade(
    ws: WebSocketUpgrade,
    State(state): State<ServerState>,
    peer: PeerAddr,
) -> impl IntoResponse {
    let peer_ip = peer.0;
    let upload = peer_limiter(state.upload_limiter.clone(), peer, state.throttle_lan);
    let download = peer_limiter(state.download_limiter, peer, state.throttle_lan);
    ws.on_upgrade(move |socket| {
        handle_ws_connection(
            socket,
            Arc::clone(&state.broker),
            upload,
            download,
            peer_ip,
            state.throttle_lan,
        )
    })
}

/// Extracts the token value from an `Authorization: Bearer <token>` header, if present.
fn extract_bearer_token(headers: &HeaderMap) -> Option<&str> {
    let raw = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    raw.strip_prefix("Bearer ")
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Middleware enforcing bearer session-token auth on every `/blobs/*` route before
/// body extractors run (so malformed bodies never bypass authentication).
async fn require_blob_session(
    State(broker): State<Arc<BrokerStore>>,
    headers: HeaderMap,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let token = extract_bearer_token(&headers).ok_or(StatusCode::UNAUTHORIZED)?;
    if broker.validate_session(token).is_none() {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(next.run(request).await)
}

/// Maps store errors to canonical HTTP status codes.
fn map_store_error(err: SyncerError) -> StatusCode {
    match err {
        SyncerError::HashError(_) | SyncerError::ValidationError(_) => StatusCode::BAD_REQUEST,
        SyncerError::ConflictError(_) => StatusCode::CONFLICT,
        SyncerError::Io(e) if e.kind() == std::io::ErrorKind::NotFound => StatusCode::NOT_FOUND,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// Optional peer IP extractor (available on live HTTP/TLS/WS connections; absent in
/// direct `oneshot` router tests).
#[derive(Clone, Copy, Debug)]
pub struct PeerAddr(Option<IpAddr>);

impl<S: Send + Sync> FromRequestParts<S> for PeerAddr {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let ip = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|c| c.0.ip())
            .or_else(|| {
                parts
                    .extensions
                    .get::<axum::extract::Extension<MockConnectInfo<SocketAddr>>>()
                    .map(|e| e.0.0.ip())
            });
        Ok(Self(ip))
    }
}

/// Selects a shared limiter for a peer connection, exempting LAN/loopback by default.
fn peer_limiter(
    limiter: Option<Arc<RateLimiter>>,
    peer: PeerAddr,
    throttle_lan: bool,
) -> Option<Arc<RateLimiter>> {
    let limiter = limiter?;
    match peer.0 {
        Some(ip) if !should_throttle(ip, throttle_lan) => None,
        // Unknown peer (e.g. direct router oneshot in tests): apply cap conservatively.
        _ => Some(limiter),
    }
}

/// Paces a byte stream through an optional limiter in small sub-chunks so a single
/// large file read never produces one abrupt socket burst.
fn paced_body<S>(
    stream: S,
    limiter: Option<Arc<RateLimiter>>,
) -> impl futures::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static
where
    S: futures::Stream<Item = Result<Bytes, std::io::Error>> + Send + Unpin + 'static,
{
    futures::stream::unfold(
        (stream, limiter, Bytes::new(), 0usize),
        |(mut stream, limiter, mut pending, mut off)| async move {
            loop {
                if off < pending.len() {
                    let pace = pace_chunk_bytes(limiter.as_ref().map(|l| l.bytes_per_sec()));
                    let end = (off + pace).min(pending.len());
                    let slice = pending.slice(off..end);
                    if let Some(lim) = &limiter {
                        lim.acquire(slice.len()).await;
                    }
                    let next_off = end;
                    let next_pending = if next_off >= pending.len() {
                        Bytes::new()
                    } else {
                        pending
                    };
                    let off = if next_pending.is_empty() { 0 } else { next_off };
                    return Some((Ok(slice), (stream, limiter, next_pending, off)));
                }
                match stream.next().await {
                    Some(Ok(bytes)) => {
                        if limiter.is_none() {
                            return Some((Ok(bytes), (stream, limiter, pending, off)));
                        }
                        if bytes.is_empty() {
                            continue;
                        }
                        // Buffer this read and yield it in paced sub-chunks on subsequent polls.
                        pending = bytes;
                        off = 0;
                        continue;
                    }
                    Some(Err(e)) => return Some((Err(e), (stream, limiter, pending, off))),
                    None => return None,
                }
            }
        },
    )
}

/// Paces a bounded `Bytes` buffer through an optional peer download limiter.
async fn pace_received(body: &Bytes, limiter: Option<Arc<RateLimiter>>) {
    let Some(lim) = limiter else { return };
    let pace = pace_chunk_bytes(Some(lim.bytes_per_sec()));
    let mut off = 0usize;
    while off < body.len() {
        let end = (off + pace).min(body.len());
        lim.acquire(end - off).await;
        off = end;
    }
}

/// Whole-blob upload kept for small/legacy clients; large blobs use the chunk endpoints.
pub async fn upload_blob(
    State(state): State<ServerState>,
    Path(hash): Path<String>,
    peer: PeerAddr,
    body: Bytes,
) -> StatusCode {
    let limiter = peer_limiter(state.download_limiter, peer, state.throttle_lan);
    pace_received(&body, limiter).await;
    match state.broker.store_blob(&hash, &body) {
        Ok(()) => StatusCode::CREATED,
        Err(e) => map_store_error(e),
    }
}

/// Streams a published blob from disk with bounded memory and an explicit `Content-Length`.
/// When a server upload limiter is configured, bytes are paced in small sub-chunks.
pub async fn download_blob(
    State(state): State<ServerState>,
    Path(hash): Path<String>,
    peer: PeerAddr,
) -> Result<impl IntoResponse, StatusCode> {
    let Some((path, len)) = state.broker.blob_path(&hash).map_err(map_store_error)? else {
        return Err(StatusCode::NOT_FOUND);
    };
    let file = tokio::fs::File::open(&path)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;

    let limiter = peer_limiter(state.upload_limiter, peer, state.throttle_lan);
    let chunk_size = pace_chunk_bytes(limiter.as_ref().map(|l| l.bytes_per_sec()));
    let raw = ReaderStream::with_capacity(file, chunk_size);
    let paced = paced_body(raw, limiter);

    Ok((
        StatusCode::OK,
        [(header::CONTENT_LENGTH, len.to_string())],
        Body::from_stream(paced),
    ))
}

/// Declares (or confirms) the fixed-size chunk manifest for a resumable upload.
pub async fn put_chunk_manifest(
    State(broker): State<Arc<BrokerStore>>,
    Path(hash): Path<String>,
    Json(manifest): Json<ChunkManifest>,
) -> StatusCode {
    match broker.save_chunk_manifest(&hash, &manifest) {
        Ok(()) => StatusCode::CREATED,
        Err(e) => map_store_error(e),
    }
}

/// Returns the chunk manifest of a pending or published blob.
pub async fn get_chunk_manifest(
    State(broker): State<Arc<BrokerStore>>,
    Path(hash): Path<String>,
) -> Result<Json<ChunkManifest>, StatusCode> {
    let manifest = broker
        .chunk_manifest(&hash)
        .map_err(map_store_error)?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(manifest))
}

/// Uploads one verified chunk of a resumable blob upload.
/// Server download cap (peer->server) is applied by pacing reads/accounting on receipt.
pub async fn upload_chunk(
    State(state): State<ServerState>,
    Path((hash, index)): Path<(String, String)>,
    peer: PeerAddr,
    body: Bytes,
) -> StatusCode {
    if !is_valid_sha256_hex(&hash) {
        return StatusCode::BAD_REQUEST;
    }
    let Ok(index) = index.parse::<usize>() else {
        return StatusCode::BAD_REQUEST;
    };
    let limiter = peer_limiter(state.download_limiter, peer, state.throttle_lan);
    pace_received(&body, limiter).await;
    match state.broker.store_chunk(&hash, index, &body) {
        Ok(()) => StatusCode::CREATED,
        Err(e) => map_store_error(e),
    }
}

/// Downloads and verifies a single chunk from a pending or published blob.
pub async fn download_chunk(
    State(state): State<ServerState>,
    Path((hash, index)): Path<(String, String)>,
    peer: PeerAddr,
) -> Result<Vec<u8>, StatusCode> {
    let Ok(index) = index.parse::<usize>() else {
        return Err(StatusCode::BAD_REQUEST);
    };
    let bytes = state
        .broker
        .read_chunk(&hash, index)
        .map_err(map_store_error)?
        .ok_or(StatusCode::NOT_FOUND)?;
    let limiter = peer_limiter(state.upload_limiter, peer, state.throttle_lan);
    pace_received(&Bytes::from(bytes.clone()), limiter).await;
    Ok(bytes)
}

/// Returns upload completion state and the indices of chunks already received.
pub async fn chunk_status(
    State(broker): State<Arc<BrokerStore>>,
    Path(hash): Path<String>,
) -> Result<Json<ChunkUploadStatus>, StatusCode> {
    broker
        .chunk_upload_status(&hash)
        .map_err(map_store_error)?
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}

/// Assembles all chunks, verifies the whole-file SHA-256, and atomically publishes the blob.
pub async fn complete_blob(
    State(broker): State<Arc<BrokerStore>>,
    Path(hash): Path<String>,
) -> StatusCode {
    match broker.complete_chunked_blob(&hash) {
        Ok(()) => StatusCode::CREATED,
        Err(e) => map_store_error(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    #[tokio::test]
    async fn test_ws_route_and_blob_auth() {
        let state = ServerState::default();
        let app = setup_routes_with_state(state.clone());

        let root = app
            .clone()
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(root.status(), StatusCode::OK);
        let body = root.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&body[..], b"f5 broker serving");

        // All blob endpoints require a valid session bearer token.
        let auth_paths = [
            ("PUT", "/blobs/abc", Body::from("data")),
            ("GET", "/blobs/abc", Body::empty()),
            ("POST", "/blobs/abc/manifest", Body::from("{}")),
            ("GET", "/blobs/abc/manifest", Body::empty()),
            ("PUT", "/blobs/abc/chunks/0", Body::from("data")),
            ("GET", "/blobs/abc/chunks/0", Body::empty()),
            ("GET", "/blobs/abc/status", Body::empty()),
            ("POST", "/blobs/abc/complete", Body::empty()),
        ];
        for (method, uri, body) in auth_paths {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .body(body)
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{method} {uri}");
        }
    }

    #[tokio::test]
    async fn paced_body_splits_large_reads_into_small_chunks() {
        use crate::net::rate_limit::{DEFAULT_PACE_CHUNK_BYTES, pace_chunk_bytes};

        let limiter = RateLimiter::from_kbps(1024).unwrap();
        let data = vec![0x5Au8; DEFAULT_PACE_CHUNK_BYTES * 2 + 17];
        let raw =
            futures::stream::iter(vec![Ok::<Bytes, std::io::Error>(Bytes::from(data.clone()))]);
        let chunks: Vec<Bytes> = paced_body(raw, Some(limiter.clone()))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(chunks.len(), 3);
        assert!(
            chunks
                .iter()
                .all(|c| c.len() <= pace_chunk_bytes(Some(limiter.bytes_per_sec())))
        );
        assert_eq!(chunks.concat(), data);
    }

    #[test]
    fn peer_limiter_exempts_lan_unless_throttle_lan_is_enabled() {
        let limiter = RateLimiter::from_kbps(512);
        let lan = PeerAddr(Some(IpAddr::V4(std::net::Ipv4Addr::new(192, 168, 1, 5))));
        let wan = PeerAddr(Some(IpAddr::V4(std::net::Ipv4Addr::new(8, 8, 8, 8))));

        assert!(peer_limiter(limiter.clone(), lan, false).is_none());
        assert!(peer_limiter(limiter.clone(), lan, true).is_some());
        assert!(peer_limiter(limiter.clone(), wan, false).is_some());
        assert!(peer_limiter(None, wan, true).is_none());
    }
}
