use crate::error::SyncerError;
use crate::net::server::ServerState;
use crate::net::server::broker::handle_ws_connection;
use crate::net::server::store::BrokerStore;
use crate::protocol::wire::{ChunkManifest, ChunkUploadStatus};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{Path, Request, State, WebSocketUpgrade},
    http::{HeaderMap, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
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
    State(broker): State<Arc<BrokerStore>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws_connection(socket, broker))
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

/// Whole-blob upload kept for small/legacy clients; large blobs use the chunk endpoints.
pub async fn upload_blob(
    State(broker): State<Arc<BrokerStore>>,
    Path(hash): Path<String>,
    body: Bytes,
) -> StatusCode {
    match broker.store_blob(&hash, &body) {
        Ok(()) => StatusCode::CREATED,
        Err(e) => map_store_error(e),
    }
}

/// Streams a published blob from disk with bounded memory and an explicit `Content-Length`.
pub async fn download_blob(
    State(broker): State<Arc<BrokerStore>>,
    Path(hash): Path<String>,
) -> Result<impl IntoResponse, StatusCode> {
    let Some((path, len)) = broker.blob_path(&hash).map_err(map_store_error)? else {
        return Err(StatusCode::NOT_FOUND);
    };
    let file = tokio::fs::File::open(&path)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    let stream = ReaderStream::with_capacity(file, 64 * 1024);
    Ok((
        StatusCode::OK,
        [(header::CONTENT_LENGTH, len.to_string())],
        Body::from_stream(stream),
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

fn is_valid_sha256_hex(hash: &str) -> bool {
    hash.len() == 64 && hash.as_bytes().iter().all(|b| b.is_ascii_hexdigit())
}

/// Uploads one verified chunk of a resumable blob upload.
pub async fn upload_chunk(
    State(broker): State<Arc<BrokerStore>>,
    Path((hash, index)): Path<(String, String)>,
    body: Bytes,
) -> StatusCode {
    if !is_valid_sha256_hex(&hash) {
        return StatusCode::BAD_REQUEST;
    }
    let Ok(index) = index.parse::<usize>() else {
        return StatusCode::BAD_REQUEST;
    };
    match broker.store_chunk(&hash, index, &body) {
        Ok(()) => StatusCode::CREATED,
        Err(e) => map_store_error(e),
    }
}

/// Downloads and verifies a single chunk from a pending or published blob.
pub async fn download_chunk(
    State(broker): State<Arc<BrokerStore>>,
    Path((hash, index)): Path<(String, String)>,
) -> Result<Vec<u8>, StatusCode> {
    let Ok(index) = index.parse::<usize>() else {
        return Err(StatusCode::BAD_REQUEST);
    };
    broker
        .read_chunk(&hash, index)
        .map_err(map_store_error)?
        .ok_or(StatusCode::NOT_FOUND)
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
}
