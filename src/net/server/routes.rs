use crate::net::server::ServerState;
use crate::net::server::broker::handle_ws_connection;
use crate::net::server::store::BrokerStore;
use axum::{
    Router,
    body::Bytes,
    extract::{Path, State, WebSocketUpgrade},
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
    routing::{get, put},
};
use std::sync::Arc;

pub fn setup_routes_with_state(state: ServerState) -> Router {
    Router::new()
        .route("/", get(root))
        .route("/ws", get(ws_upgrade))
        .route("/blobs/{hash}", put(upload_blob).get(download_blob))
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

/// Content-addressed blob upload authenticated with the node's session token.
pub async fn upload_blob(
    State(broker): State<Arc<BrokerStore>>,
    Path(hash): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let Some(token) = extract_bearer_token(&headers) else {
        return StatusCode::UNAUTHORIZED;
    };
    if broker.validate_session(token).is_none() {
        return StatusCode::UNAUTHORIZED;
    }
    match broker.store_blob(&hash, &body) {
        Ok(()) => StatusCode::CREATED,
        Err(crate::error::SyncerError::HashError(_))
        | Err(crate::error::SyncerError::ValidationError(_)) => StatusCode::BAD_REQUEST,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// Content-addressed blob download authenticated with the node's session token.
pub async fn download_blob(
    State(broker): State<Arc<BrokerStore>>,
    Path(hash): Path<String>,
    headers: HeaderMap,
) -> Result<(StatusCode, Vec<u8>), StatusCode> {
    let Some(token) = extract_bearer_token(&headers) else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    if broker.validate_session(token).is_none() {
        return Err(StatusCode::UNAUTHORIZED);
    }
    match broker.read_blob(&hash) {
        Ok(Some(bytes)) => Ok((StatusCode::OK, bytes)),
        Ok(None) => Err(StatusCode::NOT_FOUND),
        Err(crate::error::SyncerError::ValidationError(_)) => Err(StatusCode::BAD_REQUEST),
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::server::ServerState;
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

        // Blob endpoints require a valid session bearer token.
        let put = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/blobs/abc")
                    .body(Body::from("data"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put.status(), StatusCode::UNAUTHORIZED);

        let get = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/blobs/abc")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(get.status(), StatusCode::UNAUTHORIZED);
    }
}
