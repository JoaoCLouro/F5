use crate::net::server::UserPool;
use crate::protocol::decode_rkyv;
use crate::protocol::sync::User;
use crate::sync::hash::sha256_bytes;
use axum::{
    Router,
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};

pub fn setup_routes(pool: UserPool) -> Router {
    Router::new()
        .route("/", get(root))
        .route("/users", post(create_user))
        .route("/quit/{hash}", post(remove_user))
        .route("/send", post(send_data))
        .with_state(pool)
}

pub async fn root() -> &'static str {
    "Server serving"
}

pub async fn create_user(
    State(pool): State<UserPool>,
    body: Bytes,
) -> Result<(StatusCode, String), StatusCode> {
    let content = decode_rkyv::<(User, User)>(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    let hash = sha256_bytes(&body);

    match pool.insert(hash.clone(), content) {
        Some(_) => Ok((StatusCode::OK, hash)),
        None => Ok((StatusCode::CREATED, hash)),
    }
}

pub async fn remove_user(
    State(pool): State<UserPool>,
    Path(user_hash): Path<String>,
) -> StatusCode {
    match pool.remove(&user_hash) {
        Some(_) => StatusCode::OK,
        None => StatusCode::NOT_FOUND,
    }
}

pub async fn send_data(State(_pool): State<UserPool>, _body: Bytes) -> StatusCode {
    StatusCode::NOT_IMPLEMENTED
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::encode_rkyv;
    use crate::protocol::sync::{NetInfo, User};
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use dashmap::DashMap;
    use http_body_util::BodyExt;
    use std::sync::Arc;
    use tower::ServiceExt;

    fn test_user(ip: &str, port: u16, path: &str) -> User {
        User {
            net: NetInfo {
                ip: ip.to_string(),
                port,
            },
            path: path.to_string(),
        }
    }

    #[tokio::test]
    async fn test_create_and_remove() {
        let pool: UserPool = Arc::new(DashMap::new());
        let app = setup_routes(pool.clone());

        let pair = (
            test_user("127.0.0.1", 8001, "/src"),
            test_user("127.0.0.1", 8002, "/dest"),
        );
        let payload = encode_rkyv(&pair).unwrap();

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/users")
                    .body(Body::from(payload.to_vec()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::CREATED);

        let body_bytes = response.into_body().collect().await.unwrap().to_bytes();
        let hash = String::from_utf8(body_bytes.to_vec()).unwrap();
        assert_eq!(pool.len(), 1);

        let quit_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/quit/{hash}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(quit_response.status(), StatusCode::OK);
        assert!(pool.is_empty());

        let missing_quit = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/quit/{hash}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(missing_quit.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_duplicated_connection_is_changed() {
        let pool: UserPool = Arc::new(DashMap::new());
        let app = setup_routes(pool.clone());

        let pair = (
            test_user("127.0.0.1", 8001, "/src"),
            test_user("127.0.0.1", 8002, "/dest"),
        );
        let payload = encode_rkyv(&pair).unwrap();

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/users")
                    .body(Body::from(payload.to_vec()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::CREATED);

        let duplicated = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/users")
                    .body(Body::from(payload.to_vec()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(duplicated.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_invalid_user_payload_and_unimplemented_send() {
        let pool: UserPool = Arc::new(DashMap::new());
        let app = setup_routes(pool);

        let bad_user = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/users")
                    .body(Body::from(b"invalid rkyv".as_slice()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad_user.status(), StatusCode::BAD_REQUEST);

        let send_resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/send")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(send_resp.status(), StatusCode::NOT_IMPLEMENTED);
    }
}
