use crate::net::server::{ClientPool, ServerState, UserPool};
use crate::protocol::{decode_rkyv, encode_rkyv};
use crate::protocol::sync::{ClientRegistration, NetInfo, User};
use crate::sync::hash::sha256_bytes;
use axum::{
    Router,
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use std::sync::Arc;

pub fn setup_routes(pool: UserPool) -> Router {
    setup_routes_with_state(ServerState {
        users: pool,
        clients: Arc::new(dashmap::DashMap::new()),
    })
}

pub fn setup_routes_with_state(state: ServerState) -> Router {
    Router::new()
        .route("/", get(root))
        .route("/users", post(create_user))
        .route("/clients", post(register_client))
        .route("/clients/{hash}", get(get_client))
        .route("/quit/{hash}", post(remove_user))
        .route("/send", post(send_data))
        .with_state(state)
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

/// Registers a single client's `user_hash` -> `NetInfo`, or updates its `ip:port` when
/// reconnecting after an IP change (re-attaching any matching pair entries in `UserPool`).
pub async fn register_client(
    State(state): State<ServerState>,
    body: Bytes,
) -> Result<(StatusCode, String), StatusCode> {
    let reg =
        decode_rkyv::<ClientRegistration>(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    if reg.user_hash.trim().is_empty() || reg.net.ip.trim().is_empty() || reg.net.port == 0 {
        return Err(StatusCode::BAD_REQUEST);
    }

    match state.clients.insert(reg.user_hash.clone(), reg.net.clone()) {
        Some(prev_net) => {
            if prev_net != reg.net {
                for mut entry in state.users.iter_mut() {
                    let (left, right) = entry.value_mut();
                    if left.net == prev_net {
                        left.net = reg.net.clone();
                    }
                    if right.net == prev_net {
                        right.net = reg.net.clone();
                    }
                }
            }
            Ok((StatusCode::OK, reg.user_hash))
        }
        None => Ok((StatusCode::CREATED, reg.user_hash)),
    }
}

pub async fn get_client(
    State(clients): State<ClientPool>,
    Path(user_hash): Path<String>,
) -> Result<(StatusCode, Vec<u8>), StatusCode> {
    let Some(net) = clients.get(&user_hash) else {
        return Err(StatusCode::NOT_FOUND);
    };
    let encoded =
        encode_rkyv::<NetInfo>(net.value()).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok((StatusCode::OK, encoded.to_vec()))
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

    #[tokio::test]
    async fn test_register_client_and_reattach_on_ip_change() {
        let state = ServerState::default();
        let pair_key = "pair-1".to_string();
        state.users.insert(
            pair_key.clone(),
            (
                test_user("10.0.0.2", 3000, "/a"),
                test_user("10.0.0.3", 3000, "/b"),
            ),
        );
        let app = setup_routes_with_state(state.clone());

        let initial_reg = ClientRegistration {
            user_hash: "client-hash-1".to_string(),
            net: NetInfo {
                ip: "10.0.0.2".to_string(),
                port: 3000,
            },
        };
        let payload = encode_rkyv(&initial_reg).unwrap();
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/clients")
                    .body(Body::from(payload.to_vec()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        // Client goes offline and comes back with a new IP
        let reconnect_reg = ClientRegistration {
            user_hash: "client-hash-1".to_string(),
            net: NetInfo {
                ip: "10.0.0.99".to_string(),
                port: 3000,
            },
        };
        let payload2 = encode_rkyv(&reconnect_reg).unwrap();
        let resp2 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/clients")
                    .body(Body::from(payload2.to_vec()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp2.status(), StatusCode::OK);

        let updated_pair = state.users.get(&pair_key).unwrap();
        assert_eq!(updated_pair.0.net.ip, "10.0.0.99");
        assert_eq!(updated_pair.1.net.ip, "10.0.0.3");

        let get_resp = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/clients/client-hash-1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(get_resp.status(), StatusCode::OK);
        let body = get_resp.into_body().collect().await.unwrap().to_bytes();
        let net = decode_rkyv::<NetInfo>(&body).unwrap();
        assert_eq!(net.ip, "10.0.0.99");
        assert_eq!(net.port, 3000);
    }
}
