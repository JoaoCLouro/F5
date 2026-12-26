use crate::net::client::AppState;
use crate::protocol::decode_rkyv;
use crate::protocol::sync::RequestAction;
use axum::{Router, body::Bytes, extract::State, http::StatusCode, routing::post};

pub fn build_client(state: AppState<RequestAction>) -> Router {
    Router::new()
        .route("/send", post(send_request))
        .route("/load", post(load_request))
        .with_state(state)
}

pub async fn load_request(State(state): State<AppState<RequestAction>>, body: Bytes) -> StatusCode {
    let Ok(request) = decode_rkyv::<RequestAction>(&body) else {
        return StatusCode::BAD_REQUEST;
    };

    state.requests.lock().unwrap().push_back(request);
    StatusCode::ACCEPTED
}

pub async fn send_request(State(state): State<AppState<RequestAction>>) -> StatusCode {
    let next_req = state.requests.lock().unwrap().pop_back();

    let Some(req) = next_req else {
        return StatusCode::NO_CONTENT;
    };

    match state.tx.send(req).await {
        Ok(()) => StatusCode::OK,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

#[cfg(test)]
mod tests {
    use super::build_client;
    use crate::net::client::AppState;
    use crate::protocol::encode_rkyv;
    use crate::protocol::sync::{Action, Changes, RequestAction};
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };
    use tower::ServiceExt;

    fn test_state() -> AppState<RequestAction> {
        let (tx, rx) = tokio::sync::mpsc::channel::<RequestAction>(32);
        AppState {
            tx,
            rx: Arc::new(Mutex::new(Some(rx))),
            requests: Arc::new(Mutex::new(VecDeque::<RequestAction>::new())),
        }
    }

    #[tokio::test]
    async fn test_send() {
        let state = test_state();
        let app = build_client(state.clone());

        let request = RequestAction {
            path: "/".to_string(),
            actions: vec![Changes {
                line: 0,
                content: "this is a test".to_string(),
                action: Action::Insert,
            }],
        };

        state.requests.lock().unwrap().push_back(request);

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/send")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);

        // Empty queue returns NO_CONTENT
        state.requests.lock().unwrap().clear();
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/send")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NO_CONTENT);

        // Dropped receiver returns INTERNAL_SERVER_ERROR
        let request = RequestAction {
            path: "/".to_string(),
            actions: vec![Changes {
                line: 0,
                content: "this is a test".to_string(),
                action: Action::Insert,
            }],
        };
        state.requests.lock().unwrap().push_back(request);
        drop(state.rx.lock().unwrap().take());

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/send")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn test_load() {
        let state = test_state();
        let app = build_client(state.clone());

        let request = RequestAction {
            path: "/".to_string(),
            actions: vec![Changes {
                line: 0,
                content: "This is a test request".to_string(),
                action: Action::Insert,
            }],
        };

        let payload = encode_rkyv(&request).unwrap();

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/load")
                    .body(Body::from(payload.to_vec()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::ACCEPTED);
        assert_eq!(state.requests.lock().unwrap().len(), 1);

        // Corrupt / shifted payload must be rejected
        let mut invalid = Vec::with_capacity(payload.len() + 1);
        invalid.push(0u8);
        invalid.extend_from_slice(&payload);

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/load")
                    .body(Body::from(invalid))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}
