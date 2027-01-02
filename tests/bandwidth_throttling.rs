//! Integration tests for server-wide bandwidth throttling and LAN exemption.

use axum::{Router, extract::connect_info::MockConnectInfo};
use f5::config::identity::client_id_hex;
use f5::net::rate_limit::RateLimiter;
use f5::net::server::ServerState;
use f5::net::server::routes::setup_routes_with_state;
use f5::net::server::store::BrokerStore;
use f5::protocol::wire::{BLOB_CHUNK_SIZE, ChunkManifest};
use f5::sync::hash::{chunk_hash, sha256_bytes};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct ThrottledBroker {
    _dir: TempDir,
    http_addr: String,
    store: Arc<BrokerStore>,
    token: String,
    task: tokio::task::JoinHandle<()>,
}

impl ThrottledBroker {
    /// `mock_peer = Some(ip)` forces every HTTP request to appear from `ip` (used to
    /// simulate WAN clients without needing a non-LAN address). When `None`, real
    /// loopback `ConnectInfo` is used.
    async fn start(
        upload_kbps: u64,
        download_kbps: u64,
        throttle_lan: bool,
        mock_peer: Option<IpAddr>,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(BrokerStore::open(dir.path()).unwrap());
        let state = ServerState {
            broker: Arc::clone(&store),
            upload_limiter: RateLimiter::from_kbps(upload_kbps),
            download_limiter: RateLimiter::from_kbps(download_kbps),
            throttle_lan,
        };
        let mut app: Router = setup_routes_with_state(state);
        if let Some(ip) = mock_peer {
            app = app.layer(MockConnectInfo(SocketAddr::new(ip, 43210)));
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = listener.local_addr().unwrap().to_string();
        let task = tokio::spawn(async move {
            if mock_peer.is_none() {
                let make_svc = app.into_make_service_with_connect_info::<SocketAddr>();
                let _ = axum::serve(listener, make_svc).await;
            } else {
                let _ = axum::serve(listener, app).await;
            }
        });

        // Create a valid session token for /blobs/* auth.
        let key = ed25519_dalek::SigningKey::generate(&mut rand_core::OsRng);
        let node_id = client_id_hex(&key.verifying_key());
        let (token, _) = store.create_session(&node_id);

        Self {
            _dir: dir,
            http_addr,
            store,
            token,
            task,
        }
    }
}

impl Drop for ThrottledBroker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn http_request(
    addr: &str,
    method: &str,
    path: &str,
    token: &str,
    body: &[u8],
) -> (u16, Vec<u8>) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let content_type = if path.ends_with("/manifest") {
        "Content-Type: application/json\r\n"
    } else {
        ""
    };
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\n{content_type}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    if !body.is_empty() {
        s.write_all(body).await.unwrap();
    }
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).await.unwrap();
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP response must contain header terminator");
    let status = String::from_utf8_lossy(&raw[..sep])
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, raw[sep + 4..].to_vec())
}

#[tokio::test]
async fn wan_blob_download_is_paced_while_lan_peer_is_exempt() {
    let payload = vec![0xABu8; 256 * 1024];
    let hash = sha256_bytes(&payload);

    // 128 KiB/s cap => burst 64 KiB, then 192 KiB takes >= ~1.5s.
    let wan = ThrottledBroker::start(
        128,
        0,
        false,
        Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 5))),
    )
    .await;
    wan.store.store_blob(&hash, &payload).unwrap();

    let start = Instant::now();
    let (status, body) = http_request(
        &wan.http_addr,
        "GET",
        &format!("/blobs/{hash}"),
        &wan.token,
        &[],
    )
    .await;
    let elapsed = start.elapsed();
    assert_eq!(status, 200);
    assert_eq!(body, payload);
    assert!(
        elapsed >= Duration::from_millis(1200),
        "WAN download was not paced: {elapsed:?}"
    );

    // Loopback peer with throttle_lan=false runs at full wire speed.
    let lan = ThrottledBroker::start(128, 0, false, None).await;
    lan.store.store_blob(&hash, &payload).unwrap();
    let start = Instant::now();
    let (status, body) = http_request(
        &lan.http_addr,
        "GET",
        &format!("/blobs/{hash}"),
        &lan.token,
        &[],
    )
    .await;
    let elapsed = start.elapsed();
    assert_eq!(status, 200);
    assert_eq!(body, payload);
    assert!(
        elapsed < Duration::from_millis(500),
        "LAN download should be exempt: {elapsed:?}"
    );
}

#[tokio::test]
async fn wan_chunk_upload_is_paced_by_download_cap() {
    // 128 KiB/s download cap => 64 KiB burst + 64 KiB => >= ~0.5s.
    let wan = ThrottledBroker::start(
        0,
        128,
        false,
        Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 7))),
    )
    .await;

    let payload = vec![0xCDu8; 128 * 1024];
    let blob_hash = sha256_bytes(&payload);
    let manifest = ChunkManifest {
        size: payload.len() as u64,
        chunk_size: BLOB_CHUNK_SIZE,
        chunk_hashes: vec![chunk_hash(&blob_hash, 0, &payload)],
    };
    let (status, _) = http_request(
        &wan.http_addr,
        "POST",
        &format!("/blobs/{blob_hash}/manifest"),
        &wan.token,
        &serde_json::to_vec(&manifest).unwrap(),
    )
    .await;
    assert_eq!(status, 201);

    let start = Instant::now();
    let (status, _) = http_request(
        &wan.http_addr,
        "PUT",
        &format!("/blobs/{blob_hash}/chunks/0"),
        &wan.token,
        &payload,
    )
    .await;
    let elapsed = start.elapsed();
    assert_eq!(status, 201);
    assert!(
        elapsed >= Duration::from_millis(400),
        "WAN chunk upload was not paced: {elapsed:?}"
    );
    assert_eq!(wan.store.read_chunk(&blob_hash, 0).unwrap(), Some(payload));
}

#[tokio::test]
async fn starter_config_scripts_declare_network_section() {
    for path in ["install.sh", "scripts/run-server.sh"] {
        let text = std::fs::read_to_string(path).unwrap();
        assert!(text.contains("[network]"), "{path} missing [network]");
        assert!(
            text.contains("max_upload_kbps = 0"),
            "{path} missing upload cap"
        );
        assert!(
            text.contains("max_download_kbps = 0"),
            "{path} missing download cap"
        );
        assert!(
            text.contains("throttle_lan = false"),
            "{path} missing throttle_lan"
        );
    }
}
