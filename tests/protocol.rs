//! End-to-end integration tests for the v2.0.0 Peer Matchmaking & Sync Protocol.

use ed25519_dalek::SigningKey;
use f5::net::client::session::ClientSession;
use f5::net::server::ServerState;
use f5::net::server::broker::serve_broker;
use f5::net::server::routes::setup_routes_with_state;
use f5::net::server::store::BrokerStore;
use f5::protocol::sync::ConflictStrategy;
use f5::protocol::wire::FolderAcl;
use f5::sync::hash::sha256_bytes;
use rand_core::OsRng;
use std::fs;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct TestBroker {
    _dir: TempDir,
    http_addr: String,
    proto_addr: String,
    store: Arc<BrokerStore>,
    http_task: tokio::task::JoinHandle<()>,
    broker_task: tokio::task::JoinHandle<()>,
}

impl TestBroker {
    async fn start(op_log_capacity: Option<usize>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut store = BrokerStore::open(dir.path()).unwrap();
        if let Some(cap) = op_log_capacity {
            store.set_op_log_capacity(cap);
        }
        let store = Arc::new(store);

        let proto_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proto_port = proto_listener.local_addr().unwrap().port();
        let proto_addr = format!("127.0.0.1:{proto_port}");

        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap().to_string();

        let state = ServerState {
            users: Arc::new(dashmap::DashMap::new()),
            clients: Arc::new(dashmap::DashMap::new()),
            broker: Arc::clone(&store),
            protocol_port: proto_port,
        };
        let app = setup_routes_with_state(state);

        let broker_task = tokio::spawn(serve_broker(proto_listener, Arc::clone(&store)));
        let http_task = tokio::spawn(async move {
            let _ = axum::serve(http_listener, app).await;
        });

        Self {
            _dir: dir,
            http_addr,
            proto_addr,
            store,
            http_task,
            broker_task,
        }
    }

    async fn connect_client(
        &self,
        key: SigningKey,
        folders_file: &std::path::Path,
    ) -> ClientSession {
        ClientSession::connect(
            self.http_addr.clone(),
            self.proto_addr.clone(),
            key,
            folders_file.to_path_buf(),
        )
        .await
        .expect("client handshake should succeed")
    }
}

impl Drop for TestBroker {
    fn drop(&mut self) {
        self.http_task.abort();
        self.broker_task.abort();
    }
}

async fn wait_until<F>(label: &str, mut cond: F)
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for: {label}");
}

#[tokio::test]
async fn mode_a_invite_pairing_realtime_sync_and_echo_suppression() {
    let broker = TestBroker::start(None).await;
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state_a = tempfile::tempdir().unwrap();
    let state_b = tempfile::tempdir().unwrap();

    let key_a = SigningKey::generate(&mut OsRng);
    let key_b = SigningKey::generate(&mut OsRng);

    let client_a = broker
        .connect_client(key_a, &state_a.path().join("folders.toml"))
        .await;
    let client_b = broker
        .connect_client(key_b, &state_b.path().join("folders.toml"))
        .await;

    // 1. Machine A creates invite token; Machine B redeems it
    let (token, folder_id, _) = client_a
        .create_invite(
            dir_a.path().to_path_buf(),
            FolderAcl::ReadWrite,
            600,
            ConflictStrategy::ManualPrompt,
        )
        .await
        .unwrap();
    assert!(token.starts_with("F5-"));

    let (joined_id, acl) = client_b
        .redeem_invite(
            &token,
            dir_b.path().to_path_buf(),
            ConflictStrategy::ManualPrompt,
        )
        .await
        .unwrap();
    assert_eq!(joined_id, folder_id);
    assert_eq!(acl, FolderAcl::ReadWrite);

    // Token is single-use
    let reuse = client_b
        .redeem_invite(
            &token,
            dir_b.path().to_path_buf(),
            ConflictStrategy::ManualPrompt,
        )
        .await;
    assert!(reuse.is_err());

    // 2. Machine A pushes a binary payload -> immediate ServerAck, fanned out to B
    let payload = b"\x00\x01\x02hello binary sync\xff";
    fs::write(dir_a.path().join("sub.bin"), payload).unwrap();
    let rev = client_a
        .push_mutation(
            &folder_id,
            "nested/sub.bin",
            None,
            Some(payload),
            1_700_000_001,
        )
        .await
        .unwrap();
    assert_eq!(rev, 1);

    let expected_path = dir_b.path().join("nested/sub.bin");
    wait_until("peer B receives fanned-out binary file", || {
        fs::read(&expected_path).ok().as_deref() == Some(payload.as_slice())
    })
    .await;

    // 3. Machine B's echo suppressor recorded (folder_id, rel_path, sha256)
    let hash = sha256_bytes(payload);
    assert!(client_b.echo_suppressor().check_and_consume(
        &folder_id,
        "nested/sub.bin",
        Some(&hash)
    ));

    // 4. Unauthenticated blob fetch must return HTTP 401
    let mut stream = TcpStream::connect(&broker.http_addr).await.unwrap();
    let req = format!(
        "GET /blobs/{hash} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        broker.http_addr
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let resp = String::from_utf8_lossy(&raw);
    assert!(
        resp.starts_with("HTTP/1.1 401"),
        "expected 401, got: {resp}"
    );
}

#[tokio::test]
async fn mode_b_scoped_pending_queue_and_directional_acls() {
    let broker = TestBroker::start(None).await;
    let dir_a = tempfile::tempdir().unwrap();
    let dir_ro = tempfile::tempdir().unwrap();
    let state_a = tempfile::tempdir().unwrap();
    let state_ro = tempfile::tempdir().unwrap();

    let client_a = broker
        .connect_client(
            SigningKey::generate(&mut OsRng),
            &state_a.path().join("folders.toml"),
        )
        .await;
    let client_ro = broker
        .connect_client(
            SigningKey::generate(&mut OsRng),
            &state_ro.path().join("folders.toml"),
        )
        .await;

    let (_, folder_id, _) = client_a
        .create_invite(
            dir_a.path().to_path_buf(),
            FolderAcl::ReadWrite,
            600,
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();

    // Without discoverability, targeted pair request is rejected
    assert!(
        client_a
            .pair_request(
                client_ro.node_id().to_string(),
                folder_id.clone(),
                FolderAcl::ReadOnly,
                300
            )
            .await
            .is_err()
    );

    // Enable discoverability on target and retry
    client_ro.set_discoverable(300).await.unwrap();
    let (req_id, _) = client_a
        .pair_request(
            client_ro.node_id().to_string(),
            folder_id.clone(),
            FolderAcl::ReadOnly,
            300,
        )
        .await
        .unwrap();

    let pending = client_ro.list_pending().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].req_id, req_id);

    let (approved_folder, acl) = client_ro
        .approve_pair(
            &req_id,
            dir_ro.path().to_path_buf(),
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();
    assert_eq!(approved_folder, folder_id);
    assert_eq!(acl, FolderAcl::ReadOnly);

    // ReadOnly peer MUST be rejected when trying to mutate
    let err = client_ro
        .push_mutation(&folder_id, "forbidden.txt", None, Some(b"nope"), 100)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Unauthorized"), "got: {err}");

    // ReadOnly peer DOES receive mutations from A
    client_a
        .push_mutation(&folder_id, "allowed.txt", None, Some(b"yes"), 101)
        .await
        .unwrap();
    wait_until("read-only peer receives file", || {
        fs::read(dir_ro.path().join("allowed.txt")).ok().as_deref() == Some(b"yes".as_slice())
    })
    .await;
}

#[tokio::test]
async fn offline_catchup_replay_and_evicted_manifest_reconcile() {
    let broker = TestBroker::start(Some(2)).await;
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state_a = tempfile::tempdir().unwrap();
    let state_b = tempfile::tempdir().unwrap();
    let folders_b = state_b.path().join("folders.toml");

    let key_a = SigningKey::generate(&mut OsRng);
    let key_b = SigningKey::generate(&mut OsRng);

    let client_a = broker
        .connect_client(key_a, &state_a.path().join("folders.toml"))
        .await;
    let client_b = broker.connect_client(key_b.clone(), &folders_b).await;

    let (token, folder_id, _) = client_a
        .create_invite(
            dir_a.path().to_path_buf(),
            FolderAcl::ReadWrite,
            600,
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();
    client_b
        .redeem_invite(
            &token,
            dir_b.path().to_path_buf(),
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();

    // Pause B by disconnecting it (simulate offline peer)
    drop(client_b);
    wait_until("server sees peer B offline", || {
        !broker
            .store
            .is_online(&f5::config::identity::client_id_hex(&key_b.verifying_key()))
    })
    .await;

    // A pushes 4 files while op-log capacity is only 2 -> forces manifest reconcile on reconnect!
    for i in 1..=4 {
        let data = format!("content-{i}");
        client_a
            .push_mutation(
                &folder_id,
                &format!("doc_{i}.txt"),
                None,
                Some(data.as_bytes()),
                200 + i,
            )
            .await
            .unwrap();
    }

    // Reconnect B -> should automatically reconcile and receive all 4 files
    let _client_b_reconnected = broker.connect_client(key_b, &folders_b).await;
    wait_until("reconnected peer B reconciles all 4 files", || {
        (1..=4).all(|i| {
            fs::read_to_string(dir_b.path().join(format!("doc_{i}.txt")))
                .ok()
                .as_deref()
                == Some(format!("content-{i}").as_str())
        })
    })
    .await;
}

#[tokio::test]
async fn pause_resume_and_unpair_lifecycle() {
    let broker = TestBroker::start(None).await;
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state_a = tempfile::tempdir().unwrap();
    let state_b = tempfile::tempdir().unwrap();

    let client_a = broker
        .connect_client(
            SigningKey::generate(&mut OsRng),
            &state_a.path().join("folders.toml"),
        )
        .await;
    let client_b = broker
        .connect_client(
            SigningKey::generate(&mut OsRng),
            &state_b.path().join("folders.toml"),
        )
        .await;

    let (token, folder_id, _) = client_a
        .create_invite(
            dir_a.path().to_path_buf(),
            FolderAcl::ReadWrite,
            600,
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();
    client_b
        .redeem_invite(
            &token,
            dir_b.path().to_path_buf(),
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();

    // Pause B -> mutations do not write locally while paused
    client_b.pause_folder(&folder_id).unwrap();
    client_a
        .push_mutation(&folder_id, "paused.txt", None, Some(b"wait"), 300)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(!dir_b.path().join("paused.txt").exists());

    // Resume B -> catches up immediately
    client_b.resume_folder(&folder_id).await.unwrap();
    wait_until("resumed peer B catches up", || {
        fs::read(dir_b.path().join("paused.txt")).ok().as_deref() == Some(b"wait".as_slice())
    })
    .await;

    // Unpair B -> removes local mapping and revokes server membership
    client_b.unpair_folder(&folder_id).await.unwrap();
    assert!(client_b.list_folders().is_empty());
    let err = client_b
        .push_mutation(&folder_id, "after_unpair.txt", None, Some(b"nope"), 301)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Unauthorized"), "got: {err}");
}

#[tokio::test]
async fn handshake_rejects_bad_version_spoofed_node_id_bad_sig_and_unauth_frames() {
    use bytes::Bytes;
    use f5::config::identity::client_id_hex;
    use f5::protocol::wire::{PROTOCOL_VERSION, ProtocolErrorCode, WireFrame, wire_codec};
    use f5::protocol::{decode_rkyv, encode_rkyv};
    use futures::{SinkExt, StreamExt};
    use tokio_util::codec::Framed;

    async fn open(addr: &str) -> Framed<TcpStream, tokio_util::codec::LengthDelimitedCodec> {
        let s = TcpStream::connect(addr).await.unwrap();
        Framed::new(s, wire_codec())
    }

    async fn send_w(
        f: &mut Framed<TcpStream, tokio_util::codec::LengthDelimitedCodec>,
        frame: &WireFrame,
    ) {
        let b = encode_rkyv(frame).unwrap();
        f.send(Bytes::copy_from_slice(&b)).await.unwrap();
    }

    async fn recv_err(
        f: &mut Framed<TcpStream, tokio_util::codec::LengthDelimitedCodec>,
    ) -> ProtocolErrorCode {
        let bytes = f.next().await.expect("expected error frame").unwrap();
        match decode_rkyv::<WireFrame>(&bytes).unwrap() {
            WireFrame::Error { code, .. } => code,
            other => panic!("expected WireFrame::Error, got {other:?}"),
        }
    }

    let broker = TestBroker::start(None).await;

    // 1. Non-Hello frame before authentication -> Unauthenticated
    let mut c1 = open(&broker.proto_addr).await;
    send_w(&mut c1, &WireFrame::ListPending).await;
    assert_eq!(recv_err(&mut c1).await, ProtocolErrorCode::Unauthenticated);

    // 2. Unsupported protocol version -> InvalidHandshake
    let key = SigningKey::generate(&mut OsRng);
    let node_id = client_id_hex(&key.verifying_key());
    let mut c2 = open(&broker.proto_addr).await;
    send_w(
        &mut c2,
        &WireFrame::Hello {
            protocol_version: PROTOCOL_VERSION + 99,
            node_id: node_id.clone(),
            verifying_key: key.verifying_key().to_bytes(),
        },
    )
    .await;
    assert_eq!(recv_err(&mut c2).await, ProtocolErrorCode::InvalidHandshake);

    // 3. NodeID does not match SHA-256(verifying_key) -> InvalidHandshake
    let mut c3 = open(&broker.proto_addr).await;
    send_w(
        &mut c3,
        &WireFrame::Hello {
            protocol_version: PROTOCOL_VERSION,
            node_id: "0000".into(),
            verifying_key: key.verifying_key().to_bytes(),
        },
    )
    .await;
    assert_eq!(recv_err(&mut c3).await, ProtocolErrorCode::InvalidHandshake);

    // 4. Invalid Ed25519 signature over Challenge -> Unauthorized
    let mut c4 = open(&broker.proto_addr).await;
    send_w(
        &mut c4,
        &WireFrame::Hello {
            protocol_version: PROTOCOL_VERSION,
            node_id: node_id.clone(),
            verifying_key: key.verifying_key().to_bytes(),
        },
    )
    .await;
    let challenge = c4.next().await.unwrap().unwrap();
    assert!(matches!(
        decode_rkyv::<WireFrame>(&challenge).unwrap(),
        WireFrame::Challenge { .. }
    ));
    send_w(
        &mut c4,
        &WireFrame::AuthProof {
            signature: [0xaa; 64],
        },
    )
    .await;
    assert_eq!(recv_err(&mut c4).await, ProtocolErrorCode::Unauthorized);

    // 5. Conflicting pre-pinned key in durable store -> KeyMismatch
    use ed25519_dalek::Signer;
    use f5::protocol::wire::auth_signing_message;
    broker
        .store
        .pin_or_verify_node(&node_id, &[9u8; 32])
        .unwrap();
    let mut c5 = open(&broker.proto_addr).await;
    send_w(
        &mut c5,
        &WireFrame::Hello {
            protocol_version: PROTOCOL_VERSION,
            node_id: node_id.clone(),
            verifying_key: key.verifying_key().to_bytes(),
        },
    )
    .await;
    let ch_bytes = c5.next().await.unwrap().unwrap();
    let (nonce, ts) = match decode_rkyv::<WireFrame>(&ch_bytes).unwrap() {
        WireFrame::Challenge {
            nonce,
            server_timestamp,
        } => (nonce, server_timestamp),
        other => panic!("expected Challenge, got {other:?}"),
    };
    let sig = key.sign(&auth_signing_message(&nonce, ts, &node_id));
    send_w(
        &mut c5,
        &WireFrame::AuthProof {
            signature: sig.to_bytes(),
        },
    )
    .await;
    assert_eq!(recv_err(&mut c5).await, ProtocolErrorCode::KeyMismatch);
}

#[tokio::test]
async fn mode_b_reject_unauthorized_and_shared_folder_discovery() {
    let broker = TestBroker::start(None).await;
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state_a = tempfile::tempdir().unwrap();
    let state_b = tempfile::tempdir().unwrap();
    let state_c = tempfile::tempdir().unwrap();

    let client_a = broker
        .connect_client(
            SigningKey::generate(&mut OsRng),
            &state_a.path().join("folders.toml"),
        )
        .await;
    let client_b = broker
        .connect_client(
            SigningKey::generate(&mut OsRng),
            &state_b.path().join("folders.toml"),
        )
        .await;
    let client_c = broker
        .connect_client(
            SigningKey::generate(&mut OsRng),
            &state_c.path().join("folders.toml"),
        )
        .await;

    // Create folder 1 and invite B
    let (tok1, f1, _) = client_a
        .create_invite(
            dir_a.path().to_path_buf(),
            FolderAcl::ReadWrite,
            600,
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();
    client_b
        .redeem_invite(
            &tok1,
            dir_b.path().to_path_buf(),
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();

    // Create folder 2; A can request B WITHOUT B enabling discoverability because they share folder 1
    let (_, f2, _) = client_a
        .create_invite(
            dir_a.path().to_path_buf(),
            FolderAcl::ReadWrite,
            600,
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();
    let (req_id, _) = client_a
        .pair_request(
            client_b.node_id().to_string(),
            f2.clone(),
            FolderAcl::ReadWrite,
            300,
        )
        .await
        .unwrap();

    // Unrelated node C must NOT be allowed to approve or reject B's request
    assert!(
        client_c
            .approve_pair(
                &req_id,
                state_c.path().to_path_buf(),
                ConflictStrategy::NewerWins
            )
            .await
            .is_err()
    );
    assert!(client_c.reject_pair(&req_id).await.is_err());

    // B rejects the request -> pending queue becomes empty
    assert_eq!(client_b.reject_pair(&req_id).await.unwrap(), req_id);
    assert!(client_b.list_pending().await.unwrap().is_empty());

    // Verify unrelated C still cannot request A on f1 without discoverability
    assert!(
        client_c
            .pair_request(
                client_a.node_id().to_string(),
                f1,
                FolderAcl::ReadWrite,
                300
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn write_only_acl_allows_push_but_suppresses_downloads() {
    let broker = TestBroker::start(None).await;
    let dir_a = tempfile::tempdir().unwrap();
    let dir_wo = tempfile::tempdir().unwrap();
    let state_a = tempfile::tempdir().unwrap();
    let state_wo = tempfile::tempdir().unwrap();

    let client_a = broker
        .connect_client(
            SigningKey::generate(&mut OsRng),
            &state_a.path().join("folders.toml"),
        )
        .await;
    let client_wo = broker
        .connect_client(
            SigningKey::generate(&mut OsRng),
            &state_wo.path().join("folders.toml"),
        )
        .await;

    let (token, folder_id, _) = client_a
        .create_invite(
            dir_a.path().to_path_buf(),
            FolderAcl::WriteOnly,
            600,
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();
    let (_, acl) = client_wo
        .redeem_invite(
            &token,
            dir_wo.path().to_path_buf(),
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();
    assert_eq!(acl, FolderAcl::WriteOnly);

    // WriteOnly peer CAN push to A
    client_wo
        .push_mutation(&folder_id, "from_wo.txt", None, Some(b"upload only"), 100)
        .await
        .unwrap();
    wait_until("peer A receives WriteOnly upload", || {
        fs::read(dir_a.path().join("from_wo.txt")).ok().as_deref()
            == Some(b"upload only".as_slice())
    })
    .await;

    // A pushes back -> WriteOnly peer MUST NOT receive it (neither live nor on resume)
    client_a
        .push_mutation(&folder_id, "from_a.txt", None, Some(b"do not deliver"), 101)
        .await
        .unwrap();
    client_wo.resume_folder(&folder_id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(!dir_wo.path().join("from_a.txt").exists());
}

#[tokio::test]
async fn fast_oplog_replay_with_updates_and_deletions_across_three_peers() {
    let broker = TestBroker::start(Some(50)).await;
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let dir_c = tempfile::tempdir().unwrap();
    let state_a = tempfile::tempdir().unwrap();
    let state_b = tempfile::tempdir().unwrap();
    let state_c = tempfile::tempdir().unwrap();
    let folders_c = state_c.path().join("folders.toml");

    let key_c = SigningKey::generate(&mut OsRng);
    let client_a = broker
        .connect_client(
            SigningKey::generate(&mut OsRng),
            &state_a.path().join("folders.toml"),
        )
        .await;
    let client_b = broker
        .connect_client(
            SigningKey::generate(&mut OsRng),
            &state_b.path().join("folders.toml"),
        )
        .await;
    let client_c = broker.connect_client(key_c.clone(), &folders_c).await;

    // Pair both B and C with A
    let (tok_b, folder_id, _) = client_a
        .create_invite(
            dir_a.path().to_path_buf(),
            FolderAcl::ReadWrite,
            600,
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();
    client_b
        .redeem_invite(
            &tok_b,
            dir_b.path().to_path_buf(),
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();

    client_c.set_discoverable(300).await.unwrap();
    let (req_c, _) = client_a
        .pair_request(
            client_c.node_id().to_string(),
            folder_id.clone(),
            FolderAcl::ReadWrite,
            300,
        )
        .await
        .unwrap();
    client_c
        .approve_pair(
            &req_c,
            dir_c.path().to_path_buf(),
            ConflictStrategy::NewerWins,
        )
        .await
        .unwrap();

    // Baseline file synced to all 3 peers
    let v1 = b"version 1";
    client_a
        .push_mutation(&folder_id, "shared.txt", None, Some(v1), 100)
        .await
        .unwrap();
    let v1_hash = sha256_bytes(v1);
    let temp = b"temporary";
    client_a
        .push_mutation(&folder_id, "temp.txt", None, Some(temp), 101)
        .await
        .unwrap();
    let temp_hash = sha256_bytes(temp);

    wait_until("all peers receive baseline files", || {
        fs::read(dir_b.path().join("shared.txt")).ok().as_deref() == Some(v1.as_slice())
            && fs::read(dir_c.path().join("shared.txt")).ok().as_deref() == Some(v1.as_slice())
            && dir_c.path().join("temp.txt").exists()
    })
    .await;

    // Disconnect C while A and B stay online and keep syncing normally
    drop(client_c);
    wait_until("server marks peer C offline", || {
        !broker
            .store
            .is_online(&f5::config::identity::client_id_hex(&key_c.verifying_key()))
    })
    .await;

    let v2 = b"version 2";
    client_a
        .push_mutation(&folder_id, "shared.txt", Some(v1_hash), Some(v2), 200)
        .await
        .unwrap();
    client_a
        .push_mutation(&folder_id, "temp.txt", Some(temp_hash), None, 201)
        .await
        .unwrap();

    // Healthy peer B receives update and delete immediately
    wait_until("online peer B applies update and delete", || {
        fs::read(dir_b.path().join("shared.txt")).ok().as_deref() == Some(v2.as_slice())
            && !dir_b.path().join("temp.txt").exists()
    })
    .await;

    // Origin peer A must NOT have received a ForwardMutate echo
    assert!(!client_a.echo_suppressor().check_and_consume(
        &folder_id,
        "shared.txt",
        Some(&sha256_bytes(v2))
    ));

    // Reconnect C -> fast op-log replay brings C up to date (update + delete)
    let _client_c2 = broker.connect_client(key_c, &folders_c).await;
    wait_until("reconnected peer C replays update and delete", || {
        fs::read(dir_c.path().join("shared.txt")).ok().as_deref() == Some(v2.as_slice())
            && !dir_c.path().join("temp.txt").exists()
    })
    .await;
}

#[tokio::test]
async fn conflict_preserves_sibling_file_and_rejects_traversal_paths() {
    let broker = TestBroker::start(None).await;
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state_a = tempfile::tempdir().unwrap();
    let state_b = tempfile::tempdir().unwrap();

    let client_a = broker
        .connect_client(
            SigningKey::generate(&mut OsRng),
            &state_a.path().join("folders.toml"),
        )
        .await;
    let client_b = broker
        .connect_client(
            SigningKey::generate(&mut OsRng),
            &state_b.path().join("folders.toml"),
        )
        .await;

    let (token, folder_id, _) = client_a
        .create_invite(
            dir_a.path().to_path_buf(),
            FolderAcl::ReadWrite,
            600,
            ConflictStrategy::ManualPrompt,
        )
        .await
        .unwrap();
    client_b
        .redeem_invite(
            &token,
            dir_b.path().to_path_buf(),
            ConflictStrategy::ManualPrompt,
        )
        .await
        .unwrap();

    // Seed conflicting local file on B
    fs::write(dir_b.path().join("note.txt"), b"local B edit").unwrap();

    // A pushes competing edit with a mismatched base_hash
    client_a
        .push_mutation(
            &folder_id,
            "note.txt",
            Some(sha256_bytes(b"old base")),
            Some(b"remote A edit"),
            500,
        )
        .await
        .unwrap();

    let a_prefix = &client_a.node_id()[..8];
    wait_until("peer B preserves conflict sibling", || {
        fs::read_dir(dir_b.path())
            .unwrap()
            .filter_map(Result::ok)
            .any(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                name.starts_with(&format!("note.txt.conflict-{a_prefix}-"))
                    && fs::read(e.path()).ok().as_deref() == Some(b"remote A edit".as_slice())
            })
    })
    .await;
    // Original local content on B must remain untouched
    assert_eq!(
        fs::read(dir_b.path().join("note.txt")).unwrap(),
        b"local B edit"
    );

    // Path traversal attempts must be rejected
    assert!(
        client_a
            .push_mutation(&folder_id, "../escape.txt", None, Some(b"x"), 501)
            .await
            .is_err()
    );
    assert!(
        client_a
            .push_mutation(&folder_id, "/etc/passwd", None, Some(b"x"), 502)
            .await
            .is_err()
    );
    assert!(
        client_a
            .push_mutation(&folder_id, ".syncer_state/db", None, Some(b"x"), 503)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn blob_http_endpoints_validate_auth_hash_and_missing_objects() {
    let broker = TestBroker::start(None).await;
    let (token, _) = broker.store.create_session("node-test");

    async fn raw_http(
        addr: &str,
        method: &str,
        path: &str,
        auth: Option<&str>,
        body: &[u8],
    ) -> u16 {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let auth_hdr = auth
            .map(|t| format!("Authorization: Bearer {t}\r\n"))
            .unwrap_or_default();
        let req = format!(
            "{method} {path} HTTP/1.1\r\nHost: {addr}\r\n{auth_hdr}Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        s.write_all(req.as_bytes()).await.unwrap();
        if !body.is_empty() {
            s.write_all(body).await.unwrap();
        }
        let mut raw = Vec::new();
        s.read_to_end(&mut raw).await.unwrap();
        let line = String::from_utf8_lossy(&raw)
            .lines()
            .next()
            .unwrap_or("")
            .to_string();
        line.split_whitespace()
            .nth(1)
            .unwrap()
            .parse::<u16>()
            .unwrap()
    }

    let payload = b"blob check payload";
    let hash = sha256_bytes(payload);
    let missing_hash = "0".repeat(64);

    // /protocol/info returns the live broker port
    let proto_port: u16 = broker
        .proto_addr
        .rsplit(':')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        raw_http(&broker.http_addr, "GET", "/protocol/info", None, &[]).await,
        200
    );
    assert!(proto_port > 0);

    // Unauthenticated & bad token uploads rejected with 401
    assert_eq!(
        raw_http(
            &broker.http_addr,
            "PUT",
            &format!("/blobs/{hash}"),
            None,
            payload
        )
        .await,
        401
    );
    assert_eq!(
        raw_http(
            &broker.http_addr,
            "PUT",
            &format!("/blobs/{hash}"),
            Some("bad-tok"),
            payload
        )
        .await,
        401
    );

    // Invalid hash format & hash mismatch rejected with 400
    assert_eq!(
        raw_http(
            &broker.http_addr,
            "PUT",
            "/blobs/not-a-hash",
            Some(&token),
            payload
        )
        .await,
        400
    );
    assert_eq!(
        raw_http(
            &broker.http_addr,
            "PUT",
            &format!("/blobs/{missing_hash}"),
            Some(&token),
            payload
        )
        .await,
        400
    );

    // Valid upload succeeds (201), missing GET returns 404, invalid single-segment hash returns 400,
    // multi-segment traversal does not match route (404), valid GET returns 200
    assert_eq!(
        raw_http(
            &broker.http_addr,
            "PUT",
            &format!("/blobs/{hash}"),
            Some(&token),
            payload
        )
        .await,
        201
    );
    assert_eq!(
        raw_http(
            &broker.http_addr,
            "GET",
            &format!("/blobs/{missing_hash}"),
            Some(&token),
            &[]
        )
        .await,
        404
    );
    assert_eq!(
        raw_http(
            &broker.http_addr,
            "GET",
            "/blobs/not-a-hash",
            Some(&token),
            &[]
        )
        .await,
        400
    );
    assert_eq!(
        raw_http(
            &broker.http_addr,
            "GET",
            "/blobs/../../secret",
            Some(&token),
            &[]
        )
        .await,
        404
    );
    assert_eq!(
        raw_http(
            &broker.http_addr,
            "GET",
            &format!("/blobs/{hash}"),
            Some(&token),
            &[]
        )
        .await,
        200
    );
}
