//! Integration tests for TLS 1.3 / `wss://` single-port transport and live
//! `DirectoryWatcher` -> `ClientSession::push_mutation` bidirectional synchronization.

use assert_cmd::cargo::cargo_bin_cmd;
use ed25519_dalek::SigningKey;
use f5::net::client::session::ClientSession;
use f5::net::server::ServerState;
use f5::net::server::routes::setup_routes_with_state;
use f5::net::server::store::BrokerStore;
use f5::net::tls::{
    build_tls_acceptor_from_pem, build_tls_client_config, generate_self_signed_pem,
    parse_server_name, serve_axum_tls,
};
use f5::protocol::sync::ConflictStrategy;
use f5::protocol::wire::FolderAcl;
use f5::sync::hash::sha256_bytes;
use rand_core::OsRng;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::tempdir;
use tokio::net::TcpListener;

async fn wait_until<F>(label: &str, mut cond: F)
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for: {label}");
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn run_f5(runtime_dir: &Path, args: &[&str]) -> String {
    let output = cargo_bin_cmd!("f5")
        .env("XDG_RUNTIME_DIR", runtime_dir)
        .env("IP_ADD", "127.0.0.1")
        .args(args)
        .output()
        .expect("failed to run f5");
    assert!(
        output.status.success(),
        "f5 {:?} failed:\nstdout: {}\nstderr: {}",
        args,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn extract_field(output: &str, key: &str) -> String {
    let prefix = format!("{key}: ");
    output
        .lines()
        .find_map(|line| {
            line.strip_prefix(&prefix)
                .map(str::trim)
                .map(str::to_string)
        })
        .unwrap_or_else(|| panic!("missing '{prefix}' in output:\n{output}"))
}

#[tokio::test]
async fn wss_single_port_pairing_binary_sync_and_untrusted_ca_rejection() {
    let broker_dir = tempdir().unwrap();
    let dir_a = tempdir().unwrap();
    let dir_b = tempdir().unwrap();
    let state_a = tempdir().unwrap();
    let state_b = tempdir().unwrap();

    let (cert_pem, key_pem) = generate_self_signed_pem(vec!["127.0.0.1".into()]).unwrap();
    let acceptor = build_tls_acceptor_from_pem(&cert_pem, &key_pem).unwrap();
    let trusted_cfg = build_tls_client_config(Some(&cert_pem)).unwrap();
    let untrusted_cfg = build_tls_client_config(None).unwrap();

    let store = Arc::new(BrokerStore::open(broker_dir.path()).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let authority = format!("127.0.0.1:{port}");
    let ws_url = format!("wss://{authority}/ws");

    let state = ServerState {
        broker: store,
        upload_limiter: None,
        download_limiter: None,
        throttle_lan: false,
    };
    let app = setup_routes_with_state(state);
    let server_task = tokio::spawn(serve_axum_tls(listener, app, acceptor));

    // 1. Client that does NOT trust the self-signed CA must fail the TLS handshake
    let untrusted_res = ClientSession::connect_wss(
        ws_url.clone(),
        authority.clone(),
        untrusted_cfg,
        parse_server_name("127.0.0.1").unwrap(),
        SigningKey::generate(&mut OsRng),
        state_a.path().join("untrusted.toml"),
    )
    .await;
    assert!(
        untrusted_res.is_err(),
        "client without server CA must reject self-signed TLS cert"
    );

    // 2. Plaintext TCP client trying to speak to the TLS 1.3 port must fail
    let plain_res = ClientSession::connect(
        authority.clone(),
        authority.clone(),
        SigningKey::generate(&mut OsRng),
        state_a.path().join("plain.toml"),
    )
    .await;
    assert!(
        plain_res.is_err(),
        "plaintext TCP must fail against TLS port"
    );

    // 3. Trusted TLS 1.3 clients connect over wss://, pair, and sync binary data over https:// blobs
    let client_a = ClientSession::connect_wss(
        ws_url.clone(),
        authority.clone(),
        Arc::clone(&trusted_cfg),
        parse_server_name("127.0.0.1").unwrap(),
        SigningKey::generate(&mut OsRng),
        state_a.path().join("folders.toml"),
    )
    .await
    .unwrap();
    let client_b = ClientSession::connect_wss(
        ws_url,
        authority,
        trusted_cfg,
        parse_server_name("127.0.0.1").unwrap(),
        SigningKey::generate(&mut OsRng),
        state_b.path().join("folders.toml"),
    )
    .await
    .unwrap();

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

    let payload = b"\x00TLS-1.3-binary-payload\xfe\xff";
    let rev = client_a
        .push_mutation(
            &folder_id,
            "secure/blob.bin",
            None,
            Some(payload),
            1_700_000_010,
        )
        .await
        .unwrap();
    assert_eq!(rev, 1);

    let dst_file = dir_b.path().join("secure/blob.bin");
    wait_until("peer B receives blob over WSS + HTTPS", || {
        fs::read(&dst_file).ok().as_deref() == Some(payload.as_slice())
    })
    .await;
    assert!(client_b.echo_suppressor().check_and_consume(
        &folder_id,
        "secure/blob.bin",
        Some(&sha256_bytes(payload))
    ));

    // Multi-chunk blob over HTTPS (> 1 MiB) exercises streaming chunk upload/download on TLS.
    let big_payload: Vec<u8> = (0..(2 * f5::protocol::wire::BLOB_CHUNK_SIZE + 17))
        .map(|i| (i.wrapping_mul(17) ^ (i >> 6)) as u8)
        .collect();
    let big_src = dir_a.path().join("secure/large.bin");
    fs::create_dir_all(big_src.parent().unwrap()).unwrap();
    fs::write(&big_src, &big_payload).unwrap();
    let big_hash = sha256_bytes(&big_payload);
    assert_eq!(
        client_a
            .push_mutation_from_file(
                &folder_id,
                "secure/large.bin",
                None,
                &big_src,
                1_700_000_011
            )
            .await
            .unwrap(),
        2
    );
    let big_dst = dir_b.path().join("secure/large.bin");
    wait_until("peer B receives multi-chunk blob over WSS + HTTPS", || {
        fs::read(&big_dst).ok().as_deref() == Some(big_payload.as_slice())
    })
    .await;
    assert!(client_b.echo_suppressor().check_and_consume(
        &folder_id,
        "secure/large.bin",
        Some(&big_hash)
    ));

    server_task.abort();
}

#[test]
fn live_daemon_watcher_syncs_paired_folders_bidirectionally_over_wss() {
    let srv_rt = tempdir().unwrap();
    let cli_a_rt = tempdir().unwrap();
    let cli_b_rt = tempdir().unwrap();
    let srv_cfg_dir = tempdir().unwrap();
    let cli_a_cfg_dir = tempdir().unwrap();
    let cli_b_cfg_dir = tempdir().unwrap();
    let folder_a = tempdir().unwrap();
    let folder_b = tempdir().unwrap();

    let srv_port = free_port();
    let cli_a_port = free_port();
    let cli_b_port = free_port();
    let cert_path = srv_cfg_dir.path().join("server.crt");
    let key_path = srv_cfg_dir.path().join("server.key");

    let srv_cfg = srv_cfg_dir.path().join("server.toml");
    fs::write(
        &srv_cfg,
        format!(
            "role = \"server\"\n[server]\nip = \"127.0.0.1\"\nport = {srv_port}\ntls_cert_path = {:?}\ntls_key_path = {:?}\n",
            cert_path, key_path
        ),
    )
    .unwrap();

    let cli_a_cfg = cli_a_cfg_dir.path().join("client.toml");
    fs::write(
        &cli_a_cfg,
        format!(
            "role = \"client\"\n[client]\nport = {cli_a_port}\ntls_ca_path = {:?}\n[server]\nip = \"127.0.0.1\"\nport = {srv_port}\n",
            cert_path
        ),
    )
    .unwrap();

    let cli_b_cfg = cli_b_cfg_dir.path().join("client.toml");
    fs::write(
        &cli_b_cfg,
        format!(
            "role = \"client\"\n[client]\nport = {cli_b_port}\ntls_ca_path = {:?}\n[server]\nip = \"127.0.0.1\"\nport = {srv_port}\n",
            cert_path
        ),
    )
    .unwrap();

    // Start TLS 1.3 server (auto-generates self-signed cert/key) and both WSS clients
    run_f5(
        srv_rt.path(),
        &["init", "--config-path", srv_cfg.to_str().unwrap()],
    );
    assert!(cert_path.exists() && key_path.exists());

    run_f5(
        cli_a_rt.path(),
        &["init", "--config-path", cli_a_cfg.to_str().unwrap()],
    );
    run_f5(
        cli_b_rt.path(),
        &["init", "--config-path", cli_b_cfg.to_str().unwrap()],
    );

    assert!(run_f5(cli_a_rt.path(), &["status"]).contains("wss://127.0.0.1"));
    assert!(run_f5(cli_b_rt.path(), &["status"]).contains("wss://127.0.0.1"));

    // Pair directories via Mode A invite
    let created = run_f5(
        cli_a_rt.path(),
        &[
            "pair",
            "create",
            folder_a.path().to_str().unwrap(),
            "--acl",
            "read-write",
            "--config-path",
            cli_a_cfg.to_str().unwrap(),
        ],
    );
    let token = extract_field(&created, "token");
    let folder_id = extract_field(&created, "folder_id");
    run_f5(
        cli_b_rt.path(),
        &[
            "pair",
            "join",
            &token,
            folder_b.path().to_str().unwrap(),
            "--config-path",
            cli_b_cfg.to_str().unwrap(),
        ],
    );

    // Watch both paired folders using the `folder://<id>` destination
    let dest = format!("folder://{folder_id}");
    run_f5(
        cli_a_rt.path(),
        &[
            "watch",
            folder_a.path().to_str().unwrap(),
            &dest,
            "--config-path",
            cli_a_cfg.to_str().unwrap(),
            "--debounce",
            "40",
        ],
    );
    run_f5(
        cli_b_rt.path(),
        &[
            "watch",
            folder_b.path().to_str().unwrap(),
            &dest,
            "--config-path",
            cli_b_cfg.to_str().unwrap(),
            "--debounce",
            "40",
        ],
    );

    // 1. Create on A -> appears on B
    let file_a = folder_a.path().join("hello.txt");
    let file_b = folder_b.path().join("hello.txt");
    fs::write(&file_a, "from A v1").unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline
        && fs::read_to_string(&file_b).ok().as_deref() != Some("from A v1")
    {
        std::thread::sleep(Duration::from_millis(30));
    }
    assert_eq!(fs::read_to_string(&file_b).unwrap(), "from A v1");

    // 2. Edit on B -> syncs back to A (bidirectional, echo-suppressed)
    fs::write(&file_b, "from B v2").unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline
        && fs::read_to_string(&file_a).ok().as_deref() != Some("from B v2")
    {
        std::thread::sleep(Duration::from_millis(30));
    }
    assert_eq!(fs::read_to_string(&file_a).unwrap(), "from B v2");

    // 3. Delete on A -> deleted on B
    fs::remove_file(&file_a).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && file_b.exists() {
        std::thread::sleep(Duration::from_millis(30));
    }
    assert!(!file_b.exists());

    // Clean shutdown
    run_f5(cli_a_rt.path(), &["stop"]);
    run_f5(cli_b_rt.path(), &["stop"]);
    run_f5(srv_rt.path(), &["stop"]);
}
