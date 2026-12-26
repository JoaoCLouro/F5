//! End-to-end CLI + multi-daemon integration tests exercising the full `f5` binary stack
//! (CLI parsing -> UDS IPC -> daemon control handlers -> client/server broker protocol).

use assert_cmd::cargo::cargo_bin_cmd;
use std::fs;
use std::net::TcpListener;
use std::path::Path;
use tempfile::tempdir;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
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
        .expect("failed to execute f5 binary");
    assert!(
        output.status.success(),
        "f5 {:?} failed:\nstdout: {}\nstderr: {}",
        args,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn run_f5_expect_err(runtime_dir: &Path, args: &[&str]) -> String {
    let output = cargo_bin_cmd!("f5")
        .env("XDG_RUNTIME_DIR", runtime_dir)
        .env("IP_ADD", "127.0.0.1")
        .args(args)
        .output()
        .expect("failed to execute f5 binary");
    assert!(
        !output.status.success(),
        "expected f5 {:?} to fail, stdout: {}",
        args,
        String::from_utf8_lossy(&output.stdout)
    );
    String::from_utf8_lossy(&output.stderr).into_owned()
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

#[test]
fn cli_full_protocol_lifecycle_with_server_and_two_clients() {
    let srv_rt = tempdir().unwrap();
    let cli_a_rt = tempdir().unwrap();
    let cli_b_rt = tempdir().unwrap();

    let srv_cfg_dir = tempdir().unwrap();
    let cli_a_cfg_dir = tempdir().unwrap();
    let cli_b_cfg_dir = tempdir().unwrap();
    let folder_a = tempdir().unwrap();
    let folder_b = tempdir().unwrap();

    let srv_http_port = free_port();
    let srv_proto_port = free_port();
    let cli_a_port = free_port();
    let cli_b_port = free_port();

    let srv_cfg = srv_cfg_dir.path().join("server.toml");
    fs::write(
        &srv_cfg,
        format!(
            "role = \"server\"\n[server]\nip = \"127.0.0.1\"\nport = {srv_http_port}\nprotocol_port = {srv_proto_port}\n"
        ),
    )
    .unwrap();

    let cli_a_cfg = cli_a_cfg_dir.path().join("client.toml");
    fs::write(
        &cli_a_cfg,
        format!(
            "role = \"client\"\n[client]\nport = {cli_a_port}\n[server]\nip = \"127.0.0.1\"\nport = {srv_http_port}\nprotocol_port = {srv_proto_port}\n"
        ),
    )
    .unwrap();

    let cli_b_cfg = cli_b_cfg_dir.path().join("client.toml");
    fs::write(
        &cli_b_cfg,
        format!(
            "role = \"client\"\n[client]\nport = {cli_b_port}\n[server]\nip = \"127.0.0.1\"\nport = {srv_http_port}\nprotocol_port = {srv_proto_port}\n"
        ),
    )
    .unwrap();

    // 1. Start server and verify server rejects client-only protocol commands
    run_f5(
        srv_rt.path(),
        &["init", "--config-path", srv_cfg.to_str().unwrap()],
    );
    let srv_err = run_f5_expect_err(
        srv_rt.path(),
        &["pair", "create", folder_a.path().to_str().unwrap()],
    );
    assert!(
        srv_err.contains("Server mode only supports `init` and `stop`"),
        "got: {srv_err}"
    );

    // 2. Start client A & client B; check `status` shows connected
    run_f5(
        cli_a_rt.path(),
        &["init", "--config-path", cli_a_cfg.to_str().unwrap()],
    );
    run_f5(
        cli_b_rt.path(),
        &["init", "--config-path", cli_b_cfg.to_str().unwrap()],
    );

    let status_a = run_f5(cli_a_rt.path(), &["status"]);
    assert!(status_a.contains("connected"), "got: {status_a}");
    let status_b = run_f5(cli_b_rt.path(), &["status"]);
    assert!(status_b.contains("connected"), "got: {status_b}");

    // 3. Mode A pairing via CLI: `pair create` -> `pair join`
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
    assert!(token.starts_with("F5-"));

    let joined = run_f5(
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
    assert!(joined.contains(&folder_id), "got: {joined}");

    // 4. `discover --enable`, `pause`, `resume`, `pair pending`, and `unpair`
    let disc = run_f5(cli_b_rt.path(), &["discover", "--enable", "120"]);
    assert!(disc.contains("discoverable until"), "got: {disc}");

    let pending = run_f5(cli_b_rt.path(), &["pair", "pending"]);
    assert!(
        pending.contains("No pending pairing requests"),
        "got: {pending}"
    );

    let paused = run_f5(cli_b_rt.path(), &["pause", &folder_id]);
    assert!(paused.contains("Paused folder"), "got: {paused}");
    assert!(run_f5(cli_b_rt.path(), &["status"]).contains("paused=true"));

    let resumed = run_f5(cli_b_rt.path(), &["resume", &folder_id]);
    assert!(resumed.contains("Resumed folder"), "got: {resumed}");
    assert!(run_f5(cli_b_rt.path(), &["status"]).contains("paused=false"));

    let unpaired = run_f5(cli_b_rt.path(), &["unpair", &folder_id]);
    assert!(unpaired.contains("Unpaired folder"), "got: {unpaired}");
    assert!(run_f5(cli_b_rt.path(), &["status"]).contains("folders: 0"));

    // 5. Clean shutdown of all three daemons
    run_f5(cli_a_rt.path(), &["stop"]);
    run_f5(cli_b_rt.path(), &["stop"]);
    run_f5(srv_rt.path(), &["stop"]);
}
