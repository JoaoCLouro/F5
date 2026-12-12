//! Black-box tests for main.rs: they run the real binary.
//!
//! Dev-dependencies needed in Cargo.toml:
//!   assert_cmd = "2"
//!   predicates = "3"
//!   tempfile = "3"
//!
//! Adjust BIN_NAME to the `[[bin]]`/package name if it differs.
//! Assumes the CLI accepts a bare `stop` subcommand (as the daemon comments suggest).

use assert_cmd::Command;
use predicates::str::contains;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

const BIN_NAME: &str = "f5";

fn bin_path() -> PathBuf {
    assert_cmd::cargo::cargo_bin(BIN_NAME)
}

fn spawn_daemon(runtime_dir: &Path) -> Child {
    std::process::Command::new(bin_path())
        .env("F5_DAEMON", "1")
        .env("XDG_RUNTIME_DIR", runtime_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("timed out waiting for: {what}");
}

fn wait_for_exit(child: &mut Child) -> std::process::ExitStatus {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let _ = child.kill();
    panic!("process did not exit in time");
}

fn stop_via_cli(runtime_dir: &Path) {
    Command::new(bin_path())
        .env("XDG_RUNTIME_DIR", runtime_dir)
        .arg("stop")
        .assert()
        .success();
}

#[test]
fn stop_without_running_daemon_is_a_friendly_noop() {
    let dir = tempfile::tempdir().unwrap();

    Command::new(bin_path())
        .env("XDG_RUNTIME_DIR", dir.path())
        .arg("stop")
        .assert()
        .success()
        .stdout(contains("Daemon is not running."));

    // It must not have started a daemon as a side effect.
    assert!(!dir.path().join("f5.sock").exists());
}

#[test]
fn stop_with_stale_socket_file_is_also_a_noop() {
    let dir = tempfile::tempdir().unwrap();
    // Leave behind a socket file nobody is listening on (ConnectionRefused path).
    drop(std::os::unix::net::UnixListener::bind(dir.path().join("f5.sock")).unwrap());

    Command::new(bin_path())
        .env("XDG_RUNTIME_DIR", dir.path())
        .arg("stop")
        .assert()
        .success()
        .stdout(contains("Daemon is not running."));
}

#[test]
fn stop_shuts_down_a_running_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("f5.sock");
    let mut daemon = spawn_daemon(dir.path());
    wait_until("daemon socket", || sock.exists());

    Command::new(bin_path())
        .env("XDG_RUNTIME_DIR", dir.path())
        .arg("stop")
        .assert()
        .success()
        .stdout(contains("Shutting down daemon"));

    assert!(wait_for_exit(&mut daemon).success());
    assert!(!sock.exists(), "daemon must remove its socket on exit");
}

#[test]
fn sigterm_shuts_down_gracefully_and_removes_socket() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("f5.sock");
    let mut daemon = spawn_daemon(dir.path());
    // Signal handlers are registered before the socket is bound, so this is safe to send now.
    wait_until("daemon socket", || sock.exists());

    let status = std::process::Command::new("kill")
        .arg("-TERM")
        .arg(daemon.id().to_string())
        .status()
        .unwrap();
    assert!(status.success());

    assert!(
        wait_for_exit(&mut daemon).success(),
        "SIGTERM should be a clean exit"
    );
    assert!(!sock.exists(), "socket must be cleaned up after SIGTERM");

    // And a new daemon can start straight away (lock released).
    let mut again = spawn_daemon(dir.path());
    wait_until("restarted daemon socket", || sock.exists());
    stop_via_cli(dir.path());
    assert!(wait_for_exit(&mut again).success());
}

#[test]
fn second_daemon_exits_and_leaves_first_running() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("f5.sock");
    let mut first = spawn_daemon(dir.path());
    wait_until("first daemon socket", || sock.exists());

    // The loser waits out the lock grace period (~1s) before exiting cleanly.
    let mut second = spawn_daemon(dir.path());
    assert!(
        wait_for_exit(&mut second).success(),
        "loser of the lock race exits 0"
    );
    assert!(
        first.try_wait().unwrap().is_none(),
        "first daemon must still be running"
    );
    assert!(
        sock.exists(),
        "socket must survive the second daemon's exit"
    );

    stop_via_cli(dir.path());
    assert!(wait_for_exit(&mut first).success());
}

#[test]
fn unknown_subcommand_fails_with_nonzero_exit() {
    let dir = tempfile::tempdir().unwrap();

    Command::new(bin_path())
        .env("XDG_RUNTIME_DIR", dir.path())
        .arg("definitely-not-a-command")
        .assert()
        .failure();
}

#[test]
fn without_xdg_runtime_dir_a_private_fallback_dir_is_used() {
    let tmp = tempfile::tempdir().unwrap();

    Command::new(bin_path())
        .env_remove("XDG_RUNTIME_DIR")
        .env("TMPDIR", tmp.path())
        .arg("stop")
        .assert()
        .success()
        .stdout(contains("Daemon is not running."));

    let created: Vec<_> = std::fs::read_dir(tmp.path())
        .unwrap()
        .map(|e| e.unwrap())
        .filter(|e| e.file_name().to_string_lossy().starts_with("f5-"))
        .collect();
    assert_eq!(
        created.len(),
        1,
        "exactly one per-user runtime dir expected"
    );

    let meta = created[0].metadata().unwrap();
    assert!(meta.is_dir());
    assert_eq!(meta.permissions().mode() & 0o777, 0o700);
}

#[test]
fn fallback_dir_with_loose_permissions_is_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    // Our own uid, taken from a directory we just created.
    let uid = std::fs::metadata(tmp.path()).unwrap().uid();

    let planted = tmp.path().join(format!("f5-{uid}"));
    std::fs::create_dir(&planted).unwrap();
    std::fs::set_permissions(&planted, std::fs::Permissions::from_mode(0o777)).unwrap();

    Command::new(bin_path())
        .env_remove("XDG_RUNTIME_DIR")
        .env("TMPDIR", tmp.path())
        .arg("stop")
        .assert()
        .failure()
        .stderr(contains("Refusing to use"));
}
