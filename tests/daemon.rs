//! Integration tests for `f5::daemon`.
//!
//! Each test runs a real daemon (its own Tokio runtime on its own thread)
//! against a private temp directory, and talks to it over the Unix socket
//! with the same framing + rkyv encoding the CLI uses.
//!
//! Dev-dependencies needed in Cargo.toml:
//!   tempfile = "3"
//!   tokio = { version = "1", features = ["macros", "rt-multi-thread", "net", "time", "signal"] }

use bytes::Bytes;
use f5::{
    cli::{ControlRequest, ControlResponse},
    daemon,
};
use futures::{SinkExt, StreamExt};
use rkyv::rancor::Error as RkyvError;
use rkyv::util::AlignedVec;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::net::UnixStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

type Client = Framed<UnixStream, LengthDelimitedCodec>;

struct Harness {
    _dir: TempDir,
    sock: PathBuf,
    lock: PathBuf,
    /// Thread running `daemon::run`; yields `true` when it returned Ok.
    handle: Option<JoinHandle<bool>>,
}

fn spawn_daemon(sock: PathBuf, lock: PathBuf) -> JoinHandle<bool> {
    std::thread::spawn(move || daemon::run(&sock, &lock).is_ok())
}

fn wait_for_socket(sock: &PathBuf) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if StdUnixStream::connect(sock).is_ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("daemon socket never became connectable");
}

impl Harness {
    fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("t.sock");
        let lock = dir.path().join("t.lock");
        let handle = spawn_daemon(sock.clone(), lock.clone());
        wait_for_socket(&sock);
        Harness {
            _dir: dir,
            sock,
            lock,
            handle: Some(handle),
        }
    }

    async fn client(&self) -> Client {
        let stream = UnixStream::connect(&self.sock).await.unwrap();
        Framed::new(stream, daemon::codec())
    }

    /// Ask the daemon to shut down and wait for `run` to return.
    async fn shutdown(&mut self) -> bool {
        let mut c = self.client().await;
        request(&mut c, &stop_all()).await;
        self.handle
            .take()
            .unwrap()
            .join()
            .expect("daemon thread panicked")
    }
}

fn decode_response(frame: &[u8]) -> ControlResponse {
    let mut aligned = AlignedVec::<16>::with_capacity(frame.len());
    aligned.extend_from_slice(frame);
    rkyv::from_bytes::<ControlResponse, RkyvError>(&aligned).unwrap()
}

async fn request(client: &mut Client, req: &ControlRequest) -> ControlResponse {
    let bytes = rkyv::to_bytes::<RkyvError>(req).unwrap();
    client.send(Bytes::copy_from_slice(&bytes)).await.unwrap();
    let frame = client
        .next()
        .await
        .expect("connection closed before reply")
        .unwrap();
    decode_response(&frame)
}

fn ok_msg(resp: ControlResponse) -> String {
    match resp {
        ControlResponse::Ok(m) => m,
        ControlResponse::Err(m) => panic!("expected Ok response, got Err({m})"),
    }
}

fn err_msg(resp: ControlResponse) -> String {
    match resp {
        ControlResponse::Err(m) => m,
        ControlResponse::Ok(m) => panic!("expected Err response, got Ok({m})"),
    }
}

fn init(path: &str) -> ControlRequest {
    ControlRequest::Init {
        config_path: path.to_string(),
    }
}

fn watch(source: &Path, destination: &Path) -> ControlRequest {
    ControlRequest::Watch {
        source: source.to_string_lossy().into_owned(),
        destination: destination.to_string_lossy().into_owned(),
        config_path: "/tmp/f5.toml".to_string(),
        debounce_ms: 50,
    }
}

fn stop_all() -> ControlRequest {
    ControlRequest::Stop {
        source: None,
        destination: None,
    }
}

#[tokio::test]
async fn init_replies_with_config_path() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    let msg = ok_msg(request(&mut c, &init("/etc/syncer.toml")).await);
    assert_eq!(msg, "Initialized with /etc/syncer.toml");

    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn multiple_requests_share_one_connection() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    for i in 0..5 {
        let msg = ok_msg(request(&mut c, &init(&format!("cfg{i}"))).await);
        assert_eq!(msg, format!("Initialized with cfg{i}"));
    }

    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn many_concurrent_clients_are_served() {
    let mut h = Harness::start();

    let mut tasks = Vec::new();
    for i in 0..16 {
        let mut c = h.client().await;
        tasks.push(tokio::spawn(async move {
            ok_msg(request(&mut c, &init(&format!("c{i}"))).await)
        }));
    }
    for (i, t) in tasks.into_iter().enumerate() {
        assert_eq!(t.await.unwrap(), format!("Initialized with c{i}"));
    }

    assert!(h.shutdown().await);
}

#[tokio::test]
async fn stop_with_no_args_shuts_down_and_cleans_up() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    let msg = ok_msg(request(&mut c, &stop_all()).await);
    assert_eq!(msg, "Shutting down daemon");

    // The server closes this connection right after replying.
    assert!(c.next().await.is_none());

    assert!(
        h.handle.take().unwrap().join().expect("panicked"),
        "run() should return Ok"
    );
    assert!(
        !h.sock.exists(),
        "socket file must be removed on graceful exit"
    );
}

#[tokio::test]
async fn targeted_stop_keeps_daemon_alive() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    let src_a = tempfile::tempdir().unwrap();
    let dst_a = tempfile::tempdir().unwrap();
    let src_b = tempfile::tempdir().unwrap();
    let dst_b = tempfile::tempdir().unwrap();

    // Start two real watchers (DirectoryWatcher requires existing paths)
    let w1 = ok_msg(request(&mut c, &watch(src_a.path(), dst_a.path())).await);
    assert!(w1.starts_with("Watching "), "got: {w1}");
    ok_msg(request(&mut c, &watch(src_b.path(), dst_b.path())).await);

    // Stop only watcher A
    let stop_a = ControlRequest::Stop {
        source: Some(src_a.path().to_string_lossy().into_owned()),
        destination: None,
    };
    let msg = ok_msg(request(&mut c, &stop_a).await);
    assert_eq!(msg, "Stopped 1 watcher(s)");

    // Stopping watcher A a second time now returns an error
    let err = err_msg(request(&mut c, &stop_a).await);
    assert!(err.contains("No matching active watchers"), "got: {err}");

    // Same connection and a fresh one must still work.
    ok_msg(request(&mut c, &init("still-alive")).await);
    let mut c2 = h.client().await;
    ok_msg(request(&mut c2, &init("still-alive-2")).await);

    drop((c, c2));
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn garbage_payload_gets_an_error_reply_and_connection_stays_usable() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    c.send(Bytes::from_static(b"definitely not rkyv"))
        .await
        .unwrap();
    let frame = c.next().await.expect("expected an error reply").unwrap();
    let msg = err_msg(decode_response(&frame));
    assert!(msg.contains("Invalid request"), "got: {msg}");

    // Same connection keeps working after the bad request.
    ok_msg(request(&mut c, &init("after-garbage")).await);

    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn oversized_frame_is_rejected_without_hurting_the_daemon() {
    let mut h = Harness::start();

    // A client that does NOT use the daemon's frame limit.
    let stream = UnixStream::connect(&h.sock).await.unwrap();
    let mut big = Framed::new(stream, LengthDelimitedCodec::new());
    // The send itself may fail if the daemon hangs up first; that is fine.
    let _ = big
        .send(Bytes::from(vec![0u8; daemon::MAX_FRAME_LEN + 1]))
        .await;

    let reply = tokio::time::timeout(Duration::from_secs(2), big.next())
        .await
        .expect("daemon must answer or close, not hang");
    if let Some(Ok(frame)) = reply {
        let msg = err_msg(decode_response(&frame));
        assert!(msg.contains("Invalid frame"), "got: {msg}");
    }

    // Other clients are unaffected.
    let mut c = h.client().await;
    ok_msg(request(&mut c, &init("after-oversized")).await);

    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn client_disconnecting_mid_session_is_harmless() {
    let mut h = Harness::start();

    let c = h.client().await;
    drop(c);

    let mut c2 = h.client().await;
    ok_msg(request(&mut c2, &init("x")).await);

    drop(c2);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn second_daemon_exits_cleanly_while_lock_is_held() {
    let mut h = Harness::start();

    // flock conflicts across open file descriptions, even inside one process,
    // so calling run() again here behaves like a racing second daemon.
    // It waits out the lock grace period (~1s), then exits Ok.
    let second_ok = daemon::run(&h.sock, &h.lock).is_ok();
    assert!(second_ok, "losing the lock race must return Ok");

    // The original must be untouched (socket not removed or replaced).
    let mut c = h.client().await;
    ok_msg(request(&mut c, &init("first-still-serving")).await);

    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn daemon_started_during_shutdown_takes_over() {
    let mut h = Harness::start();
    let mut c = h.client().await;
    request(&mut c, &stop_all()).await; // reply received, teardown still in progress

    // Starts while the old daemon may still hold the lock; it must wait, not give up.
    let second = spawn_daemon(h.sock.clone(), h.lock.clone());
    assert!(h.handle.take().unwrap().join().unwrap());

    wait_for_socket(&h.sock);
    h.handle = Some(second);

    let mut c2 = h.client().await;
    ok_msg(request(&mut c2, &init("took-over")).await);

    drop(c2);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn stale_socket_file_is_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("t.sock");
    let lock = dir.path().join("t.lock");

    // Simulate a crash: bind a socket, then drop the listener. The file stays.
    drop(std::os::unix::net::UnixListener::bind(&sock).unwrap());
    assert!(sock.exists());

    let handle = spawn_daemon(sock.clone(), lock.clone());
    wait_for_socket(&sock);

    let stream = UnixStream::connect(&sock).await.unwrap();
    let mut c = Framed::new(stream, daemon::codec());
    ok_msg(request(&mut c, &init("recovered")).await);
    request(&mut c, &stop_all()).await;
    assert!(handle.join().unwrap());
}

#[tokio::test]
async fn daemon_can_be_restarted_after_shutdown() {
    let mut h = Harness::start();
    assert!(h.shutdown().await);

    // Lock must have been released and the socket path freed.
    let handle = spawn_daemon(h.sock.clone(), h.lock.clone());
    wait_for_socket(&h.sock);
    h.handle = Some(handle);

    let mut c = h.client().await;
    ok_msg(request(&mut c, &init("second-life")).await);
    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn socket_and_lock_are_owner_only() {
    let mut h = Harness::start();

    let sock_mode = std::fs::metadata(&h.sock).unwrap().permissions().mode() & 0o777;
    let lock_mode = std::fs::metadata(&h.lock).unwrap().permissions().mode() & 0o777;
    assert_eq!(sock_mode, 0o600);
    assert_eq!(
        lock_mode & 0o077,
        0,
        "lockfile must not be group/world accessible"
    );

    assert!(h.shutdown().await);
}

#[test]
fn unusable_lock_path_returns_error() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("t.sock");
    let lock = dir.path().join("no-such-dir").join("t.lock");

    assert!(daemon::run(&sock, &lock).is_err());
    assert!(
        !sock.exists(),
        "must not touch the socket if the lock failed"
    );
}

#[test]
fn unbindable_socket_path_returns_error_and_releases_lock() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("no-such-dir").join("t.sock");
    let lock = dir.path().join("t.lock");

    assert!(daemon::run(&sock, &lock).is_err());

    // The failed run must not leave the lock held: a healthy daemon can start right after.
    let good_sock = dir.path().join("t.sock");
    let handle = spawn_daemon(good_sock.clone(), lock.clone());
    wait_for_socket(&good_sock);
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let stream = UnixStream::connect(&good_sock).await.unwrap();
        let mut c = Framed::new(stream, daemon::codec());
        request(&mut c, &stop_all()).await;
    });
    assert!(handle.join().unwrap());
}