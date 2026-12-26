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
    daemon,
    protocol::ipc::{ControlRequest, ControlResponse},
    protocol::sync::{Action, Changes, NetInfo, RequestAction, User},
};
use futures::{SinkExt, StreamExt};
use local_ip_address::local_ip;
use rkyv::rancor::Error as RkyvError;
use rkyv::util::AlignedVec;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::net::TcpStream;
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
    std::thread::spawn(move || match daemon::run(&sock, &lock) {
        Ok(()) => true,
        Err(e) => {
            eprintln!("daemon exited with error: {e:?}");
            false
        }
    })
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

    fn cfg(&self, name: &str) -> String {
        self._dir.path().join(name).to_string_lossy().into_owned()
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

fn init_with_type(path: &str, node_type: Option<&str>) -> ControlRequest {
    ControlRequest::Init {
        config_path: path.to_string(),
        local_config_path: None,
        node_type: node_type.map(str::to_owned),
    }
}

/// Writes a config with a free port, so parallel tests never share a default one.
fn use_free_port(path: &str, section: &str) {
    if !Path::new(path).exists() {
        let port = free_local_addr().port();
        std::fs::write(path, format!("[{section}]\nport = {port}\n")).unwrap();
    }
}

fn init(path: &str) -> ControlRequest {
    use_free_port(path, "client");
    init_with_type(path, Some("client"))
}

fn init_server(path: &str) -> ControlRequest {
    use_free_port(path, "server");
    init_with_type(path, Some("server"))
}

fn watch(source: &Path, destination: &Path, config_path: &str) -> ControlRequest {
    ControlRequest::Watch {
        source: source.to_string_lossy().into_owned(),
        destination: destination.to_string_lossy().into_owned(),
        config_path: config_path.to_string(),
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

    let cfg_path = h.cfg("syncer.toml");
    let msg = ok_msg(request(&mut c, &init(&cfg_path)).await);
    assert_eq!(msg, format!("Initialized client with {cfg_path}"));

    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn server_mode_rejects_watch_and_targeted_stop_but_allows_full_stop() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    let srv_cfg = h.cfg("server.toml");
    let msg = ok_msg(request(&mut c, &init_server(&srv_cfg)).await);
    assert_eq!(msg, format!("Initialized server with {srv_cfg}"));

    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();

    // Watch is forbidden in server mode
    let watch_err =
        err_msg(request(&mut c, &watch(src.path(), dst.path(), &h.cfg("f5.toml"))).await);
    assert!(
        watch_err.contains("Server mode only supports `init` and `stop`"),
        "got: {watch_err}"
    );

    // Targeted watcher stop is also forbidden in server mode
    let targeted_stop = ControlRequest::Stop {
        source: Some(src.path().to_string_lossy().into_owned()),
        destination: None,
    };
    let stop_err = err_msg(request(&mut c, &targeted_stop).await);
    assert!(
        stop_err.contains("Server mode only supports `init` and `stop`"),
        "got: {stop_err}"
    );

    // Full daemon shutdown (`stop` with no args) remains allowed
    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn init_resolves_type_from_config_file_and_rejects_invalid_values() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    let dir = tempfile::tempdir().unwrap();
    let empty_cfg = dir.path().join("empty.toml");
    std::fs::write(&empty_cfg, "[server]\nport = 8080\n").unwrap();

    // Missing TYPE in both CLI request and config file returns an error
    if std::env::var("TYPE").is_err() {
        let missing_err =
            err_msg(request(&mut c, &init_with_type(&empty_cfg.to_string_lossy(), None)).await);
        assert!(missing_err.contains("Missing TYPE"), "got: {missing_err}");
    }

    // Invalid TYPE value returns an error
    let invalid_err = err_msg(
        request(
            &mut c,
            &init_with_type(&empty_cfg.to_string_lossy(), Some("invalid")),
        )
        .await,
    );
    assert!(invalid_err.contains("Invalid TYPE"), "got: {invalid_err}");

    // Fallback to `role` defined inside the TOML config file when CLI node_type is None
    let server_cfg = dir.path().join("server.toml");
    let port = free_local_addr().port();
    std::fs::write(
        &server_cfg,
        format!("role = \"server\"\n[server]\nport = {port}\n"),
    )
    .unwrap();
    let cfg_path_str = server_cfg.to_string_lossy().into_owned();

    let msg = ok_msg(request(&mut c, &init_with_type(&cfg_path_str, None)).await);
    assert_eq!(msg, format!("Initialized server with {cfg_path_str}"));

    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn multiple_requests_share_one_connection() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    for i in 0..5 {
        let cfg = h.cfg(&format!("cfg{i}.toml"));
        let msg = ok_msg(request(&mut c, &init(&cfg)).await);
        assert_eq!(msg, format!("Initialized client with {cfg}"));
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
        let cfg = h.cfg(&format!("c{i}.toml"));
        tasks.push(tokio::spawn(async move {
            (cfg.clone(), ok_msg(request(&mut c, &init(&cfg)).await))
        }));
    }
    for t in tasks {
        let (cfg, msg) = t.await.unwrap();
        assert_eq!(msg, format!("Initialized client with {cfg}"));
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
    let w1 = ok_msg(
        request(
            &mut c,
            &watch(src_a.path(), dst_a.path(), &h.cfg("f5.toml")),
        )
        .await,
    );
    assert!(w1.starts_with("Watching "), "got: {w1}");
    ok_msg(
        request(
            &mut c,
            &watch(src_b.path(), dst_b.path(), &h.cfg("f5.toml")),
        )
        .await,
    );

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
    ok_msg(request(&mut c, &init(&h.cfg("still-alive.toml"))).await);
    let mut c2 = h.client().await;
    ok_msg(request(&mut c2, &init(&h.cfg("still-alive-2.toml"))).await);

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
    ok_msg(request(&mut c, &init(&h.cfg("after-garbage.toml"))).await);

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
    ok_msg(request(&mut c, &init(&h.cfg("after-oversized.toml"))).await);

    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn client_disconnecting_mid_session_is_harmless() {
    let mut h = Harness::start();

    let c = h.client().await;
    drop(c);

    let mut c2 = h.client().await;
    ok_msg(request(&mut c2, &init(&h.cfg("x.toml"))).await);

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
    ok_msg(request(&mut c, &init(&h.cfg("first-still-serving.toml"))).await);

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
    ok_msg(request(&mut c2, &init(&h.cfg("took-over.toml"))).await);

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
    let rec_cfg = dir
        .path()
        .join("recovered.toml")
        .to_string_lossy()
        .into_owned();
    ok_msg(request(&mut c, &init(&rec_cfg)).await);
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
    ok_msg(request(&mut c, &init(&h.cfg("second-life.toml"))).await);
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

async fn settle_watcher() {
    if cfg!(target_os = "macos") {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn wait_until_async(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for: {what}");
}

/// Picks ports below the OS ephemeral range, so `bind(0)` sockets and outgoing
/// connections can't take one between this check and the daemon's bind.
fn free_local_addr() -> SocketAddr {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let ip = local_ip().expect("failed to resolve local IP");
    loop {
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // nextest runs each test in its own process, so give each PID its own block.
        let port = 10_000 + ((std::process::id() * 32 + n) % 20_000) as u16;
        if let Ok(listener) = std::net::TcpListener::bind((ip, port)) {
            return listener.local_addr().unwrap();
        }
    }
}

fn write_toml_file(dir: &Path, name: &str, contents: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, contents).unwrap();
    path.to_string_lossy().into_owned()
}

async fn wait_for_tcp(addr: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if TcpStream::connect(addr).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for TCP listener on {addr}");
}

async fn send_http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: &[u8],
) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let header = format!(
        "{method} {path} HTTP/1.1\r\n\
         Host: {addr}\r\n\
         Content-Type: application/octet-stream\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );

    stream.write_all(header.as_bytes()).await.unwrap();
    if !body.is_empty() {
        stream.write_all(body).await.unwrap();
    }
    stream.flush().await.unwrap();

    let mut raw = Vec::with_capacity(512);
    stream.read_to_end(&mut raw).await.unwrap();

    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("missing HTTP header terminator");
    let status_line = std::str::from_utf8(&raw[..header_end])
        .unwrap()
        .lines()
        .next()
        .unwrap();
    let status_code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();

    (status_code, raw[header_end + 4..].to_vec())
}

#[tokio::test]
async fn duplicate_watch_returns_error() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();

    ok_msg(request(&mut c, &watch(src.path(), dst.path(), &h.cfg("f5.toml"))).await);

    let err = err_msg(request(&mut c, &watch(src.path(), dst.path(), &h.cfg("f5.toml"))).await);
    assert!(err.contains("Already watching"), "got: {err}");

    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn watch_nonexistent_source_returns_error() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    let base = tempfile::tempdir().unwrap();
    let missing_src = base.path().join("does-not-exist");
    let dst = tempfile::tempdir().unwrap();

    let err = err_msg(request(&mut c, &watch(&missing_src, dst.path(), &h.cfg("f5.toml"))).await);
    assert!(err.contains("Failed to watch"), "got: {err}");

    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn local_watch_mirrors_create_edit_and_delete() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let src_path = std::fs::canonicalize(src.path()).unwrap();
    let dst_path = std::fs::canonicalize(dst.path()).unwrap();

    ok_msg(request(&mut c, &watch(&src_path, &dst_path, &h.cfg("f5.toml"))).await);
    settle_watcher().await;

    // 1. Create a nested file in `src` and verify it mirrors to `dst` + `.syncer_state`
    let sub_dir = src_path.join("nested");
    std::fs::create_dir_all(&sub_dir).unwrap();
    let src_file = sub_dir.join("hello.txt");
    let dst_file = dst_path.join("nested").join("hello.txt");

    std::fs::write(&src_file, "line 1\nline 2\n").unwrap();
    wait_until_async("initial file mirror", || {
        std::fs::read_to_string(&dst_file).ok().as_deref() == Some("line 1\nline 2\n")
    })
    .await;
    assert!(
        src_path.join(".syncer_state").exists(),
        "sled state database must be created in source root"
    );

    // 2. Edit the file and verify the updated content propagates
    std::fs::write(&src_file, "line 1\nline 2 edited\nline 3\n").unwrap();
    wait_until_async("edited file mirror", || {
        std::fs::read_to_string(&dst_file).ok().as_deref()
            == Some("line 1\nline 2 edited\nline 3\n")
    })
    .await;

    // 3. Delete the source file and verify `dst` removes its copy
    std::fs::remove_file(&src_file).unwrap();
    wait_until_async("deleted file mirror", || !dst_file.exists()).await;

    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn http_watch_posts_rkyv_delta_to_peer() {
    // Bind an ephemeral HTTP peer endpoint compatible with `POST /load`
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = listener.local_addr().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<RequestAction>(16);

    let peer_task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(1024);
                let mut chunk = [0u8; 512];

                let header_end = loop {
                    let n = stream.read(&mut chunk).await.unwrap();
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };

                let header_str = std::str::from_utf8(&buf[..header_end]).unwrap();
                let content_len: usize = header_str
                    .lines()
                    .find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        if k.eq_ignore_ascii_case("content-length") {
                            v.trim().parse().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);

                while buf.len() < header_end + content_len {
                    let n = stream.read(&mut chunk).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }

                let body = &buf[header_end..header_end + content_len];
                let mut aligned = AlignedVec::<16>::with_capacity(body.len());
                aligned.extend_from_slice(body);
                let req = rkyv::from_bytes::<RequestAction, RkyvError>(&aligned).unwrap();
                let _ = tx.send(req).await;

                stream
                    .write_all(
                        b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
                let _ = stream.shutdown().await;
            });
        }
    });

    let mut h = Harness::start();
    let mut c = h.client().await;

    let src = tempfile::tempdir().unwrap();
    let src_path = std::fs::canonicalize(src.path()).unwrap();
    let watch_req = ControlRequest::Watch {
        source: src_path.to_string_lossy().into_owned(),
        destination: format!("http://{peer_addr}/load"),
        config_path: h.cfg("f5.toml"),
        debounce_ms: 100,
    };
    ok_msg(request(&mut c, &watch_req).await);
    settle_watcher().await;

    // 1. Create file -> peer receives Insert actions
    let file = src_path.join("notes.txt");
    std::fs::write(&file, "alpha\nbeta\n").unwrap();

    let first = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("timed out waiting for initial HTTP delta")
        .expect("peer channel closed");
    assert_eq!(first.path, "notes.txt");
    assert_eq!(first.actions.len(), 2);
    assert_eq!(first.actions[0].content, "alpha");
    assert!(matches!(first.actions[0].action, Action::Insert));

    // Give the watcher/debounce loop a moment to finish settling before editing
    tokio::time::sleep(Duration::from_millis(100)).await;

    // 2. Edit line 2 -> peer receives a single Replace action
    std::fs::write(&file, "alpha\ngamma\n").unwrap();

    let second = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("timed out waiting for edit HTTP delta")
        .expect("peer channel closed");
    assert_eq!(second.path, "notes.txt");
    assert_eq!(
        second.actions.len(),
        1,
        "unexpected delta actions: {:?}",
        second.actions
    );
    assert_eq!(second.actions[0].line, 1);
    assert_eq!(second.actions[0].content, "gamma");
    assert!(matches!(second.actions[0].action, Action::Replace));

    peer_task.abort();
    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn client_init_starts_http_listener_and_accepts_load_requests() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    let client_addr = free_local_addr();
    let cfg_dir = tempfile::tempdir().unwrap();
    let cfg_path = write_toml_file(
        cfg_dir.path(),
        "client.toml",
        &format!(
            "role = \"client\"\n[client]\nport = {}\n",
            client_addr.port()
        ),
    );

    let msg = ok_msg(request(&mut c, &init_with_type(&cfg_path, None)).await);
    assert_eq!(msg, format!("Initialized client with {cfg_path}"));

    wait_for_tcp(client_addr).await;

    // Verify the live client router accepts an `rkyv`-encoded `RequestAction` on `POST /load`
    let req_action = RequestAction {
        path: "hello.txt".to_string(),
        actions: vec![Changes {
            line: 0,
            content: "hello from test".to_string(),
            action: Action::Insert,
        }],
    };
    let payload = rkyv::to_bytes::<RkyvError>(&req_action).unwrap();
    let (status, _) = send_http_request(client_addr, "POST", "/load", &payload).await;
    assert_eq!(status, 202);

    drop(c);
    assert!(h.shutdown().await);

    // Confirm the client listener is aborted and closed after daemon shutdown
    assert!(TcpStream::connect(client_addr).await.is_err());
}

#[tokio::test]
async fn server_init_starts_http_listener_and_registers_user_pairs() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    let server_addr = free_local_addr();
    let cfg_dir = tempfile::tempdir().unwrap();
    let cfg_path = write_toml_file(
        cfg_dir.path(),
        "server.toml",
        &format!(
            "role = \"server\"\n[server]\nport = {}\n",
            server_addr.port()
        ),
    );

    let msg = ok_msg(request(&mut c, &init_with_type(&cfg_path, None)).await);
    assert_eq!(msg, format!("Initialized server with {cfg_path}"));

    wait_for_tcp(server_addr).await;

    // Verify `GET /` responds 200 OK
    let (root_status, _) = send_http_request(server_addr, "GET", "/", &[]).await;
    assert_eq!(root_status, 200);

    // Verify `POST /users` registers a `(User, User)` pair and returns 201 Created + session hash
    let pair = (
        User {
            net: NetInfo {
                ip: "127.0.0.1".to_string(),
                port: 3001,
            },
            path: "/src".to_string(),
        },
        User {
            net: NetInfo {
                ip: "127.0.0.1".to_string(),
                port: 3002,
            },
            path: "/dst".to_string(),
        },
    );
    let payload = rkyv::to_bytes::<RkyvError>(&pair).unwrap();
    let (create_status, body) = send_http_request(server_addr, "POST", "/users", &payload).await;
    assert_eq!(create_status, 201);
    assert!(
        !body.is_empty(),
        "expected non-empty session hash from /users"
    );

    // Verify `watch` is blocked while initialized as a server
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let watch_err =
        err_msg(request(&mut c, &watch(src.path(), dst.path(), &h.cfg("f5.toml"))).await);
    assert!(
        watch_err.contains("Server mode only supports `init` and `stop`"),
        "got: {watch_err}"
    );

    drop(c);
    assert!(h.shutdown().await);
    assert!(TcpStream::connect(server_addr).await.is_err());
}

#[tokio::test]
async fn reinit_from_client_to_server_stops_client_listener_and_clears_watchers() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    let cfg_dir = tempfile::tempdir().unwrap();
    let client_addr = free_local_addr();
    let client_cfg = write_toml_file(
        cfg_dir.path(),
        "client.toml",
        &format!(
            "role = \"client\"\n[client]\nport = {}\n",
            client_addr.port()
        ),
    );

    // 1. Start in client mode with an active directory watch
    ok_msg(request(&mut c, &init_with_type(&client_cfg, Some("client"))).await);
    wait_for_tcp(client_addr).await;

    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let src_path = std::fs::canonicalize(src.path()).unwrap();
    let dst_path = std::fs::canonicalize(dst.path()).unwrap();
    ok_msg(request(&mut c, &watch(&src_path, &dst_path, &h.cfg("f5.toml"))).await);
    settle_watcher().await;

    std::fs::write(src_path.join("before.txt"), "synced\n").unwrap();
    wait_until_async("initial client watch sync", || {
        dst_path.join("before.txt").exists()
    })
    .await;

    // 2. Re-initialize the running daemon into server mode
    let server_addr = free_local_addr();
    let server_cfg = write_toml_file(
        cfg_dir.path(),
        "server.toml",
        &format!(
            "role = \"server\"\n[server]\nport = {}\n",
            server_addr.port()
        ),
    );
    let msg = ok_msg(request(&mut c, &init_with_type(&server_cfg, Some("server"))).await);
    assert_eq!(msg, format!("Initialized server with {server_cfg}"));

    wait_for_tcp(server_addr).await;

    // 3. Old client listener must be down and cleared watchers must no longer sync
    assert!(
        TcpStream::connect(client_addr).await.is_err(),
        "previous client HTTP server must be aborted on re-init"
    );

    std::fs::write(src_path.join("after.txt"), "should not sync\n").unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !dst_path.join("after.txt").exists(),
        "watchers must be cleared when switching to server mode"
    );

    drop(c);
    assert!(h.shutdown().await);
}

#[test]
fn cli_init_starts_client_and_server_from_type_env() {
    let runtime_dir = tempfile::tempdir().unwrap();
    let cfg_dir = tempfile::tempdir().unwrap();

    let client_ip = local_ip_address::local_ip().unwrap();
    let client_port = {
        let l = std::net::TcpListener::bind((client_ip, 0)).unwrap();
        l.local_addr().unwrap().port()
    };
    let server_port = {
        let l = std::net::TcpListener::bind((client_ip, 0)).unwrap();
        l.local_addr().unwrap().port()
    };

    let client_cfg = cfg_dir.path().join("client.toml");
    std::fs::write(&client_cfg, format!("[client]\nport = {client_port}\n")).unwrap();

    let server_cfg = cfg_dir.path().join("server.toml");
    std::fs::write(&server_cfg, format!("[server]\nport = {server_port}\n")).unwrap();

    // 1. Missing TYPE fails with non-zero exit status
    assert_cmd::cargo::cargo_bin_cmd!("f5")
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .env_remove("TYPE")
        .args(["init", "--config-path", client_cfg.to_str().unwrap()])
        .assert()
        .failure()
        .stderr(predicates::str::contains("Missing TYPE"));

    // 2. `TYPE=client f5 init` initializes client mode
    assert_cmd::cargo::cargo_bin_cmd!("f5")
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .env("TYPE", "client")
        .args(["init", "--config-path", client_cfg.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicates::str::contains("Initialized client with"));

    // 3. `TYPE=server f5 init` switches the running daemon to server mode and blocks `watch`
    assert_cmd::cargo::cargo_bin_cmd!("f5")
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .env("TYPE", "server")
        .args(["init", "--config-path", server_cfg.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicates::str::contains("Initialized server with"));

    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    assert_cmd::cargo::cargo_bin_cmd!("f5")
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .args([
            "watch",
            src.path().to_str().unwrap(),
            dst.path().to_str().unwrap(),
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains(
            "Server mode only supports `init` and `stop`",
        ));

    // 4. Clean shutdown
    assert_cmd::cargo::cargo_bin_cmd!("f5")
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .arg("stop")
        .assert()
        .success();
}

#[tokio::test]
async fn watch_respects_toml_ignore_patterns() {
    let mut h = Harness::start();
    let mut c = h.client().await;

    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let src_path = std::fs::canonicalize(src.path()).unwrap();
    let dst_path = std::fs::canonicalize(dst.path()).unwrap();
    let cfg_dir = tempfile::tempdir().unwrap();
    let cfg_path = cfg_dir.path().join("f5.toml");
    std::fs::write(&cfg_path, "ignore_patterns = [\".tmp\", \"ignored_dir\"]\n").unwrap();

    let watch_req = ControlRequest::Watch {
        source: src_path.to_string_lossy().into_owned(),
        destination: dst_path.to_string_lossy().into_owned(),
        config_path: cfg_path.to_string_lossy().into_owned(),
        debounce_ms: 40,
    };
    ok_msg(request(&mut c, &watch_req).await);
    settle_watcher().await;

    std::fs::create_dir_all(src_path.join("ignored_dir")).unwrap();
    std::fs::write(src_path.join("ignored_dir/skip.txt"), "skip\n").unwrap();
    std::fs::write(src_path.join("scratch.tmp"), "skip\n").unwrap();
    std::fs::write(src_path.join("sync.txt"), "keep\n").unwrap();

    wait_until_async("non-ignored file mirror", || {
        dst_path.join("sync.txt").exists()
    })
    .await;

    assert!(!dst_path.join("scratch.tmp").exists());
    assert!(!dst_path.join("ignored_dir/skip.txt").exists());

    drop(c);
    assert!(h.shutdown().await);
}

#[tokio::test]
async fn shared_toml_registers_ips_and_reattaches_client_hash_across_ip_switch() {
    let server_runtime = tempfile::tempdir().unwrap();
    let client_runtime = tempfile::tempdir().unwrap();
    let cfg_dir = tempfile::tempdir().unwrap();

    // Keep all three listeners alive together so the ports are guaranteed distinct.
    let reserved: Vec<_> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let server_port = reserved[0].local_addr().unwrap().port();
    let client_port = reserved[1].local_addr().unwrap().port();
    let protocol_port = reserved[2].local_addr().unwrap().port();

    let shared_cfg_path = cfg_dir.path().join("config.toml");
    std::fs::write(
        &shared_cfg_path,
        format!(
            "conflict_strategy = \"source\"\nignore_patterns = [\".git\"]\n\n[client]\nport = {client_port}\n\n[server]\nport = {server_port}\nprotocol_port = {protocol_port}\n"
        ),
    )
    .unwrap();

    let server_local_path = cfg_dir.path().join("server.local.toml");
    std::fs::write(&server_local_path, "role = \"server\"\n").unwrap();

    let client_local_path = cfg_dir.path().join("client.local.toml");
    std::fs::write(&client_local_path, "role = \"client\"\n").unwrap();

    drop(reserved);

    // 1. Start server daemon with IP_ADD=127.0.0.1 -> registers [server].ip in shared config.toml
    assert_cmd::cargo::cargo_bin_cmd!("f5")
        .env("XDG_RUNTIME_DIR", server_runtime.path())
        .env("IP_ADD", "127.0.0.1")
        .args([
            "init",
            "--config-path",
            shared_cfg_path.to_str().unwrap(),
            "--local-config",
            server_local_path.to_str().unwrap(),
        ])
        .assert()
        .success()
        .stdout(predicates::str::contains("Initialized server with"));

    let after_server = f5::config::load_toml_config(&shared_cfg_path).unwrap();
    assert_eq!(after_server.server.ip.as_deref(), Some("127.0.0.1"));
    assert_eq!(after_server.server.port, Some(server_port));

    let server_addr: SocketAddr = format!("127.0.0.1:{server_port}").parse().unwrap();
    wait_for_tcp(server_addr).await;

    // 2. Start client daemon on 127.0.0.1 -> registers [client].ip + [client].user_hash in shared config.toml
    //    and registers with the server via POST /clients
    assert_cmd::cargo::cargo_bin_cmd!("f5")
        .env("XDG_RUNTIME_DIR", client_runtime.path())
        .env("IP_ADD", "127.0.0.1")
        .args([
            "init",
            "--config-path",
            shared_cfg_path.to_str().unwrap(),
            "--local-config",
            client_local_path.to_str().unwrap(),
        ])
        .assert()
        .success()
        .stdout(predicates::str::contains("Initialized client with"));

    let after_client_1 = f5::config::load_toml_config(&shared_cfg_path).unwrap();
    assert_eq!(after_client_1.client.ip.as_deref(), Some("127.0.0.1"));
    assert_eq!(after_client_1.client.port, Some(client_port));
    let user_hash = after_client_1
        .client
        .user_hash
        .clone()
        .expect("client user_hash must be persisted in shared config");
    assert_eq!(user_hash.len(), 64);

    let client_path = format!("/clients/{user_hash}");
    let deadline = Instant::now() + Duration::from_secs(3);
    let (status, body) = loop {
        let resp = send_http_request(server_addr, "GET", &client_path, &[]).await;
        if resp.0 == 200 || Instant::now() >= deadline {
            break resp;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    if status != 200 {
        let log = std::fs::read_to_string(format!("/tmp/f5_attach_err_{server_port}.log"))
            .unwrap_or_else(|_| "<no error logged>".to_string());
        panic!("GET {server_addr}{client_path} returned {status}; attach_err={log:?}");
    }

    assert_eq!(status, 200);

    let net_1 = f5::protocol::decode_rkyv::<NetInfo>(&body).unwrap();
    assert_eq!(net_1.ip, "127.0.0.1");
    assert_eq!(net_1.port, client_port);

    // 3. Stop client, switch its endpoint (127.0.0.2 on Linux; new port on macOS where only
    //    127.0.0.1 is bound to loopback by default), and re-init -> same user_hash re-attaches
    assert_cmd::cargo::cargo_bin_cmd!("f5")
        .env("XDG_RUNTIME_DIR", client_runtime.path())
        .arg("stop")
        .assert()
        .success();

    let (reconnect_ip, reconnect_port) = if cfg!(target_os = "linux") {
        ("127.0.0.2", client_port)
    } else {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        ("127.0.0.1", l.local_addr().unwrap().port())
    };

    assert_cmd::cargo::cargo_bin_cmd!("f5")
        .env("XDG_RUNTIME_DIR", client_runtime.path())
        .env("IP_ADD", reconnect_ip)
        .env("CLIENT_PORT", reconnect_port.to_string())
        .args([
            "init",
            "--config-path",
            shared_cfg_path.to_str().unwrap(),
            "--local-config",
            client_local_path.to_str().unwrap(),
        ])
        .assert()
        .success();

    let after_client_2 = f5::config::load_toml_config(&shared_cfg_path).unwrap();
    assert_eq!(after_client_2.client.ip.as_deref(), Some(reconnect_ip));
    assert_eq!(
        after_client_2.client.user_hash.as_deref(),
        Some(user_hash.as_str())
    );
    assert_eq!(
        after_client_2.conflict_strategy,
        f5::protocol::sync::ConflictStrategy::SourceWins
    );
    assert_eq!(after_client_2.ignore_patterns, vec![".git"]);

    let (status2, body2) =
        send_http_request(server_addr, "GET", &format!("/clients/{user_hash}"), &[]).await;
    assert_eq!(status2, 200);
    let net_2 = f5::protocol::decode_rkyv::<NetInfo>(&body2).unwrap();
    assert_eq!(net_2.ip, reconnect_ip);
    assert_eq!(net_2.port, reconnect_port);

    // Clean up both daemons
    assert_cmd::cargo::cargo_bin_cmd!("f5")
        .env("XDG_RUNTIME_DIR", client_runtime.path())
        .arg("stop")
        .assert()
        .success();
    assert_cmd::cargo::cargo_bin_cmd!("f5")
        .env("XDG_RUNTIME_DIR", server_runtime.path())
        .arg("stop")
        .assert()
        .success();
}
