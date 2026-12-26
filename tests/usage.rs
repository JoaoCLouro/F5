//! Real-world end-to-end usage tests exercising the compiled `f5` binary across a TLS 1.3
//! broker server and two independent client daemons (e.g., Desktop and Laptop).

use assert_cmd::cargo::cargo_bin_cmd;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tempfile::{TempDir, tempdir};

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
        .expect("failed to execute f5");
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

fn wait_until<F>(label: &str, mut cond: F)
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    panic!("timed out waiting for: {label}");
}

struct Node {
    rt: TempDir,
    _cfg_dir: TempDir,
    cfg: PathBuf,
    dir: TempDir,
}

impl Node {
    fn start_server() -> (Self, u16, PathBuf) {
        let rt = tempdir().unwrap();
        let cfg_dir = tempdir().unwrap();
        let dir = tempdir().unwrap();
        let port = free_port();
        let cert = cfg_dir.path().join("server.crt");
        let key = cfg_dir.path().join("server.key");
        let cfg = cfg_dir.path().join("server.toml");
        fs::write(
            &cfg,
            format!(
                "role = \"server\"\n[server]\nip = \"127.0.0.1\"\nport = {port}\ntls_cert_path = {:?}\ntls_key_path = {:?}\n",
                cert, key
            ),
        )
        .unwrap();
        run_f5(rt.path(), &["init", "--config-path", cfg.to_str().unwrap()]);
        let addr = format!("127.0.0.1:{port}");
        wait_until("server TCP listener ready", || {
            std::net::TcpStream::connect(&addr).is_ok()
        });
        (
            Self {
                rt,
                _cfg_dir: cfg_dir,
                cfg,
                dir,
            },
            port,
            cert,
        )
    }

    fn new_client(server_port: u16, ca_cert: &Path, ignore_patterns: &[&str]) -> Self {
        let rt = tempdir().unwrap();
        let cfg_dir = tempdir().unwrap();
        let dir = tempdir().unwrap();
        let port = free_port();
        let cfg = cfg_dir.path().join("client.toml");
        let ignores = ignore_patterns
            .iter()
            .map(|p| format!("\"{p}\""))
            .collect::<Vec<_>>()
            .join(", ");
        fs::write(
            &cfg,
            format!(
                "role = \"client\"\nignore_patterns = [{ignores}]\n[client]\nport = {port}\ntls_ca_path = {:?}\n[server]\nip = \"127.0.0.1\"\nport = {server_port}\n",
                ca_cert
            ),
        )
        .unwrap();
        Self {
            rt,
            _cfg_dir: cfg_dir,
            cfg,
            dir,
        }
    }

    fn init(&self) {
        run_f5(
            self.rt.path(),
            &["init", "--config-path", self.cfg.to_str().unwrap()],
        );
    }

    fn watch(&self, folder_id: &str) {
        let dest = format!("folder://{folder_id}");
        run_f5(
            self.rt.path(),
            &[
                "watch",
                self.dir.path().to_str().unwrap(),
                &dest,
                "--config-path",
                self.cfg.to_str().unwrap(),
                "--debounce",
                "40",
            ],
        );
    }

    fn status(&self) -> String {
        run_f5(self.rt.path(), &["status"])
    }

    fn stop(&self) {
        run_f5(self.rt.path(), &["stop"]);
    }
}

fn pair_via_invite(initiator: &Node, joiner: &Node, acl: &str) -> String {
    let created = run_f5(
        initiator.rt.path(),
        &[
            "pair",
            "create",
            initiator.dir.path().to_str().unwrap(),
            "--acl",
            acl,
            "--config-path",
            initiator.cfg.to_str().unwrap(),
        ],
    );
    let token = extract_field(&created, "token");
    let folder_id = extract_field(&created, "folder_id");
    run_f5(
        joiner.rt.path(),
        &[
            "pair",
            "join",
            &token,
            joiner.dir.path().to_str().unwrap(),
            "--config-path",
            joiner.cfg.to_str().unwrap(),
        ],
    );
    folder_id
}

#[test]
fn two_machines_daily_project_sync_respects_ignores_and_binary_files() {
    let (server, port, cert) = Node::start_server();
    let desktop = Node::new_client(port, &cert, &[".tmp", "build/"]);
    let laptop = Node::new_client(port, &cert, &[".tmp", "build/"]);
    desktop.init();
    laptop.init();

    let folder_id = pair_via_invite(&desktop, &laptop, "read-write");
    desktop.watch(&folder_id);
    laptop.watch(&folder_id);

    // Desktop writes project files (nested text + binary) and ignored scratch files
    fs::create_dir_all(desktop.dir.path().join("src")).unwrap();
    fs::create_dir_all(desktop.dir.path().join("assets")).unwrap();
    fs::create_dir_all(desktop.dir.path().join("build")).unwrap();
    let logo = vec![0x89, 0x50, 0x4e, 0x47, 0x00, 0xff, 0x10];
    fs::write(desktop.dir.path().join("src/main.rs"), "fn main() {}\n").unwrap();
    fs::write(desktop.dir.path().join("README.md"), "# My Project\n").unwrap();
    fs::write(desktop.dir.path().join("assets/logo.bin"), &logo).unwrap();
    fs::write(desktop.dir.path().join("notes.tmp"), "ignore me").unwrap();
    fs::write(desktop.dir.path().join("build/artifact.o"), "ignore me").unwrap();

    // Laptop receives real files with exact binary contents, skips ignored paths
    wait_until("laptop receives project tree", || {
        fs::read_to_string(laptop.dir.path().join("src/main.rs"))
            .ok()
            .as_deref()
            == Some("fn main() {}\n")
            && fs::read_to_string(laptop.dir.path().join("README.md"))
                .ok()
                .as_deref()
                == Some("# My Project\n")
            && fs::read(laptop.dir.path().join("assets/logo.bin"))
                .ok()
                .as_deref()
                == Some(logo.as_slice())
    });
    assert!(!laptop.dir.path().join("notes.tmp").exists());
    assert!(!laptop.dir.path().join("build/artifact.o").exists());

    // Laptop edits README.md and removes src/main.rs -> Desktop converges
    fs::write(laptop.dir.path().join("README.md"), "# Updated on Laptop\n").unwrap();
    fs::remove_file(laptop.dir.path().join("src/main.rs")).unwrap();

    wait_until("desktop receives laptop edit and delete", || {
        fs::read_to_string(desktop.dir.path().join("README.md"))
            .ok()
            .as_deref()
            == Some("# Updated on Laptop\n")
            && !desktop.dir.path().join("src/main.rs").exists()
    });

    desktop.stop();
    laptop.stop();
    server.stop();
}

#[test]
fn laptop_goes_offline_reconnects_and_catches_up_automatically() {
    let (server, port, cert) = Node::start_server();
    let desktop = Node::new_client(port, &cert, &[]);
    let laptop = Node::new_client(port, &cert, &[]);
    desktop.init();
    laptop.init();

    let folder_id = pair_via_invite(&desktop, &laptop, "read-write");
    desktop.watch(&folder_id);
    laptop.watch(&folder_id);

    // Sync baseline document while both machines are online
    fs::write(desktop.dir.path().join("notes.md"), "day 1").unwrap();
    wait_until("baseline synced to laptop", || {
        fs::read_to_string(laptop.dir.path().join("notes.md"))
            .ok()
            .as_deref()
            == Some("day 1")
    });

    // Laptop shuts down (goes offline)
    laptop.stop();

    // Desktop keeps working while laptop is away
    fs::write(desktop.dir.path().join("notes.md"), "day 2").unwrap();
    fs::write(desktop.dir.path().join("todo.md"), "- ship v2").unwrap();
    std::thread::sleep(Duration::from_millis(200));

    // Laptop comes back online with the same identity & config -> auto-resumes without re-pairing
    laptop.init();
    wait_until("laptop catches up automatically after reconnect", || {
        fs::read_to_string(laptop.dir.path().join("notes.md"))
            .ok()
            .as_deref()
            == Some("day 2")
            && fs::read_to_string(laptop.dir.path().join("todo.md"))
                .ok()
                .as_deref()
                == Some("- ship v2")
    });

    desktop.stop();
    laptop.stop();
    server.stop();
}

#[test]
fn read_only_backup_device_and_pause_resume_rules() {
    let (server, port, cert) = Node::start_server();
    let desktop = Node::new_client(port, &cert, &[]);
    let backup = Node::new_client(port, &cert, &[]);
    desktop.init();
    backup.init();

    let folder_id = pair_via_invite(&desktop, &backup, "read-only");
    desktop.watch(&folder_id);
    backup.watch(&folder_id);

    // Normal desktop -> backup copy works
    fs::write(desktop.dir.path().join("important.txt"), "safe copy").unwrap();
    wait_until("backup receives important.txt", || {
        fs::read_to_string(backup.dir.path().join("important.txt"))
            .ok()
            .as_deref()
            == Some("safe copy")
    });

    // While paused, backup does not pull new updates
    run_f5(backup.rt.path(), &["pause", &folder_id]);
    fs::write(desktop.dir.path().join("during_pause.txt"), "held back").unwrap();
    std::thread::sleep(Duration::from_millis(250));
    assert!(!backup.dir.path().join("during_pause.txt").exists());

    // Resuming catches up immediately
    run_f5(backup.rt.path(), &["resume", &folder_id]);
    wait_until("backup catches up after resume", || {
        fs::read_to_string(backup.dir.path().join("during_pause.txt"))
            .ok()
            .as_deref()
            == Some("held back")
    });

    // Read-only rule: local writes on backup never propagate back to desktop
    fs::write(backup.dir.path().join("tamper.txt"), "should not upload").unwrap();
    std::thread::sleep(Duration::from_millis(250));
    assert!(!desktop.dir.path().join("tamper.txt").exists());

    desktop.stop();
    backup.stop();
    server.stop();
}

#[test]
fn unpairing_detaches_folder_without_stopping_daemons() {
    let (server, port, cert) = Node::start_server();
    let desktop = Node::new_client(port, &cert, &[]);
    let laptop = Node::new_client(port, &cert, &[]);
    desktop.init();
    laptop.init();

    let folder_id = pair_via_invite(&desktop, &laptop, "read-write");
    desktop.watch(&folder_id);
    laptop.watch(&folder_id);

    fs::write(desktop.dir.path().join("shared.txt"), "visible").unwrap();
    wait_until("shared.txt synced before unpair", || {
        laptop.dir.path().join("shared.txt").exists()
    });

    // Laptop unpairs cleanly while staying connected
    run_f5(laptop.rt.path(), &["unpair", &folder_id]);
    let laptop_status = laptop.status();
    assert!(laptop_status.contains("connected"));
    assert!(laptop_status.contains("folders: 0"));

    // Subsequent changes on desktop do not reach laptop
    fs::write(desktop.dir.path().join("private.txt"), "after unpair").unwrap();
    std::thread::sleep(Duration::from_millis(250));
    assert!(!laptop.dir.path().join("private.txt").exists());

    desktop.stop();
    laptop.stop();
    server.stop();
}
