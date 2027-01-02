use crate::daemon::DaemonState;
use crate::error::SyncerError;
use crate::net::client::session::ClientSession;
use crate::protocol::encode_rkyv;
use crate::protocol::sync::FileMetaData;
use crate::protocol::wire::{LocalFolderState, normalize_rel_path};
use crate::sync::diff::build_file_delta;
use crate::sync::hash::sha256_file;
use crate::sync::should_ignore_path;
use crate::sync::store::{
    commit_snapshot, get_or_open_db, load_historical_meta, remove_meta, save_raw_meta,
};
use crate::sync::transport::send_to_destination;
use crate::sync::watcher::WatchBatch;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;
use walkdir::WalkDir;

/// Processes a batch of filesystem events: routes paired folders through the v2.0.0 broker
/// protocol (`ClientSession::push_mutation`), or falls back to the legacy local/HTTP path.
pub(crate) async fn process_watch_batch(
    state: Arc<DaemonState>,
    batch: WatchBatch,
) -> Result<(), SyncerError> {
    let sync_lock = match state
        .watchers
        .get(&(batch.source.clone(), batch.destination.clone()))
    {
        Some(entry) => Arc::clone(&entry.sync_lock),
        None => return Ok(()),
    };
    let _guard = sync_lock.lock().await;

    let source_root = PathBuf::from(&batch.source);
    let db = get_or_open_db(&state.dbs, &source_root)?;

    let ignore_patterns = batch.ignore_patterns;
    let expand_root = source_root.clone();
    let expanded_paths = tokio::task::spawn_blocking(move || {
        expand_batch_paths(batch.paths, &expand_root, &ignore_patterns)
    })
    .await
    .map_err(|e| SyncerError::Daemon(format!("Path expansion panicked: {e}")))?;

    let session = state.session.read().await.clone();
    if let Some(session) = session
        && let Some(folder) = resolve_paired_folder(&session, &source_root, &batch.destination)
    {
        process_paired_batch(&session, &folder, &db, &source_root, expanded_paths).await?;
        return Ok(());
    }

    for abs_path in expanded_paths {
        let Ok(rel_path) = abs_path.strip_prefix(&source_root) else {
            continue;
        };
        let rel_str = rel_path.to_string_lossy().into_owned();

        let db_diff = db.clone();
        let abs_clone = abs_path.clone();
        let rel_clone = rel_str.clone();
        let delta =
            tokio::task::spawn_blocking(move || build_file_delta(&db_diff, &abs_clone, &rel_clone))
                .await
                .map_err(|e| SyncerError::Daemon(format!("Diff worker panicked: {e}")))??;

        let Some((req_action, pending_snapshot)) = delta else {
            continue;
        };

        let payload = encode_rkyv(&req_action).map_err(SyncerError::Daemon)?;
        send_to_destination(&batch.destination, &abs_path, &rel_str, &payload).await?;

        let db_commit = db.clone();
        tokio::task::spawn_blocking(move || {
            commit_snapshot(&db_commit, &rel_str, pending_snapshot)
        })
        .await
        .map_err(|e| SyncerError::Daemon(format!("DB commit panicked: {e}")))??;
    }

    Ok(())
}

/// Resolves whether a watch batch targets a paired v2.0.0 `FolderID`.
/// Matches explicit `folder://<id>` destinations or `broker` destinations for a paired source root.
pub(crate) fn resolve_paired_folder(
    session: &ClientSession,
    source_root: &Path,
    destination: &str,
) -> Option<LocalFolderState> {
    if let Some(folder_id) = destination.strip_prefix("folder://") {
        let id = folder_id.trim();
        if !id.is_empty() {
            return session.get_folder(id);
        }
    }
    if destination == "broker"
        || destination.starts_with("wss://")
        || destination.starts_with("https://")
    {
        return session.find_folder_by_path(source_root);
    }
    None
}

/// Pushes debounced filesystem changes for a paired folder via `ClientSession::push_mutation`,
/// enforcing pause/ACL checks, echo suppression, `base_hash` preconditions, and commit-after-ACK.
/// Returns the number of mutations pushed and acknowledged by the broker.
pub(crate) async fn process_paired_batch(
    session: &ClientSession,
    folder: &LocalFolderState,
    db: &sled::Db,
    source_root: &Path,
    expanded_paths: Vec<PathBuf>,
) -> Result<usize, SyncerError> {
    if folder.paused || !folder.acl.can_write() {
        return Ok(0);
    }

    let mut pushed = 0usize;
    let echo = session.echo_suppressor();

    for abs_path in expanded_paths {
        let Ok(rel_path) = abs_path.strip_prefix(source_root) else {
            continue;
        };
        let Ok(rel_str) = normalize_rel_path(&rel_path.to_string_lossy()) else {
            continue;
        };

        let db_read = db.clone();
        let rel_read = rel_str.clone();
        let prev_meta =
            tokio::task::spawn_blocking(move || load_historical_meta(&db_read, &rel_read))
                .await
                .map_err(|e| SyncerError::Daemon(format!("DB read panicked: {e}")))??;

        let base_hash = prev_meta.as_ref().map(|m| m.hash.clone());

        // Inspect file on disk (missing path represents deletion), hashing without buffering content.
        let (current_hash, size, modified_time) = if abs_path.exists() {
            let fs_meta = std::fs::metadata(&abs_path).map_err(|e| {
                SyncerError::Daemon(format!("Failed to stat {}: {e}", abs_path.display()))
            })?;
            if fs_meta.is_dir() {
                continue;
            }
            let modified_time = fs_meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let hash = sha256_file(&abs_path)?;
            (Some(hash), fs_meta.len(), modified_time)
        } else {
            let deleted_at = std::time::SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            (None, 0, deleted_at)
        };

        // 1. Echo suppression: drop events produced by our own remote applies.
        if echo.check_and_consume(&folder.folder_id, &rel_str, current_hash.as_deref()) {
            // Still record metadata locally so future edits use the synced hash as `base_hash`.
            persist_paired_meta(db, &rel_str, current_hash.as_deref(), size, modified_time).await?;
            continue;
        }

        // 2. No-op / touch-only fast path.
        if current_hash == base_hash {
            if let (Some(prev), Some(hash)) = (&prev_meta, &current_hash)
                && (prev.size != size || prev.modified_time != modified_time)
            {
                persist_paired_meta(db, &rel_str, Some(hash), size, modified_time).await?;
            }
            continue;
        }

        // 3. Upload chunks (if write) and wait for decoupled ServerAck.
        if current_hash.is_some() {
            session
                .push_mutation_from_file(
                    &folder.folder_id,
                    &rel_str,
                    base_hash,
                    &abs_path,
                    modified_time,
                )
                .await?;
        } else {
            session
                .push_mutation(&folder.folder_id, &rel_str, base_hash, None, modified_time)
                .await?;
        }

        // 4. Commit-after-delivery: update sled ONLY after ServerAck succeeds.
        persist_paired_meta(db, &rel_str, current_hash.as_deref(), size, modified_time).await?;
        pushed += 1;
    }

    Ok(pushed)
}

/// Persists updated `FileMetaData` (or removes metadata on deletion) in the local `sled` DB.
async fn persist_paired_meta(
    db: &sled::Db,
    rel_path: &str,
    hash: Option<&str>,
    size: u64,
    modified_time: u64,
) -> Result<(), SyncerError> {
    let db_write = db.clone();
    let rel = rel_path.to_string();
    let hash_opt = hash.map(str::to_string);
    tokio::task::spawn_blocking(move || match hash_opt {
        Some(h) => {
            let meta = FileMetaData {
                relative_path: rel.clone(),
                size,
                modified_time,
                hash: h,
            };
            let meta_bytes = encode_rkyv(&meta).map_err(SyncerError::Daemon)?;
            save_raw_meta(&db_write, &rel, meta_bytes.as_ref())
        }
        None => remove_meta(&db_write, &rel),
    })
    .await
    .map_err(|e| SyncerError::Daemon(format!("DB commit panicked: {e}")))?
}

fn expand_batch_paths(
    paths: Vec<PathBuf>,
    source_root: &Path,
    ignore_patterns: &[String],
) -> Vec<PathBuf> {
    let mut expanded = HashSet::new();
    for path in paths {
        if should_ignore_path(&path, Some(source_root), ignore_patterns) {
            continue;
        }
        if path.is_dir() {
            for entry in WalkDir::new(&path)
                .into_iter()
                .filter_entry(|e| !should_ignore_path(e.path(), Some(source_root), ignore_patterns))
                .filter_map(Result::ok)
            {
                if entry.file_type().is_file() {
                    expanded.insert(entry.into_path());
                }
            }
        } else {
            expanded.insert(path);
        }
    }
    expanded.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::server::ServerState;
    use crate::net::server::broker::serve_broker;
    use crate::net::server::routes::setup_routes_with_state;
    use crate::net::server::store::BrokerStore;
    use crate::protocol::sync::ConflictStrategy;
    use crate::protocol::wire::FolderAcl;
    use crate::sync::hash::sha256_bytes;
    use ed25519_dalek::SigningKey;
    use rand_core::OsRng;
    use tempfile::tempdir;
    use tokio::net::TcpListener;

    async fn spawn_test_broker() -> (
        tempfile::TempDir,
        String,
        String,
        tokio::task::JoinHandle<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let dir = tempdir().unwrap();
        let store = Arc::new(BrokerStore::open(dir.path()).unwrap());
        let proto_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proto_port = proto_l.local_addr().unwrap().port();
        let http_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_l.local_addr().unwrap().to_string();
        let state = ServerState {
            broker: Arc::clone(&store),
            upload_limiter: None,
            download_limiter: None,
            throttle_lan: false,
        };
        let app = setup_routes_with_state(state);
        let b = tokio::spawn(serve_broker(proto_l, store, None, None, false));
        let h = tokio::spawn(async move {
            let _ = axum::serve(http_l, app).await;
        });
        (dir, http_addr, format!("127.0.0.1:{proto_port}"), b, h)
    }

    #[tokio::test]
    async fn process_paired_batch_pushes_suppresses_echo_and_respects_pause_and_acl() {
        let (_bdir, http_addr, proto_addr, b_task, h_task) = spawn_test_broker().await;
        let src = tempdir().unwrap();
        let state_dir = tempdir().unwrap();
        let db = crate::sync::store::init_db(state_dir.path()).unwrap();

        let session = ClientSession::connect(
            http_addr,
            proto_addr,
            SigningKey::generate(&mut OsRng),
            state_dir.path().join("folders.toml"),
        )
        .await
        .unwrap();

        let (_, folder_id, _) = session
            .create_invite(
                src.path().to_path_buf(),
                FolderAcl::ReadWrite,
                600,
                ConflictStrategy::NewerWins,
            )
            .await
            .unwrap();
        let folder = resolve_paired_folder(&session, src.path(), &format!("folder://{folder_id}"))
            .expect("explicit folder:// destination must resolve");
        assert!(resolve_paired_folder(&session, src.path(), "broker").is_some());
        assert!(resolve_paired_folder(&session, src.path(), "/tmp/local-dst").is_none());

        // 1. Echo-suppressed write is skipped without uploading, yet records baseline hash in sled
        let echo_file = src.path().join("echo.txt");
        let echo_bytes = b"from remote";
        std::fs::write(&echo_file, echo_bytes).unwrap();
        let echo_hash = sha256_bytes(echo_bytes);
        session
            .echo_suppressor()
            .record(&folder_id, "echo.txt", Some(echo_hash.clone()));

        let pushed =
            process_paired_batch(&session, &folder, &db, src.path(), vec![echo_file.clone()])
                .await
                .unwrap();
        assert_eq!(pushed, 0);
        assert_eq!(
            load_historical_meta(&db, "echo.txt").unwrap().unwrap().hash,
            echo_hash
        );

        // 2. Unmodified file is a no-op
        let pushed_noop =
            process_paired_batch(&session, &folder, &db, src.path(), vec![echo_file.clone()])
                .await
                .unwrap();
        assert_eq!(pushed_noop, 0);

        // 3. New local edit pushes once and commits metadata to sled
        let local_file = src.path().join("local.txt");
        std::fs::write(&local_file, b"hello v1").unwrap();
        let pushed_1 =
            process_paired_batch(&session, &folder, &db, src.path(), vec![local_file.clone()])
                .await
                .unwrap();
        assert_eq!(pushed_1, 1);
        assert_eq!(
            load_historical_meta(&db, "local.txt")
                .unwrap()
                .unwrap()
                .hash,
            sha256_bytes(b"hello v1")
        );

        // 4. Paused folder and ReadOnly folder push 0 mutations
        let mut paused = folder.clone();
        paused.paused = true;
        std::fs::write(&local_file, b"hello v2").unwrap();
        assert_eq!(
            process_paired_batch(&session, &paused, &db, src.path(), vec![local_file.clone()])
                .await
                .unwrap(),
            0
        );
        let mut ro = folder.clone();
        ro.acl = FolderAcl::ReadOnly;
        assert_eq!(
            process_paired_batch(&session, &ro, &db, src.path(), vec![local_file.clone()])
                .await
                .unwrap(),
            0
        );
        // sled must still hold v1 hash since paused/RO skipped delivery
        assert_eq!(
            load_historical_meta(&db, "local.txt")
                .unwrap()
                .unwrap()
                .hash,
            sha256_bytes(b"hello v1")
        );

        // 5. Deleting local file pushes tombstone and removes metadata from sled
        std::fs::remove_file(&local_file).unwrap();
        assert_eq!(
            process_paired_batch(&session, &folder, &db, src.path(), vec![local_file])
                .await
                .unwrap(),
            1
        );
        assert!(load_historical_meta(&db, "local.txt").unwrap().is_none());

        b_task.abort();
        h_task.abort();
    }
}
