use crate::daemon::DaemonState;
use crate::error::SyncerError;
use crate::protocol::encode_rkyv;
use crate::sync::diff::build_file_delta;
use crate::sync::should_ignore_path;
use crate::sync::store::{commit_snapshot, get_or_open_db};
use crate::sync::transport::send_to_destination;
use crate::sync::watcher::WatchBatch;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use walkdir::WalkDir;

/// Processes a batch of filesystem events: computes deltas, delivers them, and commits snapshots.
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
        tokio::task::spawn_blocking(move || commit_snapshot(&db_commit, &rel_str, pending_snapshot))
            .await
            .map_err(|e| SyncerError::Daemon(format!("DB commit panicked: {e}")))??;
    }

    Ok(())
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
