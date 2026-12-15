use crate::error::SyncerError;
use crate::protocol::encode_rkyv;
use crate::protocol::sync::{Action, Changes, FileMetaData, RequestAction};
use crate::sync::hash::sha256_bytes;
use crate::sync::store::{
    PendingSnapshot, load_historical_meta, load_snapshot_text, save_raw_meta,
};
use std::path::Path;
use std::time::UNIX_EPOCH;

/// Builds a file delta by comparing the current state of a file on disk with its historical
/// metadata stored in `sled`. Returns a `RequestAction` and an optional `PendingSnapshot`.
pub fn build_file_delta(
    db: &sled::Db,
    abs_path: &Path,
    rel_path: &str,
) -> Result<Option<(RequestAction, Option<PendingSnapshot>)>, SyncerError> {
    let prev_meta = load_historical_meta(db, rel_path)?;

    // Deletion path: file removed from disk
    if !abs_path.exists() {
        let Some(_) = prev_meta else {
            return Ok(None);
        };

        let old_text = load_snapshot_text(db, rel_path)?;
        let actions = diff_lines(&old_text, "");
        return Ok(Some((
            RequestAction {
                path: rel_path.to_string(),
                actions,
            },
            None,
        )));
    }

    let fs_meta = std::fs::metadata(abs_path)
        .map_err(|e| SyncerError::Daemon(format!("Failed to stat {}: {e}", abs_path.display())))?;

    if fs_meta.is_dir() {
        return Ok(None);
    }

    let size = fs_meta.len();
    let modified_time = fs_meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);

    // Fast-path: size and mtime match `FileMetaData` in `sled`
    if let Some(ref prev) = prev_meta {
        if prev.size == size && prev.modified_time == modified_time {
            return Ok(None);
        }
    }

    let content_bytes = std::fs::read(abs_path)
        .map_err(|e| SyncerError::Daemon(format!("Failed to read {}: {e}", abs_path.display())))?;
    let hash = sha256_bytes(&content_bytes);

    let next_meta = FileMetaData {
        relative_path: rel_path.to_string(),
        size,
        modified_time,
        hash: hash.clone(),
    };
    let meta_bytes = encode_rkyv(&next_meta)
        .map_err(SyncerError::Daemon)?
        .to_vec();

    // Content-unchanged path (e.g., `touch` changed mtime only): refresh metadata
    if let Some(ref prev) = prev_meta {
        if prev.hash == hash {
            save_raw_meta(db, rel_path, &meta_bytes)?;
            return Ok(None);
        }
    }

    let old_text = load_snapshot_text(db, rel_path)?;
    let new_text = String::from_utf8_lossy(&content_bytes);

    let actions = diff_lines(&old_text, &new_text);
    if actions.is_empty() {
        return Ok(None);
    }

    Ok(Some((
        RequestAction {
            path: rel_path.to_string(),
            actions,
        },
        Some(PendingSnapshot {
            meta_bytes,
            content_bytes,
        }),
    )))
}

/// Computes a line-by-line diff between two text strings.
pub fn diff_lines(old_text: &str, new_text: &str) -> Vec<Changes> {
    let old_lines: Vec<&str> = if old_text.is_empty() {
        Vec::new()
    } else {
        old_text.lines().collect()
    };
    let new_lines: Vec<&str> = if new_text.is_empty() {
        Vec::new()
    } else {
        new_text.lines().collect()
    };

    let max_len = old_lines.len().max(new_lines.len());
    let mut actions = Vec::new();

    for idx in 0..max_len {
        let Ok(line) = u16::try_from(idx) else {
            break;
        };
        match (old_lines.get(idx), new_lines.get(idx)) {
            (Some(&o), Some(&n)) if o != n => actions.push(Changes {
                line,
                content: n.to_string(),
                action: Action::Replace,
            }),
            (None, Some(&n)) => actions.push(Changes {
                line,
                content: n.to_string(),
                action: Action::Insert,
            }),
            (Some(_), None) => actions.push(Changes {
                line,
                content: String::new(),
                action: Action::Remove,
            }),
            _ => {}
        }
    }

    actions
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::store::commit_snapshot;
    use tempfile::tempdir;

    #[test]
    fn diff_lines_covers_insert_replace_remove_and_noop() {
        let inserted = diff_lines("", "first\nsecond\n");
        assert_eq!(inserted.len(), 2);
        assert_eq!(inserted[0].line, 0);
        assert_eq!(inserted[0].content, "first");
        assert!(matches!(inserted[0].action, Action::Insert));
        assert_eq!(inserted[1].line, 1);
        assert_eq!(inserted[1].content, "second");
        assert!(matches!(inserted[1].action, Action::Insert));

        assert!(diff_lines("first\nsecond\n", "first\nsecond\n").is_empty());

        let edited = diff_lines("first\nsecond\nthird\n", "first\nupdated\n");
        assert_eq!(edited.len(), 2);
        assert_eq!(edited[0].line, 1);
        assert_eq!(edited[0].content, "updated");
        assert!(matches!(edited[0].action, Action::Replace));
        assert_eq!(edited[1].line, 2);
        assert!(matches!(edited[1].action, Action::Remove));
    }

    #[test]
    fn build_file_delta_tracks_lifecycle_in_sled() {
        let dir = tempdir().unwrap();
        let db = crate::sync::store::init_db(dir.path()).unwrap();
        let file = dir.path().join("notes.txt");

        // 1. Untracked deletion is a no-op
        assert!(build_file_delta(&db, &file, "notes.txt").unwrap().is_none());

        // 2. Initial creation produces Insert actions + PendingSnapshot
        std::fs::write(&file, "alpha\nbeta\n").unwrap();
        let (req, snap) = build_file_delta(&db, &file, "notes.txt")
            .unwrap()
            .expect("expected delta for newly created file");
        let snap = snap.expect("expected snapshot for existing file");
        assert_eq!(req.path, "notes.txt");
        assert_eq!(req.actions.len(), 2);

        commit_snapshot(&db, "notes.txt", Some(snap)).unwrap();

        // 3. Unmodified file hits fast-path and returns None
        assert!(build_file_delta(&db, &file, "notes.txt").unwrap().is_none());

        // 4. Editing line 2 emits a single Replace action
        std::fs::write(&file, "alpha\ngamma\n").unwrap();
        let (req, snap) = build_file_delta(&db, &file, "notes.txt")
            .unwrap()
            .expect("expected delta for edited file");
        let snap = snap.expect("expected updated snapshot");
        assert_eq!(req.actions.len(), 1);
        assert_eq!(req.actions[0].line, 1);
        assert_eq!(req.actions[0].content, "gamma");
        assert!(matches!(req.actions[0].action, Action::Replace));

        commit_snapshot(&db, "notes.txt", Some(snap)).unwrap();

        // 5. Deleting the file emits Remove actions and `None` snapshot
        std::fs::remove_file(&file).unwrap();
        let (req, snap) = build_file_delta(&db, &file, "notes.txt")
            .unwrap()
            .expect("expected delta for deleted file");
        assert!(snap.is_none());
        assert_eq!(req.actions.len(), 2);
        assert!(
            req.actions
                .iter()
                .all(|c| matches!(c.action, Action::Remove))
        );

        commit_snapshot(&db, "notes.txt", None).unwrap();
        assert!(build_file_delta(&db, &file, "notes.txt").unwrap().is_none());

        // 6. Directory paths return None without failing
        let subdir = dir.path().join("subdir");
        std::fs::create_dir_all(&subdir).unwrap();
        assert!(build_file_delta(&db, &subdir, "subdir").unwrap().is_none());

        // 7. Rewriting identical content with changed size/mtime refreshes metadata with no delta
        std::fs::write(&file, "same\n").unwrap();
        let (_, snap) = build_file_delta(&db, &file, "notes.txt").unwrap().unwrap();
        commit_snapshot(&db, "notes.txt", snap).unwrap();
        // Force a different mtime in stored metadata while keeping identical hash
        let mut stale_meta = load_historical_meta(&db, "notes.txt").unwrap().unwrap();
        stale_meta.modified_time = stale_meta.modified_time.saturating_sub(100);
        crate::sync::store::save_meta(&db, &stale_meta).unwrap();
        assert!(build_file_delta(&db, &file, "notes.txt").unwrap().is_none());
        let refreshed = load_historical_meta(&db, "notes.txt").unwrap().unwrap();
        assert_ne!(refreshed.modified_time, stale_meta.modified_time);
    }
}
