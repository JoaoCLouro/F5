use std::path::{Path, PathBuf};
use std::time::{UNIX_EPOCH};
use dashmap::DashMap;
use rkyv::rancor::Error as RkyvError;
use rkyv::util::AlignedVec;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;


use crate::client::{Action, Changes};
use crate::types::FileMetaData;
use crate::{client::RequestAction, types::SyncerError};

/// Holds serialized `FileMetaData` and raw file bytes to commit after delivery succeeds.
pub struct PendingSnapshot {
    pub meta_bytes: Vec<u8>,
    pub content_bytes: Vec<u8>,
}

pub fn get_or_open_db(
    dbs: &DashMap<PathBuf, sled::Db>,
    source_root: &Path,
) -> Result<sled::Db, SyncerError> {
    if let Some(db) = dbs.get(source_root) {
        return Ok(db.clone());
    }
    let db_path = source_root.join(".syncer_state");
    let db = sled::open(&db_path).map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
    dbs.insert(source_root.to_path_buf(), db.clone());
    Ok(db)
}

/// Persists updated `FileMetaData` and snapshot bytes (or removes deleted keys) in `sled`.
pub fn commit_snapshot(
    db: &sled::Db,
    rel_path: &str,
    pending: Option<PendingSnapshot>,
) -> Result<(), SyncerError> {
    let snapshots = db
        .open_tree("snapshots")
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;

    match pending {
        Some(snap) => {
            db.insert(rel_path.as_bytes(), snap.meta_bytes)
                .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
            snapshots
                .insert(rel_path.as_bytes(), snap.content_bytes)
                .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        }
        None => {
            db.remove(rel_path.as_bytes())
                .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
            snapshots
                .remove(rel_path.as_bytes())
                .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        }
    }
    Ok(())
}

/// Builds a file delta by comparing the current state of a file on disk with its historical metadata stored in the sled database. 
/// It returns an optional tuple containing a `RequestAction` and an optional `PendingSnapshot` if changes are detected.
pub fn build_file_delta(
    db: &sled::Db,
    abs_path: &Path,
    rel_path: &str,
) -> Result<Option<(RequestAction, Option<PendingSnapshot>)>, SyncerError> {
    let snapshots = db
        .open_tree("snapshots")
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;

    let prev_meta = load_historical_meta(db, rel_path)?;

    // Deletion path: file removed from disk
    if !abs_path.exists() {
        let Some(_) = prev_meta else {
            return Ok(None);
        };

        let old_text = snapshots
            .get(rel_path.as_bytes())
            .map_err(|e| SyncerError::DatabaseError(e.to_string()))?
            .map(|ivec| String::from_utf8_lossy(&ivec).into_owned())
            .unwrap_or_default();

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
    let hash = compute_hash(&content_bytes);

    let next_meta = FileMetaData {
        relative_path: rel_path.to_string(),
        size,
        modified_time,
        hash: hash.clone(),
    };
    let meta_bytes = rkyv::to_bytes::<RkyvError>(&next_meta)
        .map_err(|e| SyncerError::Daemon(format!("Failed to serialize FileMetaData: {e}")))?
        .to_vec();

    // Content-unchanged path (e.g., `touch` changed mtime only): refresh metadata
    if let Some(ref prev) = prev_meta {
        if prev.hash == hash {
            db.insert(rel_path.as_bytes(), meta_bytes)
                .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
            return Ok(None);
        }
    }

    let old_text = snapshots
        .get(rel_path.as_bytes())
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?
        .map(|ivec| String::from_utf8_lossy(&ivec).into_owned())
        .unwrap_or_default();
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

/// Loads the historical `FileMetaData` for a given relative path from the sled database.
pub fn load_historical_meta(
    db: &sled::Db,
    rel_path: &str,
) -> Result<Option<FileMetaData>, SyncerError> {
    let Some(raw) = db
        .get(rel_path.as_bytes())
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?
    else {
        return Ok(None);
    };

    let mut aligned = AlignedVec::<16>::with_capacity(raw.len());
    aligned.extend_from_slice(&raw);
    let meta = rkyv::from_bytes::<FileMetaData, RkyvError>(&aligned)
        .map_err(|e| SyncerError::DatabaseError(format!("Corrupt FileMetaData archive: {e}")))?;
    Ok(Some(meta))
}

///  Computes the diff between two text strings line by line, returning a vector of `Changes` that represent the differences.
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

/// Computes the SHA-256 hash of the given byte slice and returns it as a hexadecimal string.
fn compute_hash(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn compute_hash_produces_expected_sha256_hex() {
        assert_eq!(
            compute_hash(b"hello"),
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
    }

    #[test]
    fn diff_lines_covers_insert_replace_remove_and_noop() {
        // Initial file insertion
        let inserted = diff_lines("", "first\nsecond\n");
        assert_eq!(inserted.len(), 2);
        assert_eq!(inserted[0].line, 0);
        assert_eq!(inserted[0].content, "first");
        assert!(matches!(inserted[0].action, Action::Insert));
        assert_eq!(inserted[1].line, 1);
        assert_eq!(inserted[1].content, "second");
        assert!(matches!(inserted[1].action, Action::Insert));

        // Identical content produces no delta
        assert!(diff_lines("first\nsecond\n", "first\nsecond\n").is_empty());

        // Line replacement + trailing line removal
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
        let db = sled::open(dir.path().join(".syncer_state")).unwrap();
        let snapshots = db.open_tree("snapshots").unwrap();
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

        // Commit snapshot (simulating successful delivery)
        db.insert(b"notes.txt", snap.meta_bytes).unwrap();
        snapshots.insert(b"notes.txt", snap.content_bytes).unwrap();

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

        db.insert(b"notes.txt", snap.meta_bytes).unwrap();
        snapshots.insert(b"notes.txt", snap.content_bytes).unwrap();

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
    }
}
