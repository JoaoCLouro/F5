use crate::error::SyncerError;
use crate::protocol::sync::FileMetaData;
use crate::protocol::{decode_rkyv, encode_rkyv};
use crate::sync::STATE_DIR_NAME;
use dashmap::DashMap;
use std::path::{Path, PathBuf};

const SNAPSHOTS_TREE: &str = "snapshots";

/// Holds serialized `FileMetaData` and raw file bytes to commit after delivery succeeds.
pub struct PendingSnapshot {
    pub meta_bytes: Vec<u8>,
    pub content_bytes: Vec<u8>,
}

/// Opens (or creates) the `.syncer_state` sled database inside `root`.
pub fn init_db(root: &Path) -> Result<sled::Db, SyncerError> {
    let db_path = root.join(STATE_DIR_NAME);
    std::fs::create_dir_all(&db_path).map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
    sled::open(&db_path).map_err(|e| SyncerError::DatabaseError(e.to_string()))
}

/// Returns a cached sled handle for `source_root` or opens it atomically on demand.
pub fn get_or_open_db(
    dbs: &DashMap<PathBuf, sled::Db>,
    source_root: &Path,
) -> Result<sled::Db, SyncerError> {
    use dashmap::mapref::entry::Entry;
    match dbs.entry(source_root.to_path_buf()) {
        Entry::Occupied(entry) => Ok(entry.get().clone()),
        Entry::Vacant(slot) => {
            let db = init_db(source_root)?;
            slot.insert(db.clone());
            Ok(db)
        }
    }
}

/// Loads the historical `FileMetaData` for a given relative path from the sled database.
pub fn load_historical_meta(
    db: &sled::Db,
    relative_path: &str,
) -> Result<Option<FileMetaData>, SyncerError> {
    let Some(raw) = db
        .get(relative_path.as_bytes())
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?
    else {
        return Ok(None);
    };

    let meta = decode_rkyv::<FileMetaData>(&raw)
        .map_err(|e| SyncerError::DatabaseError(format!("Corrupt FileMetaData archive: {e}")))?;
    Ok(Some(meta))
}

/// Serializes and saves `FileMetaData` into the default sled tree.
pub fn save_meta(db: &sled::Db, metadata: &FileMetaData) -> Result<(), SyncerError> {
    let serialized = encode_rkyv(metadata).map_err(|e| {
        SyncerError::DatabaseError(format!("Failed to serialize FileMetaData: {e}"))
    })?;
    save_raw_meta(db, &metadata.relative_path, serialized.as_ref())
}

/// Inserts pre-serialized `FileMetaData` bytes into the default sled tree.
pub fn save_raw_meta(
    db: &sled::Db,
    relative_path: &str,
    meta_bytes: &[u8],
) -> Result<(), SyncerError> {
    db.insert(relative_path.as_bytes(), meta_bytes)
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
    Ok(())
}

/// Removes a path's metadata from the default sled tree.
pub fn remove_meta(db: &sled::Db, relative_path: &str) -> Result<(), SyncerError> {
    db.remove(relative_path.as_bytes())
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
    Ok(())
}

/// Reads the stored snapshot text for `relative_path`, returning an empty string if absent.
pub fn load_snapshot_text(db: &sled::Db, relative_path: &str) -> Result<String, SyncerError> {
    let snapshots = db
        .open_tree(SNAPSHOTS_TREE)
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
    Ok(snapshots
        .get(relative_path.as_bytes())
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?
        .map(|ivec| String::from_utf8_lossy(&ivec).into_owned())
        .unwrap_or_default())
}

/// Persists updated `FileMetaData` and snapshot bytes (or removes deleted keys) in `sled`.
pub fn commit_snapshot(
    db: &sled::Db,
    rel_path: &str,
    pending: Option<PendingSnapshot>,
) -> Result<(), SyncerError> {
    let snapshots = db
        .open_tree(SNAPSHOTS_TREE)
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;

    match pending {
        Some(snap) => {
            save_raw_meta(db, rel_path, &snap.meta_bytes)?;
            snapshots
                .insert(rel_path.as_bytes(), snap.content_bytes)
                .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        }
        None => {
            remove_meta(db, rel_path)?;
            snapshots
                .remove(rel_path.as_bytes())
                .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        }
    }
    Ok(())
}

pub fn flush_db(db: &sled::Db) -> Result<(), SyncerError> {
    db.flush()
        .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
    Ok(())
}
