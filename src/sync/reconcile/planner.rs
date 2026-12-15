use crate::error::SyncerError;
use crate::protocol::sync::{ConflictStrategy, FileMetaData, SyncAction};
use crate::sync::reconcile::conflict::resolve_conflict;
use crate::sync::store::load_historical_meta;
use sled::Db;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

pub fn generate_sync_plan(
    source_map: &HashMap<String, FileMetaData>,
    dest_map: &HashMap<String, FileMetaData>,
    db: &Db,
    conflict_strategy: &ConflictStrategy,
) -> Result<Vec<SyncAction>, SyncerError> {
    let mut plan = Vec::new();
    let mut all_keys = HashSet::new();

    for key in source_map.keys() {
        all_keys.insert(key);
    }
    for key in dest_map.keys() {
        all_keys.insert(key);
    }

    for key in all_keys {
        let in_source = source_map.get(key);
        let in_dest = dest_map.get(key);
        let in_history = load_historical_meta(db, key)?;

        match (in_source, in_dest) {
            (Some(src_meta), Some(dest_meta)) => {
                if src_meta.hash != dest_meta.hash {
                    plan.push(resolve_conflict(src_meta, dest_meta, conflict_strategy));
                }
            }
            (Some(_), None) => {
                if in_history.is_some() {
                    plan.push(SyncAction::DeleteSource(PathBuf::from(key)));
                } else {
                    plan.push(SyncAction::CopySourceToDest(PathBuf::from(key)));
                }
            }
            (None, Some(_)) => {
                if in_history.is_some() {
                    plan.push(SyncAction::DeleteDest(PathBuf::from(key)));
                } else {
                    plan.push(SyncAction::CopyDestToSource(PathBuf::from(key)));
                }
            }
            (None, None) => unreachable!(),
        }
    }

    Ok(plan)
}
