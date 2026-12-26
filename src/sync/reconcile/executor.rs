use crate::error::SyncerError;
use crate::protocol::sync::{FileMetaData, SyncAction};
use crate::sync::reconcile::conflict::handle_manual_resolution;
use crate::sync::reconcile::index::compute_file_hash;
use crate::sync::store;
use sled::Db;
use std::{fs, path::Path};

pub fn execute_plan(
    plan: Vec<SyncAction>,
    source_root: &Path,
    dest_root: &Path,
    db: &Db,
) -> Result<(), SyncerError> {
    let mut deferred_conflicts = Vec::new();

    for event in plan {
        if let SyncAction::ManualResolution(rel_path, _) = event {
            deferred_conflicts.push(rel_path);
        } else {
            execute_action(&event, source_root, dest_root, db)?;
        }
    }
    store::flush_db(db)?;

    if !deferred_conflicts.is_empty() {
        println!(
            "\n--- Manual Resolutions Required ({}) ---",
            deferred_conflicts.len()
        );
        for rel_path in deferred_conflicts {
            if let Some(resolved_action) = handle_manual_resolution(&rel_path)? {
                execute_action(&resolved_action, source_root, dest_root, db)?;
                store::flush_db(db)?;
            }
        }
    }
    Ok(())
}

fn execute_action(
    action: &SyncAction,
    source_root: &Path,
    dest_root: &Path,
    db: &Db,
) -> Result<(), SyncerError> {
    match action {
        SyncAction::CopySourceToDest(relative_path) => {
            copy_and_record(
                &source_root.join(relative_path),
                &dest_root.join(relative_path),
                relative_path,
                db,
            )?;
        }
        SyncAction::CopyDestToSource(relative_path) => {
            copy_and_record(
                &dest_root.join(relative_path),
                &source_root.join(relative_path),
                relative_path,
                db,
            )?;
        }
        SyncAction::DeleteSource(relative_path) => {
            remove_and_record(&source_root.join(relative_path), relative_path, db)?;
        }
        SyncAction::DeleteDest(relative_path) => {
            remove_and_record(&dest_root.join(relative_path), relative_path, db)?;
        }
        SyncAction::ManualResolution(relative_path, _) => {
            if let Some(resolved_action) = handle_manual_resolution(relative_path)? {
                execute_action(&resolved_action, source_root, dest_root, db)?;
            }
        }
        SyncAction::Conflict(_, _, _) => {
            unreachable!("Conflicts should be resolved by the planner before execution");
        }
    }
    Ok(())
}

fn copy_and_record(
    from: &Path,
    to: &Path,
    relative_path: &Path,
    db: &Db,
) -> Result<(), SyncerError> {
    if let Some(parent) = to.parent() {
        fs::create_dir_all(parent).map_err(SyncerError::Io)?;
    }
    fs::copy(from, to).map_err(SyncerError::Io)?;
    update_db_state(db, to, relative_path)
}

fn remove_and_record(target: &Path, relative_path: &Path, db: &Db) -> Result<(), SyncerError> {
    if target.exists() {
        fs::remove_file(target).map_err(SyncerError::Io)?;
    }
    store::remove_meta(db, &relative_path.to_string_lossy())
}

fn update_db_state(db: &Db, absolute_path: &Path, relative_path: &Path) -> Result<(), SyncerError> {
    let metadata = fs::metadata(absolute_path).map_err(SyncerError::Io)?;
    let modified = metadata.modified().map_err(SyncerError::Io)?;
    let hash = compute_file_hash(absolute_path)?;

    let file_meta = FileMetaData {
        relative_path: relative_path.to_string_lossy().into_owned(),
        size: metadata.len(),
        modified_time: modified
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0),
        hash,
    };

    store::save_meta(db, &file_meta)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::sync::ConflictStrategy;
    use crate::sync::reconcile::index::scan_directory_tree;
    use crate::sync::reconcile::planner::generate_sync_plan;
    use tempfile::tempdir;

    #[test]
    fn reconcile_round_trip_copies_and_propagates_deletions() {
        let src = tempdir().unwrap();
        let dst = tempdir().unwrap();
        let state_dir = tempdir().unwrap();
        let db = store::init_db(state_dir.path()).unwrap();

        fs::write(src.path().join("a.txt"), "from src").unwrap();
        fs::write(dst.path().join("b.txt"), "from dst").unwrap();

        let src_map = scan_directory_tree(src.path(), &[]).unwrap();
        let dst_map = scan_directory_tree(dst.path(), &[]).unwrap();
        let plan =
            generate_sync_plan(&src_map, &dst_map, &db, &ConflictStrategy::SourceWins).unwrap();
        execute_plan(plan, src.path(), dst.path(), &db).unwrap();

        assert_eq!(
            fs::read_to_string(dst.path().join("a.txt")).unwrap(),
            "from src"
        );
        assert_eq!(
            fs::read_to_string(src.path().join("b.txt")).unwrap(),
            "from dst"
        );

        // Deleting a previously-synced file in dst should delete it in src on next plan
        fs::remove_file(dst.path().join("a.txt")).unwrap();
        let src_map = scan_directory_tree(src.path(), &[]).unwrap();
        let dst_map = scan_directory_tree(dst.path(), &[]).unwrap();
        let plan =
            generate_sync_plan(&src_map, &dst_map, &db, &ConflictStrategy::SourceWins).unwrap();
        execute_plan(plan, src.path(), dst.path(), &db).unwrap();

        assert!(!src.path().join("a.txt").exists());
    }
}
