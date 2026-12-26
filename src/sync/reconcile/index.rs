use crate::error::SyncerError;
use crate::protocol::sync::FileMetaData;
use crate::sync::hash::sha256_file;
use crate::sync::should_ignore_path;
use std::{collections::HashMap, path::Path};
use walkdir::WalkDir;

pub fn compute_file_hash(path: &Path) -> Result<String, SyncerError> {
    sha256_file(path)
}

pub fn scan_directory_tree(
    root: &Path,
    ignore_patterns: &[String],
) -> Result<HashMap<String, FileMetaData>, SyncerError> {
    let mut file_map: HashMap<String, FileMetaData> = HashMap::new();

    for entry in WalkDir::new(root).into_iter().filter_map(Result::ok) {
        let path = entry.path();
        if path.is_dir() || should_ignore_path(path, Some(root), ignore_patterns) {
            continue;
        }

        match compute_file_hash(path) {
            Ok(hash) => {
                let metadata = std::fs::metadata(path).map_err(SyncerError::Io)?;
                let modified = metadata.modified().map_err(SyncerError::Io)?;

                let file_path = path
                    .strip_prefix(root)
                    .map(|p| p.to_string_lossy().into_owned())
                    .unwrap_or_else(|_| path.to_string_lossy().into_owned());

                let file_meta = FileMetaData {
                    relative_path: file_path.clone(),
                    size: metadata.len(),
                    modified_time: modified
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_secs())
                        .unwrap_or(0),
                    hash,
                };

                file_map.insert(file_path, file_meta);
            }
            Err(e) => {
                eprintln!("Error computing hash for {}: {}", path.display(), e);
            }
        }
    }
    Ok(file_map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::{NamedTempFile, tempdir};

    #[test]
    fn test_compute_file_hash_correctness() {
        let mut temp_file = NamedTempFile::new().expect("Failed to create temp file");
        write!(temp_file, "hello world").expect("Failed to write buffer");
        let expected_sha256 = "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9";
        let computed_hash = compute_file_hash(temp_file.path()).unwrap();
        assert_eq!(computed_hash, expected_sha256);
    }

    #[test]
    fn scan_directory_tree_respects_ignore_patterns_and_state_dir() {
        let dir = tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join(".syncer_state")).unwrap();
        std::fs::write(dir.path().join(".syncer_state/db"), b"internal").unwrap();
        std::fs::create_dir_all(dir.path().join("target")).unwrap();
        std::fs::write(dir.path().join("target/out.bin"), b"ignored").unwrap();
        std::fs::write(dir.path().join("keep.txt"), b"kept").unwrap();

        let map = scan_directory_tree(dir.path(), &["target".to_string()]).unwrap();
        assert_eq!(map.len(), 1);
        assert!(map.contains_key("keep.txt"));
    }
}
