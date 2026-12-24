pub mod apply;
pub mod diff;
pub mod hash;
pub mod reconcile;
pub mod store;
pub mod transport;
pub mod watcher;

use std::path::Path;

pub use crate::protocol::wire::STATE_DIR_NAME;

/// Returns `true` when `path` points inside internal state storage or matches any ignore pattern.
/// When `root` is provided, `ignore_patterns` are matched against the path relative to `root`
/// so ancestor directory names (such as `/tmp/.tmp...`) do not accidentally suppress all events.
pub fn should_ignore_path(path: &Path, root: Option<&Path>, ignore_patterns: &[String]) -> bool {
    if path.to_string_lossy().contains(STATE_DIR_NAME) {
        return true;
    }
    let candidate = root
        .and_then(|r| path.strip_prefix(r).ok())
        .unwrap_or(path);
    let candidate_str = candidate.to_string_lossy();
    ignore_patterns
        .iter()
        .any(|pattern| candidate_str.contains(pattern))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_ignore_path_checks_relative_path_and_state_dir() {
        let root = Path::new("/tmp/.tmpXYZ");
        let patterns = vec![".tmp".to_string(), "ignored_dir".to_string()];

        // Ancestor dir `/tmp/.tmpXYZ` must not cause `sync.txt` to be ignored
        assert!(!should_ignore_path(
            Path::new("/tmp/.tmpXYZ/sync.txt"),
            Some(root),
            &patterns
        ));
        assert!(should_ignore_path(
            Path::new("/tmp/.tmpXYZ/scratch.tmp"),
            Some(root),
            &patterns
        ));
        assert!(should_ignore_path(
            Path::new("/tmp/.tmpXYZ/ignored_dir/file.txt"),
            Some(root),
            &patterns
        ));
        assert!(should_ignore_path(
            Path::new("/tmp/.tmpXYZ/.syncer_state/db"),
            Some(root),
            &patterns
        ));
    }
}
