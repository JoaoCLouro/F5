//! Safe local application of incoming remote mutations with echo suppression.
//!
//! Validates relative paths and SHA-256 preconditions before modifying local files, writes
//! updates atomically via stage-and-rename under `.syncer_state/tmp/`, routes concurrent edits
//! to the configured conflict strategy (including headless-safe `.conflict-*` sibling files),
//! and records applied hashes in [`EchoSuppressor`] so filesystem watchers drop echo events.

use crate::error::SyncerError;
use crate::protocol::sync::ConflictStrategy;
use crate::protocol::wire::{MutationEnvelope, normalize_rel_path};
use crate::sync::STATE_DIR_NAME;
use crate::sync::hash::{sha256_bytes, sha256_file};
use dashmap::DashMap;
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static STAGE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Default lifetime of an entry in the client-layer echo suppression set.
const DEFAULT_ECHO_TTL: Duration = Duration::from_secs(30);

/// Echo suppression map: `(folder_id, rel_path) -> (expected_sha256, expires_at)`.
type EchoMap = DashMap<(String, String), (Option<String>, Instant)>;

/// Client-layer echo suppression set keyed by `(folder_id, rel_path)`.
/// Tracks the content hash written by remote sync operations so the OS watcher
/// drops self-inflicted filesystem events instead of re-uploading them.
#[derive(Debug, Default, Clone)]
pub struct EchoSuppressor {
    entries: std::sync::Arc<EchoMap>,
    ttl: Duration,
}

impl EchoSuppressor {
    /// Creates an echo suppressor with the default 30-second TTL.
    pub fn new() -> Self {
        Self {
            entries: std::sync::Arc::new(DashMap::new()),
            ttl: DEFAULT_ECHO_TTL,
        }
    }

    /// Creates an echo suppressor with a custom entry lifetime (useful for tests).
    pub fn with_ttl(ttl: Duration) -> Self {
        Self {
            entries: std::sync::Arc::new(DashMap::new()),
            ttl,
        }
    }

    /// Registers an expected local state (`Some(sha256)` for writes, `None` for deletes).
    pub fn record(&self, folder_id: &str, rel_path: &str, hash: Option<String>) {
        self.entries.insert(
            (folder_id.to_string(), rel_path.to_string()),
            (hash, Instant::now() + self.ttl),
        );
    }

    /// Returns `true` and consumes the matching suppression record if a watcher event
    /// matches the hash produced by a recent remote apply.
    pub fn check_and_consume(
        &self,
        folder_id: &str,
        rel_path: &str,
        current_hash: Option<&str>,
    ) -> bool {
        let key = (folder_id.to_string(), rel_path.to_string());
        let now = Instant::now();
        let should_consume = match self.entries.get(&key) {
            Some(entry) => {
                let (expected, expires_at) = entry.value();
                if *expires_at <= now {
                    false
                } else {
                    expected.as_deref() == current_hash
                }
            }
            None => return false,
        };

        if should_consume {
            self.entries.remove(&key);
            true
        } else {
            // Prune expired entry if encountered
            self.entries.remove_if(&key, |_, (_, exp)| *exp <= now);
            false
        }
    }
}

/// Outcome of applying a remote preconditioned mutation to a local folder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// Local file already matched `new_hash`.
    NoOp,
    /// Precondition matched `base_hash` and content was atomically applied.
    Applied,
    /// File was deleted cleanly after matching `base_hash`.
    Deleted,
    /// Conflict resolved by keeping local content (`DestWins` or newer local mtime).
    ConflictKeptLocal,
    /// Conflict resolved by overwriting with remote content (`SourceWins` or newer remote mtime).
    ConflictAppliedRemote,
    /// Conflict preserved in a `.conflict-<origin>-<ts>` sibling file (headless-safe `ManualPrompt`).
    ConflictPreserved { sibling_path: PathBuf },
}

/// Source of verified content for a remote mutation write: an in-memory slice or a
/// staged file on disk. Using a file keeps large chunked downloads out of RAM.
enum PayloadSource<'a> {
    Bytes(&'a [u8]),
    File(&'a Path),
}

impl PayloadSource<'_> {
    fn hash(&self) -> Result<String, SyncerError> {
        match self {
            PayloadSource::Bytes(bytes) => Ok(sha256_bytes(bytes)),
            PayloadSource::File(path) => sha256_file(path),
        }
    }

    fn stage_into(&self, stage_path: &Path) -> Result<(), SyncerError> {
        match self {
            PayloadSource::Bytes(bytes) => fs::write(stage_path, bytes)?,
            PayloadSource::File(path) => {
                let src = File::open(path)?;
                let mut dst = File::create(stage_path)?;
                std::io::copy(
                    &mut BufReader::with_capacity(64 * 1024, src),
                    &mut BufWriter::with_capacity(64 * 1024, &mut dst),
                )?;
                dst.flush()?;
            }
        }
        Ok(())
    }
}

/// Applies a preconditioned `MutationEnvelope` safely using atomic stage-and-rename
/// and registers the resulting hash in `echo` to suppress watcher loops.
///
/// For content writes (`envelope.new_hash.is_some()`), `payload_bytes` must be provided
/// and its SHA-256 must match `envelope.new_hash`.
pub fn apply_mutation(
    local_root: &Path,
    envelope: &MutationEnvelope,
    payload_bytes: Option<&[u8]>,
    strategy: &ConflictStrategy,
    echo: &EchoSuppressor,
) -> Result<ApplyOutcome, SyncerError> {
    apply_mutation_inner(
        local_root,
        envelope,
        payload_bytes.map(PayloadSource::Bytes),
        strategy,
        echo,
    )
}

/// File-backed variant of [`apply_mutation`] for large chunked downloads.
/// `payload_path` must point to a staged file whose SHA-256 matches `envelope.new_hash`.
pub fn apply_mutation_from_file(
    local_root: &Path,
    envelope: &MutationEnvelope,
    payload_path: Option<&Path>,
    strategy: &ConflictStrategy,
    echo: &EchoSuppressor,
) -> Result<ApplyOutcome, SyncerError> {
    apply_mutation_inner(
        local_root,
        envelope,
        payload_path.map(PayloadSource::File),
        strategy,
        echo,
    )
}

fn apply_mutation_inner(
    local_root: &Path,
    envelope: &MutationEnvelope,
    payload: Option<PayloadSource<'_>>,
    strategy: &ConflictStrategy,
    echo: &EchoSuppressor,
) -> Result<ApplyOutcome, SyncerError> {
    let rel_path = normalize_rel_path(&envelope.rel_path)
        .map_err(|e| SyncerError::ValidationError(format!("Unsafe mutation path: {e}")))?;
    let target = local_root.join(&rel_path);

    let current_hash = if target.exists() && target.is_file() {
        Some(sha256_file(&target)?)
    } else {
        None
    };

    // 1. Already converged -> no-op
    if current_hash == envelope.new_hash {
        return Ok(ApplyOutcome::NoOp);
    }

    // 2. Precondition matches -> safe fast-forward
    if current_hash == envelope.base_hash {
        return match envelope.new_hash.as_deref() {
            Some(expected_hash) => {
                let payload = payload.ok_or_else(|| {
                    SyncerError::ValidationError(format!(
                        "Missing payload bytes for mutation {rel_path}"
                    ))
                })?;
                atomic_stage_and_rename(
                    local_root,
                    &envelope.folder_id,
                    &rel_path,
                    &target,
                    payload,
                    expected_hash,
                    echo,
                )?;
                Ok(ApplyOutcome::Applied)
            }
            None => {
                remove_with_echo(&envelope.folder_id, &rel_path, &target, echo)?;
                Ok(ApplyOutcome::Deleted)
            }
        };
    }

    // 3. Conflict detected: current_local_hash != base_hash && current_local_hash != new_hash
    let local_mtime = fs::metadata(&target)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);

    match strategy {
        ConflictStrategy::DestWins => Ok(ApplyOutcome::ConflictKeptLocal),
        ConflictStrategy::SourceWins => {
            apply_conflict_remote(local_root, envelope, &rel_path, &target, payload, echo)
        }
        ConflictStrategy::NewerWins => {
            if envelope.modified_time >= local_mtime {
                apply_conflict_remote(local_root, envelope, &rel_path, &target, payload, echo)
            } else {
                Ok(ApplyOutcome::ConflictKeptLocal)
            }
        }
        ConflictStrategy::ManualPrompt => {
            let sibling_name = conflict_sibling_path(
                &rel_path,
                &envelope.origin_node_id,
                current_timestamp_secs(),
            );
            let sibling_abs = local_root.join(&sibling_name);
            if let Some(expected_hash) = envelope.new_hash.as_deref() {
                let payload = payload.ok_or_else(|| {
                    SyncerError::ValidationError(format!(
                        "Missing payload bytes for conflict sibling {sibling_name}"
                    ))
                })?;
                atomic_stage_and_rename(
                    local_root,
                    &envelope.folder_id,
                    &sibling_name,
                    &sibling_abs,
                    payload,
                    expected_hash,
                    echo,
                )?;
            } else if target.exists() {
                // Remote deleted while local modified: keep local and record a marker?
                // Keep local intact without destructive removal.
                return Ok(ApplyOutcome::ConflictKeptLocal);
            }
            Ok(ApplyOutcome::ConflictPreserved {
                sibling_path: PathBuf::from(sibling_name),
            })
        }
    }
}

/// Handles the conflict case when the remote mutation overwrites the local file.
fn apply_conflict_remote(
    local_root: &Path,
    envelope: &MutationEnvelope,
    rel_path: &str,
    target: &Path,
    payload: Option<PayloadSource<'_>>,
    echo: &EchoSuppressor,
) -> Result<ApplyOutcome, SyncerError> {
    match envelope.new_hash.as_deref() {
        Some(expected_hash) => {
            let payload = payload.ok_or_else(|| {
                SyncerError::ValidationError(format!(
                    "Missing payload bytes for conflict overwrite {rel_path}"
                ))
            })?;
            atomic_stage_and_rename(
                local_root,
                &envelope.folder_id,
                rel_path,
                target,
                payload,
                expected_hash,
                echo,
            )?;
            Ok(ApplyOutcome::ConflictAppliedRemote)
        }
        None => {
            remove_with_echo(&envelope.folder_id, rel_path, target, echo)?;
            Ok(ApplyOutcome::ConflictAppliedRemote)
        }
    }
}

/// Stages content into a temp file, verifies its SHA-256, records echo suppression,
/// and atomically renames into place.
fn atomic_stage_and_rename(
    local_root: &Path,
    folder_id: &str,
    rel_path: &str,
    target: &Path,
    payload: PayloadSource<'_>,
    expected_hash: &str,
    echo: &EchoSuppressor,
) -> Result<(), SyncerError> {
    let actual_hash = payload.hash()?;
    if actual_hash != expected_hash {
        return Err(SyncerError::HashError(format!(
            "Integrity check failed for {rel_path}: expected {expected_hash}, got {actual_hash}"
        )));
    }

    let tmp_dir = local_root.join(STATE_DIR_NAME).join("tmp");
    fs::create_dir_all(&tmp_dir)?;
    let seq = STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
    let stage_path = tmp_dir.join(format!("{}-{seq}.part", std::process::id()));

    let staged = (|| -> Result<(), SyncerError> {
        payload.stage_into(&stage_path)?;
        let staged_hash = sha256_file(&stage_path)?;
        if staged_hash != expected_hash {
            return Err(SyncerError::HashError(format!(
                "Staged integrity check failed for {rel_path}: expected {expected_hash}, got {staged_hash}"
            )));
        }
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        // Register suppression BEFORE rename so the watcher sees the entry immediately.
        echo.record(folder_id, rel_path, Some(expected_hash.to_string()));
        fs::rename(&stage_path, target)?;
        Ok(())
    })();
    if staged.is_err() {
        let _ = fs::remove_file(&stage_path);
    }
    staged
}

/// Records a deletion in the echo suppressor and removes the target file if it exists.
fn remove_with_echo(
    folder_id: &str,
    rel_path: &str,
    target: &Path,
    echo: &EchoSuppressor,
) -> Result<(), SyncerError> {
    echo.record(folder_id, rel_path, None);
    if target.exists() {
        fs::remove_file(target)?;
    }
    Ok(())
}

/// Builds a headless-safe conflict sibling path: `<rel_path>.conflict-<node8>-<timestamp>`.
pub fn conflict_sibling_path(rel_path: &str, origin_node_id: &str, timestamp: u64) -> String {
    let prefix: String = origin_node_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(8)
        .collect();
    let short_origin = if prefix.is_empty() { "peer" } else { &prefix };
    format!("{rel_path}.conflict-{short_origin}-{timestamp}")
}

/// Returns the current Unix timestamp in seconds (or `0` if the clock precedes the epoch).
fn current_timestamp_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn make_env(
        rel_path: &str,
        base_hash: Option<String>,
        new_hash: Option<String>,
        modified_time: u64,
    ) -> MutationEnvelope {
        MutationEnvelope {
            folder_id: "folder-1".into(),
            op_id: "op-1".into(),
            rel_path: rel_path.into(),
            origin_node_id: "abcdef1234567890".into(),
            base_hash,
            new_hash: new_hash.clone(),
            rev: 1,
            size: 0,
            modified_time,
            payload_ref: new_hash,
        }
    }

    #[test]
    fn fast_forward_write_noop_and_echo_suppression() {
        let dir = tempdir().unwrap();
        let echo = EchoSuppressor::new();
        let content = b"hello world";
        let hash = sha256_bytes(content);

        let env = make_env("docs/a.txt", None, Some(hash.clone()), 100);
        let outcome = apply_mutation(
            dir.path(),
            &env,
            Some(content),
            &ConflictStrategy::NewerWins,
            &echo,
        )
        .unwrap();
        assert_eq!(outcome, ApplyOutcome::Applied);
        assert_eq!(fs::read(dir.path().join("docs/a.txt")).unwrap(), content);
        // Echo suppressor consumes matching event once
        assert!(echo.check_and_consume("folder-1", "docs/a.txt", Some(&hash)));
        assert!(!echo.check_and_consume("folder-1", "docs/a.txt", Some(&hash)));

        // Re-applying same envelope is a no-op
        let outcome2 = apply_mutation(
            dir.path(),
            &env,
            Some(content),
            &ConflictStrategy::NewerWins,
            &echo,
        )
        .unwrap();
        assert_eq!(outcome2, ApplyOutcome::NoOp);
    }

    #[test]
    fn precondition_mismatch_preserves_conflict_sibling_headlessly() {
        let dir = tempdir().unwrap();
        let echo = EchoSuppressor::new();
        let target = dir.path().join("note.txt");
        fs::write(&target, b"local edit").unwrap();

        let remote_bytes = b"remote edit";
        let remote_hash = sha256_bytes(remote_bytes);
        let env = make_env(
            "note.txt",
            Some(sha256_bytes(b"stale base")),
            Some(remote_hash.clone()),
            9999999999,
        );

        let outcome = apply_mutation(
            dir.path(),
            &env,
            Some(remote_bytes),
            &ConflictStrategy::ManualPrompt,
            &echo,
        )
        .unwrap();

        match outcome {
            ApplyOutcome::ConflictPreserved { sibling_path } => {
                assert!(
                    sibling_path
                        .to_string_lossy()
                        .contains(".conflict-abcdef12-")
                );
                assert_eq!(fs::read(&target).unwrap(), b"local edit");
                assert_eq!(
                    fs::read(dir.path().join(sibling_path)).unwrap(),
                    remote_bytes
                );
            }
            other => panic!("expected ConflictPreserved, got {other:?}"),
        }
    }

    #[test]
    fn file_backed_apply_uses_bounded_streaming_and_preserves_hash_check() {
        let dir = tempdir().unwrap();
        let echo = EchoSuppressor::new();
        let staged = dir.path().join("staged.bin");
        let content = vec![0x5Au8; 2 * 1024 * 1024 + 77];
        fs::write(&staged, &content).unwrap();
        let hash = sha256_bytes(&content);
        let env = make_env("big/blob.bin", None, Some(hash.clone()), 100);

        let outcome = apply_mutation_from_file(
            dir.path(),
            &env,
            Some(&staged),
            &ConflictStrategy::NewerWins,
            &echo,
        )
        .unwrap();
        assert_eq!(outcome, ApplyOutcome::Applied);
        assert_eq!(fs::read(dir.path().join("big/blob.bin")).unwrap(), content);
        assert!(echo.check_and_consume("folder-1", "big/blob.bin", Some(&hash)));
    }

    #[test]
    fn rejects_hash_mismatch_and_path_traversal() {
        let dir = tempdir().unwrap();
        let echo = EchoSuppressor::new();
        let env = make_env("bad.txt", None, Some("deadbeef".into()), 10);
        let err = apply_mutation(
            dir.path(),
            &env,
            Some(b"wrong bytes"),
            &ConflictStrategy::SourceWins,
            &echo,
        )
        .unwrap_err();
        assert!(matches!(err, SyncerError::HashError(_)));

        let escape_env = make_env("../escape.txt", None, Some(sha256_bytes(b"x")), 10);
        let err2 = apply_mutation(
            dir.path(),
            &escape_env,
            Some(b"x"),
            &ConflictStrategy::SourceWins,
            &echo,
        )
        .unwrap_err();
        assert!(matches!(err2, SyncerError::ValidationError(_)));
    }
}
