//! Shared wire types and validation helpers for the v2.0.0 peer matchmaking and sync protocol.
//!
//! Defines the framed [`WireFrame`] messages exchanged between client daemons and the broker
//! server, along with shared constants, folder ACLs, mutation envelopes, reconciliation types,
//! invite token formatting, Ed25519 challenge-signing payload construction, and safe relative
//! path normalization.

use crate::protocol::sync::ConflictStrategy;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use std::path::Component;
use tokio_util::codec::LengthDelimitedCodec;

/// Internal state directory name excluded from wire synchronization.
pub const STATE_DIR_NAME: &str = ".syncer_state";

/// Maximum wire frame size for the bidirectional protocol stream (16 MiB).
pub const MAX_WIRE_FRAME_LEN: usize = 16 * 1024 * 1024;

/// Maximum allowed blob upload size (64 MiB).
pub const MAX_BLOB_SIZE: usize = 64 * 1024 * 1024;

/// Fixed size of every non-final chunk in a chunked blob transfer (1 MiB).
pub const BLOB_CHUNK_SIZE: usize = 1024 * 1024;

/// Maximum number of chunks for a maximum-size blob.
pub const MAX_BLOB_CHUNKS: usize = MAX_BLOB_SIZE.div_ceil(BLOB_CHUNK_SIZE);

/// Default bounded per-folder operation log capacity on the relay server.
pub const DEFAULT_OP_LOG_CAPACITY: usize = 1000;

/// Default invite token TTL in seconds (10 minutes).
pub const DEFAULT_INVITE_TTL_SECS: u64 = 600;

/// Default pending pair request TTL in seconds (1 hour).
pub const DEFAULT_PENDING_TTL_SECS: u64 = 3600;

/// Default session token TTL in seconds (24 hours).
pub const DEFAULT_SESSION_TTL_SECS: u64 = 24 * 3600;

/// Default heartbeat interval in seconds.
pub const DEFAULT_HEARTBEAT_INTERVAL_SECS: u64 = 20;

/// Current wire protocol version.
pub const PROTOCOL_VERSION: u16 = 2;

/// Codec shared by client and server on the bidirectional protocol stream.
pub fn wire_codec() -> LengthDelimitedCodec {
    LengthDelimitedCodec::builder()
        .max_frame_length(MAX_WIRE_FRAME_LEN)
        .new_codec()
}

/// Builds the canonical Ed25519 challenge-response signing message:
/// `nonce (32 bytes) || server_timestamp (8 bytes big-endian) || node_id (UTF-8 bytes)`.
pub fn auth_signing_message(nonce: &[u8; 32], server_timestamp: u64, node_id: &str) -> Vec<u8> {
    let mut msg = Vec::with_capacity(32 + 8 + node_id.len());
    msg.extend_from_slice(nonce);
    msg.extend_from_slice(&server_timestamp.to_be_bytes());
    msg.extend_from_slice(node_id.as_bytes());
    msg
}

/// Validates and normalizes a relative wire path to forward slashes.
/// Rejects empty paths, absolute paths, Windows drive prefixes, null bytes,
/// parent traversal (`..`), and internal `.syncer_state` segments.
pub fn normalize_rel_path(raw: &str) -> Result<String, String> {
    if raw.is_empty() {
        return Err("Relative path must not be empty".into());
    }
    if raw.contains('\0') {
        return Err("Relative path must not contain null bytes".into());
    }
    let normalized_slashes = raw.replace('\\', "/");
    if normalized_slashes.starts_with('/') {
        return Err(format!("Wire path must be relative, got '{raw}'"));
    }
    // Reject Windows drive-letter prefixes like "C:/foo" or "C:foo"
    let bytes = normalized_slashes.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return Err(format!("Wire path must not contain drive prefix: '{raw}'"));
    }

    let mut parts = Vec::new();
    for segment in normalized_slashes.split('/') {
        if segment.is_empty() || segment == "." {
            continue;
        }
        if segment == ".." {
            return Err(format!("Wire path must not escape root: '{raw}'"));
        }
        if segment == STATE_DIR_NAME {
            return Err(format!(
                "Wire path must not target internal state directory: '{raw}'"
            ));
        }
        // Double-check against std Path component parsing on host OS
        let mut comps = std::path::Path::new(segment).components();
        match (comps.next(), comps.next()) {
            (Some(Component::Normal(_)), None) => parts.push(segment),
            _ => return Err(format!("Invalid wire path segment '{segment}' in '{raw}'")),
        }
    }

    if parts.is_empty() {
        return Err(format!("Wire path resolves to empty path: '{raw}'"));
    }
    Ok(parts.join("/"))
}

/// Formats a random 8-byte array as an invite token `F5-XXXX-XXXX`.
pub fn format_invite_token(bytes: &[u8; 8]) -> String {
    // Unambiguous uppercase alphanumeric alphabet (no 0/O, 1/I/L)
    const ALPHABET: &[u8] = b"23456789ABCDEFGHJKMNPQRSTUVWXYZ";
    let mut out = String::with_capacity(12);
    out.push_str("F5-");
    for (i, b) in bytes.iter().enumerate() {
        if i == 4 {
            out.push('-');
        }
        out.push(ALPHABET[(*b as usize) % ALPHABET.len()] as char);
    }
    out
}

/// Directional per-member permission for a `(FolderID, NodeID)` pair.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum FolderAcl {
    ReadWrite,
    ReadOnly,
    WriteOnly,
}

impl FolderAcl {
    /// Returns `true` if a member with this ACL is allowed to receive remote updates.
    pub fn can_read(self) -> bool {
        matches!(self, FolderAcl::ReadWrite | FolderAcl::ReadOnly)
    }

    /// Returns `true` if a member with this ACL is allowed to push mutations.
    pub fn can_write(self) -> bool {
        matches!(self, FolderAcl::ReadWrite | FolderAcl::WriteOnly)
    }

    /// Parses a CLI/config ACL string (e.g. `read-write`, `rw`, `ro`, `wo`).
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "read-write" | "readwrite" | "rw" => Ok(FolderAcl::ReadWrite),
            "read-only" | "readonly" | "ro" => Ok(FolderAcl::ReadOnly),
            "write-only" | "writeonly" | "wo" => Ok(FolderAcl::WriteOnly),
            other => Err(format!(
                "Invalid ACL '{other}': expected 'read-write', 'read-only', or 'write-only'"
            )),
        }
    }

    /// Returns the canonical hyphenated name for display and config output.
    pub fn as_str(self) -> &'static str {
        match self {
            FolderAcl::ReadWrite => "read-write",
            FolderAcl::ReadOnly => "read-only",
            FolderAcl::WriteOnly => "write-only",
        }
    }
}

/// Metadata about a folder peer included in `FolderLinked` and `AuthOk`.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct PeerInfo {
    pub node_id: String,
    pub acl: FolderAcl,
    pub online: bool,
}

/// Summary of an active folder subscription returned in `AuthOk`.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct FolderSummary {
    pub folder_id: String,
    pub acl: FolderAcl,
    pub latest_rev: u64,
    pub needs_sync: bool,
    pub peers: Vec<PeerInfo>,
}

/// Summary of a pending targeted pairing request.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct PendingPairNotice {
    pub req_id: String,
    pub from_node_id: String,
    pub folder_id: String,
    pub acl: FolderAcl,
    pub expires_at: u64,
}

/// Preconditioned, content-addressed mutation envelope.
/// `base_hash: None` represents creation of a file not previously present.
/// `new_hash: None` represents deletion of the file.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct MutationEnvelope {
    pub folder_id: String,
    pub op_id: String,
    pub rel_path: String,
    pub origin_node_id: String,
    pub base_hash: Option<String>,
    pub new_hash: Option<String>,
    pub rev: u64,
    pub size: u64,
    pub modified_time: u64,
    pub payload_ref: Option<String>,
}

/// Entry exchanged during full manifest tree reconciliation.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct ManifestEntry {
    pub rel_path: String,
    pub size: u64,
    pub sha256: String,
    pub rev: u64,
    pub modified_time: u64,
}

/// Conflict pair reported in a `ReconcilePlan`.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct ManifestConflict {
    pub rel_path: String,
    pub local: ManifestEntry,
    pub remote: ManifestEntry,
    pub origin_node_id: String,
}

/// Reconciliation plan computed by the server from a client's submitted manifest.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct ReconcilePlan {
    pub folder_id: String,
    pub latest_rev: u64,
    pub pull_list: Vec<ManifestEntry>,
    pub push_list: Vec<String>,
    pub conflicts: Vec<ManifestConflict>,
}

/// Structured protocol error codes returned over the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum ProtocolErrorCode {
    Unauthenticated,
    InvalidHandshake,
    KeyMismatch,
    Unauthorized,
    NotFound,
    InvalidPath,
    InvalidToken,
    Expired,
    BlobMissing,
    BadRequest,
    Internal,
}

/// Describes the fixed-size chunk decomposition of a content-addressed whole-file blob.
///
/// `chunk_hashes[i]` is the domain-separated SHA-256 of chunk `i` (see `sync::hash::chunk_hash`),
/// while the blob's identity remains the SHA-256 of the concatenated chunk bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkManifest {
    pub size: u64,
    pub chunk_size: usize,
    pub chunk_hashes: Vec<String>,
}

impl ChunkManifest {
    /// Returns the exact length of chunk `index`, or `None` if out of range.
    pub fn expected_chunk_len(&self, index: usize) -> Option<usize> {
        if index >= self.chunk_hashes.len() {
            return None;
        }
        let start = (index as u64).saturating_mul(self.chunk_size as u64);
        if start >= self.size {
            return Some(0);
        }
        let remaining = self.size - start;
        Some(remaining.min(self.chunk_size as u64) as usize)
    }
}

/// Status of a resumable chunked blob upload returned by `GET /blobs/{hash}/status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkUploadStatus {
    pub complete: bool,
    pub manifest: Option<ChunkManifest>,
    pub received: Vec<usize>,
}

/// Local folder binding configuration stored strictly on the client.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalFolderState {
    pub folder_id: String,
    pub local_root_path: String,
    pub acl: FolderAcl,
    pub last_seen_rev: u64,
    pub paused: bool,
    pub conflict_strategy: ConflictStrategy,
}

/// Bidirectional wire protocol frames exchanged between client daemons and the broker server.
#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum WireFrame {
    // --- Handshake & Authentication ---
    Hello {
        protocol_version: u16,
        node_id: String,
        verifying_key: [u8; 32],
    },
    Challenge {
        nonce: [u8; 32],
        server_timestamp: u64,
    },
    AuthProof {
        signature: [u8; 64],
    },
    AuthOk {
        session_token: String,
        expires_at: u64,
        active_folders: Vec<FolderSummary>,
    },

    // --- Heartbeat ---
    Ping {
        timestamp: u64,
    },
    Pong {
        timestamp: u64,
    },

    // --- Mode A: Invite Token Pairing ---
    CreateInvite {
        acl: FolderAcl,
        ttl_secs: u64,
    },
    InviteCreated {
        token: String,
        folder_id: String,
        expires_at: u64,
    },
    RedeemInvite {
        token: String,
    },

    // --- Mode B: Scoped Pending Queue Pairing ---
    SetDiscoverable {
        ttl_secs: u64,
    },
    DiscoverableAck {
        expires_at: u64,
    },
    PairRequest {
        target_node_id: String,
        folder_id: String,
        acl: FolderAcl,
        ttl_secs: u64,
    },
    RequestQueued {
        req_id: String,
        expires_at: u64,
    },
    PendingNotice {
        notice: PendingPairNotice,
    },
    ListPending,
    PendingList {
        requests: Vec<PendingPairNotice>,
    },
    ApprovePair {
        req_id: String,
    },
    RejectPair {
        req_id: String,
    },
    PairRejected {
        req_id: String,
    },

    // --- Shared Pairing & Lifecycle Events ---
    FolderLinked {
        folder_id: String,
        acl: FolderAcl,
        peers: Vec<PeerInfo>,
    },
    Unpair {
        folder_id: String,
    },
    FolderUnpaired {
        folder_id: String,
        node_id: String,
    },

    // --- Data Routing & Fan-Out ---
    Mutate {
        envelope: MutationEnvelope,
    },
    ServerAck {
        folder_id: String,
        op_id: String,
        rev: u64,
    },
    ForwardMutate {
        envelope: MutationEnvelope,
    },
    PeerAck {
        folder_id: String,
        op_id: String,
        rev: u64,
    },

    // --- Hybrid Catch-Up & Manifest Reconciliation ---
    Resume {
        folder_id: String,
        last_seen_rev: u64,
    },
    MissedOps {
        folder_id: String,
        ops: Vec<MutationEnvelope>,
        latest_rev: u64,
    },
    RequireManifestReconcile {
        folder_id: String,
        latest_rev: u64,
    },
    SubmitManifest {
        folder_id: String,
        entries: Vec<ManifestEntry>,
    },
    ReconcilePlanReady {
        plan: ReconcilePlan,
    },

    // --- Protocol Errors ---
    Error {
        code: ProtocolErrorCode,
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{decode_rkyv, encode_rkyv};

    #[test]
    fn normalize_rel_path_accepts_safe_paths_and_rejects_traversal() {
        assert_eq!(normalize_rel_path("src/main.rs").unwrap(), "src/main.rs");
        assert_eq!(normalize_rel_path("a\\b\\./c.txt").unwrap(), "a/b/c.txt");
        assert!(normalize_rel_path("").is_err());
        assert!(normalize_rel_path("/etc/passwd").is_err());
        assert!(normalize_rel_path("..\\secret").is_err());
        assert!(normalize_rel_path("foo/../bar").is_err());
        assert!(normalize_rel_path("C:/Windows/System32").is_err());
        assert!(normalize_rel_path(".syncer_state/db").is_err());
        assert!(normalize_rel_path("a\0b.txt").is_err());
    }

    #[test]
    fn format_invite_token_matches_expected_shape() {
        let token = format_invite_token(&[1, 2, 3, 4, 5, 6, 7, 8]);
        assert!(token.starts_with("F5-"));
        assert_eq!(token.len(), 12);
        assert_eq!(token.chars().nth(7), Some('-'));
        assert!(!token.contains('O'));
        assert!(!token.contains('I'));
    }

    #[test]
    fn wire_frame_round_trips_through_rkyv() {
        let frame = WireFrame::Mutate {
            envelope: MutationEnvelope {
                folder_id: "abcd".into(),
                op_id: "op-1".into(),
                rel_path: "docs/readme.md".into(),
                origin_node_id: "node-a".into(),
                base_hash: Some("aaa".into()),
                new_hash: Some("bbb".into()),
                rev: 42,
                size: 128,
                modified_time: 1_700_000_000,
                payload_ref: Some("bbb".into()),
            },
        };
        let encoded = encode_rkyv(&frame).unwrap();
        let decoded: WireFrame = decode_rkyv(&encoded).unwrap();
        match decoded {
            WireFrame::Mutate { envelope } => {
                assert_eq!(envelope.rev, 42);
                assert_eq!(envelope.rel_path, "docs/readme.md");
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }
}
