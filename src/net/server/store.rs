//! Durable broker storage and content-addressed blob management for the relay server.
//!
//! Persists pinned node identities (TOFU), folder memberships and directional ACLs, bounded
//! per-folder revision op-logs, latest manifests, single-use invite tokens, and pending pairing
//! requests in `sled`, while keeping short-lived session tokens, discoverability windows, and
//! live client channels in memory. Also stores and verifies SHA-256-addressed file blobs on disk.

use crate::error::SyncerError;
use crate::protocol::wire::{
    BLOB_CHUNK_SIZE, ChunkManifest, ChunkUploadStatus, DEFAULT_INVITE_TTL_SECS,
    DEFAULT_OP_LOG_CAPACITY, DEFAULT_PENDING_TTL_SECS, DEFAULT_SESSION_TTL_SECS, FolderAcl,
    FolderSummary, MAX_BLOB_CHUNKS, MAX_BLOB_SIZE, ManifestConflict, ManifestEntry,
    MutationEnvelope, PeerInfo, PendingPairNotice, ProtocolErrorCode, ReconcilePlan, WireFrame,
    format_invite_token, normalize_rel_path,
};
use crate::protocol::{decode_rkyv, encode_rkyv};
use crate::sync::hash::{chunk_hash, format_sha256_digest, sha256_bytes};
use dashmap::DashMap;
use rand_core::{OsRng, RngCore};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use sha2::Digest;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;

const NODES_TREE: &str = "nodes";
const FOLDERS_TREE: &str = "folders";
const OP_LOG_TREE: &str = "op_log";
const MANIFESTS_TREE: &str = "manifests";
const INVITES_TREE: &str = "invites";
const PENDING_TREE: &str = "pending";

static BLOB_SEQ: AtomicU64 = AtomicU64::new(0);
/// Last Unix second at which stale pending uploads were swept (throttles HTTP-triggered GC).
static LAST_PENDING_GC: AtomicU64 = AtomicU64::new(0);

const PENDING_DIR_NAME: &str = ".pending";
const MANIFEST_FILE_NAME: &str = "manifest.json";
/// Pending uploads older than this are discarded on startup / manifest creation.
const PENDING_UPLOAD_TTL_SECS: u64 = DEFAULT_SESSION_TTL_SECS;
/// Minimum interval between HTTP-triggered stale pending upload sweeps.
const PENDING_GC_INTERVAL_SECS: u64 = 60;
/// Maximum number of published blob manifests cached for single-chunk reads.
const MANIFEST_CACHE_LIMIT: usize = 128;

/// A node's membership entry, directional ACL, and offline catch-up flag inside a folder.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct MemberRecord {
    pub node_id: String,
    pub acl: FolderAcl,
    pub needs_sync: bool,
}

/// Durable state for a shared folder, including members and retained op-log bounds.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct FolderRecord {
    pub folder_id: String,
    pub members: Vec<MemberRecord>,
    pub latest_rev: u64,
    pub oldest_rev: u64,
}

/// Single-use, time-bounded invite token record for Mode A pairing.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct InviteRecord {
    pub token: String,
    pub folder_id: String,
    pub creator_node_id: String,
    pub acl: FolderAcl,
    pub expires_at: u64,
}

/// Queued targeted pairing request waiting for target approval (Mode B pairing).
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct PendingPairRecord {
    pub req_id: String,
    pub from_node_id: String,
    pub target_node_id: String,
    pub folder_id: String,
    pub acl: FolderAcl,
    pub expires_at: u64,
}

/// Latest file manifest entry stored on the server along with the node that last wrote it.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct ServerManifestEntry {
    pub entry: ManifestEntry,
    pub origin_node_id: String,
}

/// Result of appending a mutation to a folder's durable op-log.
pub struct AppliedMutation {
    pub envelope: MutationEnvelope,
    pub targets: Vec<(String, FolderAcl)>,
}

/// Durable broker store backing node identities, folder memberships, ACLs,
/// invites, pending pairing requests, bounded op-logs, manifests, sessions,
/// and content-addressed blob storage.
pub struct BrokerStore {
    db: sled::Db,
    blob_dir: PathBuf,
    op_log_capacity: usize,
    /// `session_token -> (node_id, expires_at)`
    sessions: DashMap<String, (String, u64)>,
    /// `node_id -> expires_at`
    discoverable: DashMap<String, u64>,
    /// Currently connected outbound streams: `node_id -> sender`
    online: DashMap<String, mpsc::Sender<WireFrame>>,
    /// Bounded cache of deterministic manifests for published blobs (avoids repeated full-file scans).
    published_manifests: DashMap<String, ChunkManifest>,
}

impl BrokerStore {
    /// Opens (or creates) the durable `sled` database and blob directory under `state_dir`.
    pub fn open(state_dir: &Path) -> Result<Self, SyncerError> {
        let db_dir = state_dir.join("broker_db");
        let blob_dir = state_dir.join("blobs");
        fs::create_dir_all(&db_dir).map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        fs::create_dir_all(&blob_dir).map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        let db = sled::open(&db_dir).map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        let store = Self {
            db,
            blob_dir,
            op_log_capacity: DEFAULT_OP_LOG_CAPACITY,
            sessions: DashMap::new(),
            discoverable: DashMap::new(),
            online: DashMap::new(),
            published_manifests: DashMap::new(),
        };
        store.cleanup_stale_pending_uploads(PENDING_UPLOAD_TTL_SECS)?;
        Ok(store)
    }

    /// Opens an ephemeral in-memory broker store (used in unit tests).
    pub fn open_temporary(blob_dir: PathBuf) -> Result<Self, SyncerError> {
        fs::create_dir_all(&blob_dir).map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        let db = sled::Config::new()
            .temporary(true)
            .open()
            .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        let store = Self {
            db,
            blob_dir,
            op_log_capacity: DEFAULT_OP_LOG_CAPACITY,
            sessions: DashMap::new(),
            discoverable: DashMap::new(),
            online: DashMap::new(),
            published_manifests: DashMap::new(),
        };
        store.cleanup_stale_pending_uploads(PENDING_UPLOAD_TTL_SECS)?;
        Ok(store)
    }

    /// Overrides how many recent mutations each folder keeps in its op-log ring buffer.
    pub fn set_op_log_capacity(&mut self, capacity: usize) {
        self.op_log_capacity = capacity.max(1);
    }

    // --- Node identity pinning (TOFU) & sessions ---

    /// Verifies and pins a node's Ed25519 verifying key on first connection.
    /// Rejects connections presenting a different key for an existing `node_id`.
    pub fn pin_or_verify_node(
        &self,
        node_id: &str,
        verifying_key: &[u8; 32],
    ) -> Result<(), (ProtocolErrorCode, String)> {
        let tree = self
            .db
            .open_tree(NODES_TREE)
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;

        match tree
            .get(node_id.as_bytes())
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?
        {
            Some(existing) => {
                if existing.as_ref() != verifying_key.as_slice() {
                    return Err((
                        ProtocolErrorCode::KeyMismatch,
                        "Presented public key does not match pinned key for NodeID".into(),
                    ));
                }
            }
            None => {
                tree.insert(node_id.as_bytes(), verifying_key.as_slice())
                    .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
            }
        }
        Ok(())
    }

    /// Mints and stores a short-lived session token bound to `node_id`.
    pub fn create_session(&self, node_id: &str) -> (String, u64) {
        let token = random_hex::<32>();
        let expires_at = now_secs() + DEFAULT_SESSION_TTL_SECS;
        self.sessions
            .insert(token.clone(), (node_id.to_string(), expires_at));
        (token, expires_at)
    }

    /// Validates a bearer session token for out-of-band HTTP blob transfers.
    pub fn validate_session(&self, token: &str) -> Option<String> {
        let now = now_secs();
        let entry = self.sessions.get(token)?;
        let (node_id, expires_at) = entry.value();
        if *expires_at <= now {
            drop(entry);
            self.sessions.remove(token);
            return None;
        }
        Some(node_id.clone())
    }

    /// Associates a live outbound frame channel with an authenticated `node_id`.
    pub fn register_online(&self, node_id: &str, tx: mpsc::Sender<WireFrame>) {
        self.online.insert(node_id.to_string(), tx);
    }

    /// Removes a node's live channel only if it still matches the disconnecting connection.
    pub fn unregister_online(&self, node_id: &str, tx: &mpsc::Sender<WireFrame>) {
        // Only remove if the registered sender is still this connection's sender
        self.online
            .remove_if(node_id, |_, current| current.same_channel(tx));
    }

    /// Attempts a non-blocking send to a connected peer; returns `false` if offline or full.
    pub fn send_to_node(&self, node_id: &str, frame: WireFrame) -> bool {
        let Some(sender) = self.online.get(node_id) else {
            return false;
        };
        sender.try_send(frame).is_ok()
    }

    /// Returns `true` if `node_id` currently has an active outbound protocol stream.
    pub fn is_online(&self, node_id: &str) -> bool {
        self.online.contains_key(node_id)
    }

    // --- Discoverability ---

    /// Marks `node_id` discoverable for targeted pairing requests for up to `ttl_secs` (capped at 1 hour).
    pub fn set_discoverable(&self, node_id: &str, ttl_secs: u64) -> u64 {
        let bounded = ttl_secs.clamp(1, 3600);
        let expires_at = now_secs() + bounded;
        self.discoverable.insert(node_id.to_string(), expires_at);
        expires_at
    }

    /// Checks whether `node_id`'s discoverability window is currently active, pruning expired entries.
    pub fn is_discoverable(&self, node_id: &str) -> bool {
        let now = now_secs();
        match self.discoverable.get(node_id) {
            Some(exp) if *exp > now => true,
            Some(_) => {
                self.discoverable.remove(node_id);
                false
            }
            None => false,
        }
    }

    // --- Folders & Membership ---

    /// Loads a `FolderRecord` by ID from the durable `folders` tree.
    fn load_folder(
        &self,
        folder_id: &str,
    ) -> Result<Option<FolderRecord>, (ProtocolErrorCode, String)> {
        let tree = self
            .db
            .open_tree(FOLDERS_TREE)
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
        let Some(raw) = tree
            .get(folder_id.as_bytes())
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?
        else {
            return Ok(None);
        };
        decode_rkyv::<FolderRecord>(&raw)
            .map(Some)
            .map_err(|e| (ProtocolErrorCode::Internal, e))
    }

    /// Persists an updated `FolderRecord` into the durable `folders` tree.
    fn save_folder(&self, folder: &FolderRecord) -> Result<(), (ProtocolErrorCode, String)> {
        let tree = self
            .db
            .open_tree(FOLDERS_TREE)
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
        let bytes = encode_rkyv(folder).map_err(|e| (ProtocolErrorCode::Internal, e))?;
        tree.insert(folder.folder_id.as_bytes(), bytes.as_ref())
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
        Ok(())
    }

    /// Projects a folder's member list into wire `PeerInfo` entries with live online status.
    fn peer_infos(&self, folder: &FolderRecord) -> Vec<PeerInfo> {
        folder
            .members
            .iter()
            .map(|m| PeerInfo {
                node_id: m.node_id.clone(),
                acl: m.acl,
                online: self.is_online(&m.node_id),
            })
            .collect()
    }

    /// Lists summaries for every folder that `node_id` currently belongs to (sent in `AuthOk`).
    pub fn active_folders_for(&self, node_id: &str) -> Vec<FolderSummary> {
        let Ok(tree) = self.db.open_tree(FOLDERS_TREE) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for item in tree.iter().flatten() {
            let Ok(folder) = decode_rkyv::<FolderRecord>(&item.1) else {
                continue;
            };
            if let Some(member) = folder.members.iter().find(|m| m.node_id == node_id) {
                out.push(FolderSummary {
                    folder_id: folder.folder_id.clone(),
                    acl: member.acl,
                    latest_rev: folder.latest_rev,
                    needs_sync: member.needs_sync,
                    peers: self.peer_infos(&folder),
                });
            }
        }
        out
    }

    /// Returns `true` if two nodes already share at least one folder (used for scoped pairing).
    fn shares_folder(&self, a: &str, b: &str) -> bool {
        let Ok(tree) = self.db.open_tree(FOLDERS_TREE) else {
            return false;
        };
        for item in tree.iter().flatten() {
            let Ok(folder) = decode_rkyv::<FolderRecord>(&item.1) else {
                continue;
            };
            let has_a = folder.members.iter().any(|m| m.node_id == a);
            let has_b = folder.members.iter().any(|m| m.node_id == b);
            if has_a && has_b {
                return true;
            }
        }
        false
    }

    /// Adds or updates a node's membership and ACL inside a folder, marking `needs_sync` if history exists.
    fn add_member_to_folder(
        &self,
        folder_id: &str,
        node_id: &str,
        acl: FolderAcl,
    ) -> Result<(FolderRecord, Vec<PeerInfo>), (ProtocolErrorCode, String)> {
        let mut folder = self.load_folder(folder_id)?.ok_or_else(|| {
            (
                ProtocolErrorCode::NotFound,
                format!("Unknown folder {folder_id}"),
            )
        })?;
        if let Some(existing) = folder.members.iter_mut().find(|m| m.node_id == node_id) {
            existing.acl = acl;
            existing.needs_sync = folder.latest_rev > 0;
        } else {
            folder.members.push(MemberRecord {
                node_id: node_id.to_string(),
                acl,
                needs_sync: folder.latest_rev > 0,
            });
        }
        self.save_folder(&folder)?;
        let peers = self.peer_infos(&folder);
        Ok((folder, peers))
    }

    /// Removes `node_id` from `folder_id` and returns the remaining member `NodeID`s to notify.
    pub fn unpair_member(
        &self,
        folder_id: &str,
        node_id: &str,
    ) -> Result<Vec<String>, (ProtocolErrorCode, String)> {
        let mut folder = self.load_folder(folder_id)?.ok_or_else(|| {
            (
                ProtocolErrorCode::NotFound,
                format!("Unknown folder {folder_id}"),
            )
        })?;
        let before = folder.members.len();
        folder.members.retain(|m| m.node_id != node_id);
        if folder.members.len() == before {
            return Err((
                ProtocolErrorCode::Unauthorized,
                "Node is not a member of this folder".into(),
            ));
        }
        let remaining: Vec<String> = folder.members.iter().map(|m| m.node_id.clone()).collect();
        self.save_folder(&folder)?;
        Ok(remaining)
    }

    // --- Mode A: Invite Token Pairing ---

    /// Mints a new `FolderID` and single-use `F5-XXXX-XXXX` invite token, adding the creator as `ReadWrite`.
    pub fn create_invite(
        &self,
        creator_node_id: &str,
        joiner_acl: FolderAcl,
        ttl_secs: u64,
    ) -> Result<InviteRecord, (ProtocolErrorCode, String)> {
        let folder_id = random_hex::<16>();
        let mut token_bytes = [0u8; 8];
        OsRng.fill_bytes(&mut token_bytes);
        let token = format_invite_token(&token_bytes);
        let ttl = if ttl_secs == 0 {
            DEFAULT_INVITE_TTL_SECS
        } else {
            ttl_secs.min(86_400)
        };
        let expires_at = now_secs() + ttl;

        let folder = FolderRecord {
            folder_id: folder_id.clone(),
            members: vec![MemberRecord {
                node_id: creator_node_id.to_string(),
                acl: FolderAcl::ReadWrite,
                needs_sync: false,
            }],
            latest_rev: 0,
            oldest_rev: 1,
        };
        self.save_folder(&folder)?;

        let record = InviteRecord {
            token: token.clone(),
            folder_id,
            creator_node_id: creator_node_id.to_string(),
            acl: joiner_acl,
            expires_at,
        };
        let tree = self
            .db
            .open_tree(INVITES_TREE)
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
        let bytes = encode_rkyv(&record).map_err(|e| (ProtocolErrorCode::Internal, e))?;
        tree.insert(token.as_bytes(), bytes.as_ref())
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;

        Ok(record)
    }

    /// Atomically consumes a valid, unexpired invite token and adds the joiner to its folder.
    pub fn redeem_invite(
        &self,
        joiner_node_id: &str,
        token: &str,
    ) -> Result<(InviteRecord, Vec<PeerInfo>), (ProtocolErrorCode, String)> {
        let normalized = token.trim().to_ascii_uppercase();
        let tree = self
            .db
            .open_tree(INVITES_TREE)
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
        // Single-use atomic removal
        let Some(raw) = tree
            .remove(normalized.as_bytes())
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?
        else {
            return Err((
                ProtocolErrorCode::InvalidToken,
                "Invite token not found or already redeemed".into(),
            ));
        };
        let invite =
            decode_rkyv::<InviteRecord>(&raw).map_err(|e| (ProtocolErrorCode::Internal, e))?;
        if invite.expires_at <= now_secs() {
            return Err((
                ProtocolErrorCode::Expired,
                "Invite token has expired".into(),
            ));
        }

        let (_, peers) =
            self.add_member_to_folder(&invite.folder_id, joiner_node_id, invite.acl)?;
        Ok((invite, peers))
    }

    // --- Mode B: Scoped Pending Queue Pairing ---

    /// Validates scoped discovery and queues a pending pairing request for `target_node_id`.
    pub fn create_pair_request(
        &self,
        from_node_id: &str,
        target_node_id: &str,
        folder_id: &str,
        acl: FolderAcl,
        ttl_secs: u64,
    ) -> Result<PendingPairRecord, (ProtocolErrorCode, String)> {
        let folder = self.load_folder(folder_id)?.ok_or_else(|| {
            (
                ProtocolErrorCode::NotFound,
                format!("Unknown folder {folder_id}"),
            )
        })?;
        if !folder.members.iter().any(|m| m.node_id == from_node_id) {
            return Err((
                ProtocolErrorCode::Unauthorized,
                "Caller is not a member of the requested folder".into(),
            ));
        }

        // Scoped discovery enforcement: target must be discoverable or already share a folder.
        if !self.is_discoverable(target_node_id)
            && !self.shares_folder(from_node_id, target_node_id)
        {
            return Err((
                ProtocolErrorCode::Unauthorized,
                "Target node is not discoverable and shares no folder with caller".into(),
            ));
        }

        let ttl = if ttl_secs == 0 {
            DEFAULT_PENDING_TTL_SECS
        } else {
            ttl_secs.min(7 * 86_400)
        };
        let record = PendingPairRecord {
            req_id: random_hex::<8>(),
            from_node_id: from_node_id.to_string(),
            target_node_id: target_node_id.to_string(),
            folder_id: folder_id.to_string(),
            acl,
            expires_at: now_secs() + ttl,
        };
        let tree = self
            .db
            .open_tree(PENDING_TREE)
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
        let bytes = encode_rkyv(&record).map_err(|e| (ProtocolErrorCode::Internal, e))?;
        tree.insert(record.req_id.as_bytes(), bytes.as_ref())
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
        Ok(record)
    }

    /// Returns all unexpired pending pairing requests addressed to `target_node_id`.
    pub fn list_pending_for(&self, target_node_id: &str) -> Vec<PendingPairNotice> {
        let Ok(tree) = self.db.open_tree(PENDING_TREE) else {
            return Vec::new();
        };
        let now = now_secs();
        let mut out = Vec::new();
        let mut expired = Vec::new();
        for item in tree.iter().flatten() {
            let Ok(rec) = decode_rkyv::<PendingPairRecord>(&item.1) else {
                continue;
            };
            if rec.expires_at <= now {
                expired.push(item.0);
                continue;
            }
            if rec.target_node_id == target_node_id {
                out.push(PendingPairNotice {
                    req_id: rec.req_id,
                    from_node_id: rec.from_node_id,
                    folder_id: rec.folder_id,
                    acl: rec.acl,
                    expires_at: rec.expires_at,
                });
            }
        }
        for key in expired {
            let _ = tree.remove(key);
        }
        out
    }

    /// Approves a pending pairing request on behalf of the target node and binds its membership.
    pub fn approve_pair(
        &self,
        approver_node_id: &str,
        req_id: &str,
    ) -> Result<(PendingPairRecord, Vec<PeerInfo>), (ProtocolErrorCode, String)> {
        let tree = self
            .db
            .open_tree(PENDING_TREE)
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
        let Some(raw) = tree
            .get(req_id.as_bytes())
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?
        else {
            return Err((
                ProtocolErrorCode::NotFound,
                format!("Pending pair request {req_id} not found"),
            ));
        };
        let rec =
            decode_rkyv::<PendingPairRecord>(&raw).map_err(|e| (ProtocolErrorCode::Internal, e))?;
        if rec.target_node_id != approver_node_id {
            return Err((
                ProtocolErrorCode::Unauthorized,
                "Only the target node may approve this pairing request".into(),
            ));
        }
        let _ = tree.remove(req_id.as_bytes());
        if rec.expires_at <= now_secs() {
            return Err((
                ProtocolErrorCode::Expired,
                "Pairing request has expired".into(),
            ));
        }
        let (_, peers) = self.add_member_to_folder(&rec.folder_id, approver_node_id, rec.acl)?;
        Ok((rec, peers))
    }

    /// Rejects and deletes a pending pairing request owned by `node_id`.
    pub fn reject_pair(
        &self,
        node_id: &str,
        req_id: &str,
    ) -> Result<PendingPairRecord, (ProtocolErrorCode, String)> {
        let tree = self
            .db
            .open_tree(PENDING_TREE)
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
        let Some(raw) = tree
            .get(req_id.as_bytes())
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?
        else {
            return Err((
                ProtocolErrorCode::NotFound,
                format!("Pending pair request {req_id} not found"),
            ));
        };
        let rec =
            decode_rkyv::<PendingPairRecord>(&raw).map_err(|e| (ProtocolErrorCode::Internal, e))?;
        if rec.target_node_id != node_id {
            return Err((
                ProtocolErrorCode::Unauthorized,
                "Only the target node may reject this pairing request".into(),
            ));
        }
        let _ = tree.remove(req_id.as_bytes());
        Ok(rec)
    }

    // --- Mutations, Bounded Op-Log & Catch-Up ---

    /// Validates ACL and blob availability, assigns the next revision, appends to the bounded op-log,
    /// updates the server manifest, and returns online peer targets for fan-out.
    pub fn record_mutation(
        &self,
        sender_node_id: &str,
        mut envelope: MutationEnvelope,
    ) -> Result<AppliedMutation, (ProtocolErrorCode, String)> {
        let rel_path = normalize_rel_path(&envelope.rel_path)
            .map_err(|e| (ProtocolErrorCode::InvalidPath, e))?;

        let mut folder = self.load_folder(&envelope.folder_id)?.ok_or_else(|| {
            (
                ProtocolErrorCode::NotFound,
                format!("Unknown folder {}", envelope.folder_id),
            )
        })?;

        let member = folder
            .members
            .iter()
            .find(|m| m.node_id == sender_node_id)
            .ok_or_else(|| {
                (
                    ProtocolErrorCode::Unauthorized,
                    "Node is not a member of this folder".into(),
                )
            })?;
        if !member.acl.can_write() {
            return Err((
                ProtocolErrorCode::Unauthorized,
                "Read-only members cannot submit mutations".into(),
            ));
        }

        // If a content hash references a blob, ensure blob exists on the server.
        if let Some(ref payload_hash) = envelope.payload_ref
            && !self.has_blob(payload_hash)
        {
            return Err((
                ProtocolErrorCode::BlobMissing,
                format!("Referenced blob {payload_hash} has not been uploaded"),
            ));
        }

        // Stamp canonical identity & monotonic revision.
        folder.latest_rev += 1;
        let rev = folder.latest_rev;
        if folder.oldest_rev == 0 {
            folder.oldest_rev = 1;
        }
        let oldest_allowed = rev.saturating_sub(self.op_log_capacity as u64 - 1).max(1);
        let op_tree = self
            .db
            .open_tree(OP_LOG_TREE)
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;

        // Evict ops that fall outside the bounded ring buffer window.
        if oldest_allowed > folder.oldest_rev {
            for evicted in folder.oldest_rev..oldest_allowed {
                let _ = op_tree.remove(op_log_key(&folder.folder_id, evicted));
            }
            folder.oldest_rev = oldest_allowed;
        }

        envelope.rel_path = rel_path.clone();
        envelope.origin_node_id = sender_node_id.to_string();
        envelope.rev = rev;

        let env_bytes = encode_rkyv(&envelope).map_err(|e| (ProtocolErrorCode::Internal, e))?;
        op_tree
            .insert(op_log_key(&folder.folder_id, rev), env_bytes.as_ref())
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;

        // Update server-side latest manifest for future full-tree reconciliation.
        let man_tree = self
            .db
            .open_tree(MANIFESTS_TREE)
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
        let man_key = manifest_key(&folder.folder_id, &rel_path);
        match &envelope.new_hash {
            Some(new_hash) => {
                let record = ServerManifestEntry {
                    entry: ManifestEntry {
                        rel_path,
                        size: envelope.size,
                        sha256: new_hash.clone(),
                        rev,
                        modified_time: envelope.modified_time,
                    },
                    origin_node_id: sender_node_id.to_string(),
                };
                let bytes = encode_rkyv(&record).map_err(|e| (ProtocolErrorCode::Internal, e))?;
                man_tree
                    .insert(man_key, bytes.as_ref())
                    .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
            }
            None => {
                let _ = man_tree.remove(man_key);
            }
        }

        // Determine per-peer fan-out targets (relay-layer echo prevention + WriteOnly ACL).
        let mut targets = Vec::new();
        for m in &mut folder.members {
            if m.node_id == sender_node_id || !m.acl.can_read() {
                continue;
            }
            if self.is_online(&m.node_id) {
                targets.push((m.node_id.clone(), m.acl));
            } else {
                m.needs_sync = true;
            }
        }

        self.save_folder(&folder)?;

        Ok(AppliedMutation { envelope, targets })
    }

    /// Updates a member's durable `needs_sync` catch-up flag for `folder_id`.
    pub fn mark_peer_needs_sync(&self, folder_id: &str, node_id: &str, needs_sync: bool) {
        let Ok(Some(mut folder)) = self.load_folder(folder_id) else {
            return;
        };
        if let Some(m) = folder.members.iter_mut().find(|m| m.node_id == node_id)
            && m.needs_sync != needs_sync
        {
            m.needs_sync = needs_sync;
            let _ = self.save_folder(&folder);
        }
    }

    /// Evaluates a `Resume(folder_id, last_seen_rev)` request.
    /// Returns either `MissedOps` (within ring buffer) or `RequireManifestReconcile`.
    pub fn resume_folder(
        &self,
        node_id: &str,
        folder_id: &str,
        last_seen_rev: u64,
    ) -> Result<WireFrame, (ProtocolErrorCode, String)> {
        let folder = self.load_folder(folder_id)?.ok_or_else(|| {
            (
                ProtocolErrorCode::NotFound,
                format!("Unknown folder {folder_id}"),
            )
        })?;
        let member = folder
            .members
            .iter()
            .find(|m| m.node_id == node_id)
            .ok_or_else(|| {
                (
                    ProtocolErrorCode::Unauthorized,
                    "Node is not a member of this folder".into(),
                )
            })?;

        if !member.acl.can_read() {
            self.mark_peer_needs_sync(folder_id, node_id, false);
            return Ok(WireFrame::MissedOps {
                folder_id: folder_id.to_string(),
                ops: Vec::new(),
                latest_rev: folder.latest_rev,
            });
        }

        // Initial pairing with existing server content or evicted op-log -> full reconciliation.
        if folder.latest_rev > 0
            && (last_seen_rev == 0 || last_seen_rev.saturating_add(1) < folder.oldest_rev)
        {
            return Ok(WireFrame::RequireManifestReconcile {
                folder_id: folder_id.to_string(),
                latest_rev: folder.latest_rev,
            });
        }

        let op_tree = self
            .db
            .open_tree(OP_LOG_TREE)
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
        let mut ops = Vec::new();
        for rev in (last_seen_rev + 1)..=folder.latest_rev {
            if let Ok(Some(raw)) = op_tree.get(op_log_key(folder_id, rev))
                && let Ok(env) = decode_rkyv::<MutationEnvelope>(&raw)
            {
                // Relay-layer echo suppression
                if env.origin_node_id != node_id {
                    ops.push(env);
                }
            }
        }
        self.mark_peer_needs_sync(folder_id, node_id, false);

        Ok(WireFrame::MissedOps {
            folder_id: folder_id.to_string(),
            ops,
            latest_rev: folder.latest_rev,
        })
    }

    /// Computes a deterministic `ReconcilePlan` by comparing a client's submitted manifest
    /// against the server's latest folder manifest.
    pub fn build_reconcile_plan(
        &self,
        node_id: &str,
        folder_id: &str,
        client_entries: Vec<ManifestEntry>,
    ) -> Result<ReconcilePlan, (ProtocolErrorCode, String)> {
        let folder = self.load_folder(folder_id)?.ok_or_else(|| {
            (
                ProtocolErrorCode::NotFound,
                format!("Unknown folder {folder_id}"),
            )
        })?;
        let member = folder
            .members
            .iter()
            .find(|m| m.node_id == node_id)
            .ok_or_else(|| {
                (
                    ProtocolErrorCode::Unauthorized,
                    "Node is not a member of this folder".into(),
                )
            })?;
        let acl = member.acl;

        let man_tree = self
            .db
            .open_tree(MANIFESTS_TREE)
            .map_err(|e| (ProtocolErrorCode::Internal, e.to_string()))?;
        let prefix = format!("{folder_id}:");
        let mut server_map: HashMap<String, ServerManifestEntry> = HashMap::new();
        for item in man_tree.scan_prefix(prefix.as_bytes()).flatten() {
            if let Ok(rec) = decode_rkyv::<ServerManifestEntry>(&item.1) {
                server_map.insert(rec.entry.rel_path.clone(), rec);
            }
        }

        let mut seen_paths = HashSet::new();
        let mut pull_list = Vec::new();
        let mut push_list = Vec::new();
        let mut conflicts = Vec::new();

        for local in client_entries {
            let Ok(norm) = normalize_rel_path(&local.rel_path) else {
                continue;
            };
            seen_paths.insert(norm.clone());
            match server_map.get(&norm) {
                Some(remote) if remote.entry.sha256 == local.sha256 => {
                    // Already identical
                }
                Some(remote) => {
                    conflicts.push(ManifestConflict {
                        rel_path: norm,
                        local,
                        remote: remote.entry.clone(),
                        origin_node_id: remote.origin_node_id.clone(),
                    });
                }
                None if acl.can_write() => {
                    push_list.push(norm);
                }
                None => {}
            }
        }

        if acl.can_read() {
            for (rel_path, remote) in server_map {
                if !seen_paths.contains(&rel_path) {
                    pull_list.push(remote.entry);
                }
            }
        }

        pull_list.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
        push_list.sort();
        conflicts.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));

        self.mark_peer_needs_sync(folder_id, node_id, false);

        Ok(ReconcilePlan {
            folder_id: folder_id.to_string(),
            latest_rev: folder.latest_rev,
            pull_list,
            push_list,
            conflicts,
        })
    }

    // --- Content-Addressed Blob Store ---

    /// Verifies SHA-256 and atomically stores content-addressed blob bytes on disk.
    pub fn store_blob(&self, expected_hash: &str, bytes: &[u8]) -> Result<(), SyncerError> {
        let safe_hash = canonical_sha256_hex(expected_hash)?;
        if bytes.len() > MAX_BLOB_SIZE {
            return Err(SyncerError::ValidationError(
                "Blob exceeds maximum size".into(),
            ));
        }
        let actual = sha256_bytes(bytes);
        if actual != safe_hash {
            return Err(SyncerError::HashError(format!(
                "Blob hash mismatch: expected {safe_hash}, got {actual}"
            )));
        }

        let target = self.blob_dir.join(&safe_hash);
        if target.exists() {
            return Ok(());
        }
        let seq = BLOB_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp = self
            .blob_dir
            .join(format!(".{safe_hash}.{}.{seq}.tmp", std::process::id()));
        fs::write(&tmp, bytes)?;
        if let Err(e) = fs::rename(&tmp, &target) {
            let _ = fs::remove_file(&tmp);
            return Err(SyncerError::Io(e));
        }
        Ok(())
    }

    /// Reads a stored blob by its validated 64-char SHA-256 hex digest.
    pub fn read_blob(&self, hash: &str) -> Result<Option<Vec<u8>>, SyncerError> {
        let safe_hash = canonical_sha256_hex(hash)?;
        let target = self.blob_dir.join(safe_hash);
        if !target.exists() {
            return Ok(None);
        }
        Ok(Some(fs::read(target)?))
    }

    /// Returns `true` if `hash` is a valid SHA-256 hex string and exists in the blob store.
    pub fn has_blob(&self, hash: &str) -> bool {
        canonical_sha256_hex(hash)
            .map(|safe_hash| self.blob_dir.join(safe_hash).exists())
            .unwrap_or(false)
    }

    /// Returns the path and byte length of a published blob, or `None` if absent.
    pub fn blob_path(&self, hash: &str) -> Result<Option<(PathBuf, u64)>, SyncerError> {
        let safe_hash = canonical_sha256_hex(hash)?;
        let target = self.blob_dir.join(safe_hash);
        match fs::metadata(&target) {
            Ok(meta) if meta.is_file() => Ok(Some((target, meta.len()))),
            Ok(_) => Ok(None),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(SyncerError::Io(e)),
        }
    }

    /// Atomically records (or confirms an identical) chunk manifest for a resumable upload.
    /// Returns `ConflictError` if a different manifest is already pending for the same hash.
    pub fn save_chunk_manifest(
        &self,
        hash: &str,
        manifest: &ChunkManifest,
    ) -> Result<(), SyncerError> {
        let safe_hash = canonical_sha256_hex(hash)?;
        validate_chunk_manifest(&safe_hash, manifest)?;
        self.maybe_gc_pending_uploads()?;
        if self.has_blob(&safe_hash) {
            return Ok(());
        }
        let path = self.manifest_path(&safe_hash)?;
        if let Some(existing) = self.load_pending_manifest(&safe_hash)? {
            if &existing != manifest {
                return Err(SyncerError::ConflictError(format!(
                    "Conflicting pending manifest for blob {safe_hash}"
                )));
            }
            return Ok(());
        }
        let body = serde_json::to_vec(manifest)
            .map_err(|e| SyncerError::ValidationError(format!("Invalid manifest JSON: {e}")))?;
        atomic_write(&self.blob_dir, &path, &body)
    }

    /// Returns the chunk manifest for a pending or published blob, or `None` if unknown.
    pub fn chunk_manifest(&self, hash: &str) -> Result<Option<ChunkManifest>, SyncerError> {
        let safe_hash = canonical_sha256_hex(hash)?;
        if let Some((path, size)) = self.blob_path(&safe_hash)? {
            if let Some(manifest) = self.published_manifests.get(&safe_hash) {
                return Ok(Some(manifest.clone()));
            }
            let manifest = manifest_from_blob(&path, &safe_hash, size)?;
            self.cache_published_manifest(&safe_hash, manifest.clone());
            return Ok(Some(manifest));
        }
        self.load_pending_manifest(&safe_hash)
    }

    /// Returns upload status, including the set of already-received chunk indices for resume.
    pub fn chunk_upload_status(
        &self,
        hash: &str,
    ) -> Result<Option<ChunkUploadStatus>, SyncerError> {
        let safe_hash = canonical_sha256_hex(hash)?;
        if self.has_blob(&safe_hash) {
            return Ok(Some(ChunkUploadStatus {
                complete: true,
                manifest: None,
                received: Vec::new(),
            }));
        }
        let Some(manifest) = self.load_pending_manifest(&safe_hash)? else {
            return Ok(None);
        };
        let dir = self.pending_dir(&safe_hash)?;
        let mut received = Vec::new();
        if let Ok(entries) = fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                if let Some(index) = name
                    .strip_prefix("chunk-")
                    .and_then(|s| s.parse::<usize>().ok())
                    && index < manifest.chunk_hashes.len()
                    && entry.path().is_file()
                {
                    received.push(index);
                }
            }
        }
        received.sort_unstable();
        Ok(Some(ChunkUploadStatus {
            complete: false,
            manifest: Some(manifest),
            received,
        }))
    }

    /// Validates and atomically stores one fixed-size chunk of a pending upload.
    /// Re-uploading an identical chunk is a no-op (idempotent/resumable).
    pub fn store_chunk(&self, hash: &str, index: usize, bytes: &[u8]) -> Result<(), SyncerError> {
        let safe_hash = canonical_sha256_hex(hash)?;
        let manifest = self
            .chunk_manifest(&safe_hash)?
            .ok_or_else(|| SyncerError::ValidationError("Missing chunk manifest".into()))?;
        let safe_index = resolve_manifest_chunk_index(&manifest, index)?;
        let expected_len = manifest.expected_chunk_len(safe_index).ok_or_else(|| {
            SyncerError::ValidationError(format!("Chunk index {safe_index} out of range"))
        })?;
        if bytes.len() != expected_len {
            return Err(SyncerError::ValidationError(format!(
                "Chunk {safe_index} length mismatch: expected {expected_len}, got {}",
                bytes.len()
            )));
        }
        let expected_hash = &manifest.chunk_hashes[safe_index];
        let actual_hash = chunk_hash(&safe_hash, safe_index, bytes);
        if actual_hash != *expected_hash {
            return Err(SyncerError::HashError(format!(
                "Chunk {safe_index} hash mismatch: expected {expected_hash}, got {actual_hash}"
            )));
        }

        if self.has_blob(&safe_hash) {
            return Ok(());
        }
        let path = self.chunk_path(&safe_hash, safe_index)?;
        if path.exists() {
            // Verify the already-staged chunk; repair it atomically if it was corrupted.
            match fs::read(&path) {
                Ok(staged) if chunk_hash(&safe_hash, safe_index, &staged) == *expected_hash => {
                    return Ok(());
                }
                _ => {}
            }
        }
        atomic_write(&self.blob_dir, &path, bytes)
    }

    /// Reads and verifies a single chunk from a published or pending blob.
    pub fn read_chunk(&self, hash: &str, index: usize) -> Result<Option<Vec<u8>>, SyncerError> {
        let safe_hash = canonical_sha256_hex(hash)?;
        let manifest = self.chunk_manifest(&safe_hash)?.ok_or_else(|| {
            SyncerError::ValidationError("Blob and chunk manifest not found".into())
        })?;
        let safe_index = resolve_manifest_chunk_index(&manifest, index)?;
        let expected_len = manifest.expected_chunk_len(safe_index).ok_or_else(|| {
            SyncerError::ValidationError(format!("Chunk index {safe_index} out of range"))
        })?;
        let expected_hash = &manifest.chunk_hashes[safe_index];

        let bytes = if let Some((path, _)) = self.blob_path(&safe_hash)? {
            use std::io::Seek;
            let mut file = File::open(path)?;
            file.seek(std::io::SeekFrom::Start(
                (safe_index as u64).saturating_mul(manifest.chunk_size as u64),
            ))?;
            let mut buf = vec![0u8; expected_len];
            file.read_exact(&mut buf)?;
            buf
        } else {
            let path = self.chunk_path(&safe_hash, safe_index)?;
            match fs::read(&path) {
                Ok(bytes) => bytes,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(SyncerError::Io(e)),
            }
        };

        let actual_hash = chunk_hash(&safe_hash, safe_index, &bytes);
        if actual_hash != *expected_hash {
            return Err(SyncerError::HashError(format!(
                "Chunk {safe_index} integrity check failed: expected {expected_hash}, got {actual_hash}"
            )));
        }
        Ok(Some(bytes))
    }

    /// Streams all verified chunks into a temporary file, checks the whole-file SHA-256
    /// identity, and atomically publishes the blob. Cleans up the pending upload on success.
    pub fn complete_chunked_blob(&self, hash: &str) -> Result<(), SyncerError> {
        let safe_hash = canonical_sha256_hex(hash)?;
        if self.has_blob(&safe_hash) {
            return Ok(());
        }
        let manifest = self
            .load_pending_manifest(&safe_hash)?
            .ok_or_else(|| SyncerError::ValidationError("Missing chunk manifest".into()))?;
        for index in 0..manifest.chunk_hashes.len() {
            if !self.chunk_path(&safe_hash, index)?.exists() {
                return Err(SyncerError::ConflictError(format!(
                    "Chunked upload for {safe_hash} is missing chunk {index}"
                )));
            }
        }

        let seq = BLOB_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp = self.blob_dir.join(format!(
            ".{safe_hash}.{}.{seq}.assemble.tmp",
            std::process::id()
        ));
        let result = (|| -> Result<(), SyncerError> {
            let mut out = std::io::BufWriter::with_capacity(64 * 1024, File::create(&tmp)?);
            let mut hasher = sha2::Sha256::new();
            let mut read_buf = [0u8; 64 * 1024];
            for index in 0..manifest.chunk_hashes.len() {
                let mut reader = BufReader::with_capacity(
                    64 * 1024,
                    File::open(self.chunk_path(&safe_hash, index)?)?,
                );
                loop {
                    let n = reader.read(&mut read_buf)?;
                    if n == 0 {
                        break;
                    }
                    hasher.update(&read_buf[..n]);
                    out.write_all(&read_buf[..n])?;
                }
            }
            out.flush()?;
            drop(out);
            let actual = format_sha256_digest(hasher.finalize());
            if actual != safe_hash {
                return Err(SyncerError::HashError(format!(
                    "Assembled blob hash mismatch: expected {safe_hash}, got {actual}"
                )));
            }
            fs::rename(&tmp, self.blob_dir.join(&safe_hash))?;
            self.cache_published_manifest(&safe_hash, manifest.clone());
            let _ = fs::remove_dir_all(self.pending_dir(&safe_hash)?);
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        result
    }

    /// Removes pending upload directories whose manifest is older than `max_age_secs`.
    /// Returns the number of abandoned uploads discarded.
    pub fn cleanup_stale_pending_uploads(&self, max_age_secs: u64) -> Result<usize, SyncerError> {
        let dir = self.blob_dir.join(PENDING_DIR_NAME);
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(SyncerError::Io(e)),
        };
        let now = now_secs();
        let mut removed = 0;
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(hash) = name.to_str() else { continue };
            if !is_valid_sha256_hex(hash) || !entry.path().is_dir() {
                continue;
            }
            let age = fs::metadata(entry.path().join(MANIFEST_FILE_NAME))
                .or_else(|_| fs::metadata(entry.path()))
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs())
                .unwrap_or(now);
            if now.saturating_sub(age) > max_age_secs && fs::remove_dir_all(entry.path()).is_ok() {
                removed += 1;
            }
        }
        Ok(removed)
    }

    /// Runs a throttled sweep of abandoned pending uploads when new manifests arrive.
    fn maybe_gc_pending_uploads(&self) -> Result<(), SyncerError> {
        let now = now_secs();
        let last = LAST_PENDING_GC.load(Ordering::Relaxed);
        if now.saturating_sub(last) >= PENDING_GC_INTERVAL_SECS
            && LAST_PENDING_GC
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            self.cleanup_stale_pending_uploads(PENDING_UPLOAD_TTL_SECS)?;
        }
        Ok(())
    }

    /// Stores a published blob's manifest in the bounded in-memory cache.
    fn cache_published_manifest(&self, hash: &str, manifest: ChunkManifest) {
        if self.published_manifests.len() >= MANIFEST_CACHE_LIMIT {
            self.published_manifests.clear();
        }
        self.published_manifests.insert(hash.to_string(), manifest);
    }

    fn pending_dir(&self, hash: &str) -> Result<PathBuf, SyncerError> {
        let safe_hash = canonical_sha256_hex(hash)?;
        Ok(self.blob_dir.join(PENDING_DIR_NAME).join(safe_hash))
    }

    fn manifest_path(&self, hash: &str) -> Result<PathBuf, SyncerError> {
        Ok(self.pending_dir(hash)?.join(MANIFEST_FILE_NAME))
    }

    fn chunk_path(&self, hash: &str, index: usize) -> Result<PathBuf, SyncerError> {
        Ok(self.pending_dir(hash)?.join(format!("chunk-{index:06}")))
    }

    fn load_pending_manifest(&self, hash: &str) -> Result<Option<ChunkManifest>, SyncerError> {
        let safe_hash = canonical_sha256_hex(hash)?;
        let path = self.manifest_path(&safe_hash)?;
        let raw = match fs::read(&path) {
            Ok(raw) => raw,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(SyncerError::Io(e)),
        };
        let manifest: ChunkManifest = serde_json::from_slice(&raw)
            .map_err(|e| SyncerError::ValidationError(format!("Invalid chunk manifest: {e}")))?;
        validate_chunk_manifest(&safe_hash, &manifest)?;
        Ok(Some(manifest))
    }
}

/// Writes `bytes` to `path` (strictly confined inside `base_dir`) via a same-directory
/// temp file and atomic rename.
fn atomic_write(base_dir: &Path, path: &Path, bytes: &[u8]) -> Result<(), SyncerError> {
    if !path.starts_with(base_dir)
        || path
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(SyncerError::ValidationError(
            "Refusing unsafe path for atomic write".into(),
        ));
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let seq = BLOB_SEQ.fetch_add(1, Ordering::Relaxed);
    let name = path
        .file_name()
        .ok_or_else(|| SyncerError::ValidationError("Invalid target path".into()))?
        .to_str()
        .ok_or_else(|| SyncerError::ValidationError("Invalid target filename".into()))?;
    if name.contains('/') || name.contains('\\') || name == "." || name == ".." {
        return Err(SyncerError::ValidationError(
            "Unsafe target filename".into(),
        ));
    }
    let tmp = path.with_file_name(format!(".{name}.{}.{seq}.tmp", std::process::id()));
    let result = (|| -> Result<(), SyncerError> {
        fs::write(&tmp, bytes)?;
        fs::rename(&tmp, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

/// Validates manifest shape, chunk count, chunk size, and per-chunk hash syntax.
fn validate_chunk_manifest(hash: &str, manifest: &ChunkManifest) -> Result<(), SyncerError> {
    if !is_valid_sha256_hex(hash) {
        return Err(SyncerError::ValidationError("Invalid SHA-256 hash".into()));
    }
    if manifest.chunk_size != BLOB_CHUNK_SIZE {
        return Err(SyncerError::ValidationError(format!(
            "Chunk size must be {BLOB_CHUNK_SIZE}"
        )));
    }
    if manifest.size as usize > MAX_BLOB_SIZE {
        return Err(SyncerError::ValidationError(
            "Blob exceeds maximum size".into(),
        ));
    }
    let expected_chunks = if manifest.size == 0 {
        0
    } else {
        ((manifest.size - 1) / BLOB_CHUNK_SIZE as u64 + 1) as usize
    };
    if expected_chunks > MAX_BLOB_CHUNKS || manifest.chunk_hashes.len() != expected_chunks {
        return Err(SyncerError::ValidationError(format!(
            "Manifest must declare {expected_chunks} chunks, got {}",
            manifest.chunk_hashes.len()
        )));
    }
    for (index, chunk_hash_hex) in manifest.chunk_hashes.iter().enumerate() {
        if !is_valid_sha256_hex(chunk_hash_hex) {
            return Err(SyncerError::ValidationError(format!(
                "Invalid SHA-256 hash for chunk {index}"
            )));
        }
        let len = manifest.expected_chunk_len(index).unwrap_or(0);
        if len == 0 || len > BLOB_CHUNK_SIZE {
            return Err(SyncerError::ValidationError(format!(
                "Invalid length for chunk {index}"
            )));
        }
    }
    Ok(())
}

/// Computes the deterministic chunk manifest of a published blob on disk (bounded 1 MiB buffer).
fn manifest_from_blob(path: &Path, hash: &str, size: u64) -> Result<ChunkManifest, SyncerError> {
    let mut file = File::open(path)?;
    let mut chunk_hashes = Vec::new();
    let mut chunk_buf = Vec::with_capacity(BLOB_CHUNK_SIZE);
    let mut read_buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut read_buf)?;
        if n == 0 {
            break;
        }
        let mut slice = &read_buf[..n];
        while !slice.is_empty() {
            let room = BLOB_CHUNK_SIZE - chunk_buf.len();
            let take = room.min(slice.len());
            chunk_buf.extend_from_slice(&slice[..take]);
            slice = &slice[take..];
            if chunk_buf.len() == BLOB_CHUNK_SIZE {
                chunk_hashes.push(chunk_hash(hash, chunk_hashes.len(), &chunk_buf));
                chunk_buf.clear();
            }
        }
    }
    if !chunk_buf.is_empty() {
        chunk_hashes.push(chunk_hash(hash, chunk_hashes.len(), &chunk_buf));
    }
    Ok(ChunkManifest {
        size,
        chunk_size: BLOB_CHUNK_SIZE,
        chunk_hashes,
    })
}

/// Formats a zero-padded op-log key so lexicographic scan order matches numeric revision order.
fn op_log_key(folder_id: &str, rev: u64) -> Vec<u8> {
    format!("{folder_id}:{rev:020}").into_bytes()
}

/// Formats a manifest tree key scoped to a specific folder and relative path.
fn manifest_key(folder_id: &str, rel_path: &str) -> Vec<u8> {
    format!("{folder_id}:{rel_path}").into_bytes()
}

/// Checks that `s` is exactly 64 lowercase hex characters (preventing path traversal in blob lookups).
pub fn is_valid_sha256_hex(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Decodes a canonical 64-character lowercase SHA-256 hex digest into raw bytes and
/// re-encodes it from those bytes so no raw caller-provided string reaches filesystem paths.
fn canonical_sha256_hex(raw: &str) -> Result<String, SyncerError> {
    let bytes = raw.as_bytes();
    if bytes.len() != 64 {
        return Err(SyncerError::ValidationError("Invalid SHA-256 hash".into()));
    }
    let mut digest = [0u8; 32];
    for (i, slot) in digest.iter_mut().enumerate() {
        let hi = decode_lower_hex_nibble(bytes[i * 2])
            .ok_or_else(|| SyncerError::ValidationError("Invalid SHA-256 hash".into()))?;
        let lo = decode_lower_hex_nibble(bytes[i * 2 + 1])
            .ok_or_else(|| SyncerError::ValidationError("Invalid SHA-256 hash".into()))?;
        *slot = (hi << 4) | lo;
    }
    Ok(format_sha256_digest(digest))
}

/// Confirms `index` refers to a real entry in `manifest` and returns the
/// manifest's own slot index instead of forwarding a caller-supplied value.
fn resolve_manifest_chunk_index(
    manifest: &ChunkManifest,
    index: usize,
) -> Result<usize, SyncerError> {
    (0..manifest.chunk_hashes.len())
        .position(|i| i == index)
        .ok_or_else(|| SyncerError::ValidationError(format!("Chunk index {index} out of range")))
}

/// Decodes a single lowercase ASCII hex digit (`0-9`, `a-f`).
fn decode_lower_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

/// Returns the current Unix timestamp in seconds.
pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Generates `N` cryptographically random bytes encoded as lowercase hex.
pub fn random_hex<const N: usize>() -> String {
    let mut bytes = [0u8; N];
    OsRng.fill_bytes(&mut bytes);
    let mut out = String::with_capacity(N * 2);
    for b in bytes {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn tofu_key_pinning_accepts_same_key_and_rejects_mismatch() {
        let dir = tempdir().unwrap();
        let store = BrokerStore::open_temporary(dir.path().join("blobs")).unwrap();
        let key_a = [1u8; 32];
        let key_b = [2u8; 32];

        assert!(store.pin_or_verify_node("node-1", &key_a).is_ok());
        assert!(store.pin_or_verify_node("node-1", &key_a).is_ok());
        let err = store.pin_or_verify_node("node-1", &key_b).unwrap_err();
        assert_eq!(err.0, ProtocolErrorCode::KeyMismatch);
    }

    #[test]
    fn invite_is_single_use_and_grants_acl() {
        let dir = tempdir().unwrap();
        let store = BrokerStore::open_temporary(dir.path().join("blobs")).unwrap();

        let invite = store
            .create_invite("node-a", FolderAcl::ReadOnly, 600)
            .unwrap();
        let (redeemed, peers) = store
            .redeem_invite("node-b", &invite.token.to_lowercase())
            .unwrap();
        assert_eq!(redeemed.folder_id, invite.folder_id);
        assert_eq!(peers.len(), 2);

        let err = store.redeem_invite("node-c", &invite.token).unwrap_err();
        assert_eq!(err.0, ProtocolErrorCode::InvalidToken);
    }

    #[test]
    fn op_log_eviction_triggers_manifest_reconcile() {
        let dir = tempdir().unwrap();
        let mut store = BrokerStore::open_temporary(dir.path().join("blobs")).unwrap();
        store.set_op_log_capacity(2);

        let invite = store
            .create_invite("node-a", FolderAcl::ReadWrite, 600)
            .unwrap();
        store.redeem_invite("node-b", &invite.token).unwrap();

        for i in 1..=4 {
            let env = MutationEnvelope {
                folder_id: invite.folder_id.clone(),
                op_id: format!("op-{i}"),
                rel_path: format!("f{i}.txt"),
                origin_node_id: "node-a".into(),
                base_hash: None,
                new_hash: Some(sha256_bytes(format!("data-{i}").as_bytes())),
                rev: 0,
                size: 6,
                modified_time: 100 + i,
                payload_ref: None,
            };
            store.record_mutation("node-a", env).unwrap();
        }

        // rev 1 is evicted (capacity 2 -> retains rev 3..=4)
        let res = store.resume_folder("node-b", &invite.folder_id, 1).unwrap();
        assert!(matches!(
            res,
            WireFrame::RequireManifestReconcile { latest_rev: 4, .. }
        ));

        // rev 2 is right before oldest_rev=3 -> replays rev 3 and 4
        let res2 = store.resume_folder("node-b", &invite.folder_id, 2).unwrap();
        match res2 {
            WireFrame::MissedOps {
                ops, latest_rev, ..
            } => {
                assert_eq!(latest_rev, 4);
                assert_eq!(ops.len(), 2);
                assert_eq!(ops[0].rev, 3);
                assert_eq!(ops[1].rev, 4);
            }
            other => panic!("expected MissedOps, got {other:?}"),
        }
    }

    fn chunk_manifest_for(data: &[u8]) -> (String, ChunkManifest) {
        let hash = sha256_bytes(data);
        let mut chunk_hashes = Vec::new();
        for (index, chunk) in data.chunks(BLOB_CHUNK_SIZE).enumerate() {
            chunk_hashes.push(chunk_hash(&hash, index, chunk));
        }
        (
            hash,
            ChunkManifest {
                size: data.len() as u64,
                chunk_size: BLOB_CHUNK_SIZE,
                chunk_hashes,
            },
        )
    }

    #[test]
    fn chunked_upload_is_resumable_idempotent_and_verified() {
        let dir = tempdir().unwrap();
        let store = BrokerStore::open_temporary(dir.path().join("blobs")).unwrap();
        let data = vec![0x42u8; BLOB_CHUNK_SIZE + 333];
        let (hash, manifest) = chunk_manifest_for(&data);

        assert!(store.chunk_manifest(&hash).unwrap().is_none());
        assert!(store.chunk_upload_status(&hash).unwrap().is_none());
        store.save_chunk_manifest(&hash, &manifest).unwrap();
        // Idempotent manifest declaration
        store.save_chunk_manifest(&hash, &manifest).unwrap();
        // Conflicting manifest rejected
        let mut other = manifest.clone();
        other.size += 1;
        assert!(matches!(
            store.save_chunk_manifest(&hash, &other),
            Err(SyncerError::ConflictError(_))
        ));

        let status = store.chunk_upload_status(&hash).unwrap().unwrap();
        assert!(!status.complete);
        assert_eq!(status.manifest, Some(manifest.clone()));
        assert!(status.received.is_empty());

        // Wrong length / wrong content rejected
        assert!(matches!(
            store.store_chunk(&hash, 0, &data[..10]),
            Err(SyncerError::ValidationError(_))
        ));
        let mut bad = data[..BLOB_CHUNK_SIZE].to_vec();
        bad[0] ^= 1;
        assert!(matches!(
            store.store_chunk(&hash, 0, &bad),
            Err(SyncerError::HashError(_))
        ));
        assert!(matches!(
            store.store_chunk(&hash, 99, &data[..BLOB_CHUNK_SIZE]),
            Err(SyncerError::ValidationError(_))
        ));

        // Complete before all chunks arrive fails
        assert!(matches!(
            store.complete_chunked_blob(&hash),
            Err(SyncerError::ConflictError(_))
        ));

        // Upload chunk 0 twice (idempotent), then chunk 1
        store
            .store_chunk(&hash, 0, &data[..BLOB_CHUNK_SIZE])
            .unwrap();
        store
            .store_chunk(&hash, 0, &data[..BLOB_CHUNK_SIZE])
            .unwrap();
        assert_eq!(
            store.chunk_upload_status(&hash).unwrap().unwrap().received,
            vec![0]
        );
        assert_eq!(
            store.read_chunk(&hash, 1).unwrap(),
            None,
            "missing chunk returns None"
        );
        store
            .store_chunk(&hash, 1, &data[BLOB_CHUNK_SIZE..])
            .unwrap();

        // Corrupt a staged chunk and verify re-upload repairs it
        fs::write(store.chunk_path(&hash, 1).unwrap(), b"corrupt").unwrap();
        assert!(
            store
                .read_chunk(&hash, 1)
                .unwrap_err()
                .to_string()
                .contains("integrity")
        );
        store
            .store_chunk(&hash, 1, &data[BLOB_CHUNK_SIZE..])
            .unwrap();
        assert_eq!(
            store.read_chunk(&hash, 1).unwrap().unwrap(),
            data[BLOB_CHUNK_SIZE..]
        );

        // Publish atomically after final whole-file verification
        store.complete_chunked_blob(&hash).unwrap();
        assert_eq!(store.read_blob(&hash).unwrap().unwrap(), data);
        assert!(
            store.complete_chunked_blob(&hash).is_ok(),
            "idempotent complete"
        );
        assert!(
            !store.pending_dir(&hash).unwrap().exists(),
            "pending dir cleaned up"
        );
        assert_eq!(store.chunk_manifest(&hash).unwrap(), Some(manifest));
        assert_eq!(
            store.read_chunk(&hash, 0).unwrap().unwrap(),
            data[..BLOB_CHUNK_SIZE]
        );
        assert_eq!(
            store.read_chunk(&hash, 1).unwrap().unwrap(),
            data[BLOB_CHUNK_SIZE..]
        );
        assert!(store.chunk_upload_status(&hash).unwrap().unwrap().complete);
    }

    #[test]
    fn complete_rejects_assembled_hash_mismatch_and_invalid_manifest() {
        let dir = tempdir().unwrap();
        let store = BrokerStore::open_temporary(dir.path().join("blobs")).unwrap();
        let data = b"hello chunks".to_vec();
        let (hash, mut manifest) = chunk_manifest_for(&data);
        manifest.chunk_size = 1024;
        assert!(matches!(
            store.save_chunk_manifest(&hash, &manifest),
            Err(SyncerError::ValidationError(_))
        ));

        let (_, valid) = chunk_manifest_for(&data);
        store.save_chunk_manifest(&hash, &valid).unwrap();
        // The expected chunk hash mismatches -> store_chunk rejects bad bytes.
        assert!(matches!(
            store.store_chunk(&hash, 0, &vec![0xAA; data.len()]),
            Err(SyncerError::HashError(_))
        ));

        // Forge a manifest whose chunk digest is self-consistent but whose bytes do not
        // hash to the declared whole-file identity; final assembly must reject it.
        let forged = b"different content";
        let claimed = sha256_bytes(b"claimed content");
        let forged_manifest = ChunkManifest {
            size: forged.len() as u64,
            chunk_size: BLOB_CHUNK_SIZE,
            chunk_hashes: vec![chunk_hash(&claimed, 0, forged)],
        };
        store
            .save_chunk_manifest(&claimed, &forged_manifest)
            .unwrap();
        store.store_chunk(&claimed, 0, forged).unwrap();
        assert!(matches!(
            store.complete_chunked_blob(&claimed),
            Err(SyncerError::HashError(_))
        ));
        assert!(!store.has_blob(&claimed));
    }

    #[test]
    fn stale_pending_uploads_are_swept() {
        let dir = tempdir().unwrap();
        let store = BrokerStore::open_temporary(dir.path().join("blobs")).unwrap();
        let data = b"abandoned".to_vec();
        let (hash, manifest) = chunk_manifest_for(&data);
        store.save_chunk_manifest(&hash, &manifest).unwrap();
        let manifest_path = store.manifest_path(&hash).unwrap();
        let old = SystemTime::now() - std::time::Duration::from_secs(2 * PENDING_UPLOAD_TTL_SECS);
        fs::File::options()
            .write(true)
            .open(&manifest_path)
            .unwrap()
            .set_modified(old)
            .unwrap();

        assert_eq!(
            store
                .cleanup_stale_pending_uploads(PENDING_UPLOAD_TTL_SECS)
                .unwrap(),
            1
        );
        assert!(store.chunk_manifest(&hash).unwrap().is_none());
        assert!(!store.pending_dir(&hash).unwrap().exists());
    }

    #[test]
    fn canonical_sha256_hex_rejects_invalid_and_round_trips_valid() {
        let valid = sha256_bytes(b"hello");
        assert_eq!(canonical_sha256_hex(&valid).unwrap(), valid);
        assert!(canonical_sha256_hex(&valid.to_ascii_uppercase()).is_err());
        assert!(canonical_sha256_hex("short").is_err());
        assert!(canonical_sha256_hex(&format!("../{}", &valid[3..])).is_err());
    }
}
