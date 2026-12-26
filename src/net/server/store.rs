//! Durable broker storage and content-addressed blob management for the relay server.
//!
//! Persists pinned node identities (TOFU), folder memberships and directional ACLs, bounded
//! per-folder revision op-logs, latest manifests, single-use invite tokens, and pending pairing
//! requests in `sled`, while keeping short-lived session tokens, discoverability windows, and
//! live client channels in memory. Also stores and verifies SHA-256-addressed file blobs on disk.

use crate::error::SyncerError;
use crate::protocol::wire::{
    DEFAULT_INVITE_TTL_SECS, DEFAULT_OP_LOG_CAPACITY, DEFAULT_PENDING_TTL_SECS,
    DEFAULT_SESSION_TTL_SECS, FolderAcl, FolderSummary, MAX_BLOB_SIZE, ManifestConflict,
    ManifestEntry, MutationEnvelope, PeerInfo, PendingPairNotice, ProtocolErrorCode, ReconcilePlan,
    WireFrame, format_invite_token, normalize_rel_path,
};
use crate::protocol::{decode_rkyv, encode_rkyv};
use crate::sync::hash::sha256_bytes;
use dashmap::DashMap;
use rand_core::{OsRng, RngCore};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::fs;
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
}

impl BrokerStore {
    /// Opens (or creates) the durable `sled` database and blob directory under `state_dir`.
    pub fn open(state_dir: &Path) -> Result<Self, SyncerError> {
        let db_dir = state_dir.join("broker_db");
        let blob_dir = state_dir.join("blobs");
        fs::create_dir_all(&db_dir).map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        fs::create_dir_all(&blob_dir).map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        let db = sled::open(&db_dir).map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        Ok(Self {
            db,
            blob_dir,
            op_log_capacity: DEFAULT_OP_LOG_CAPACITY,
            sessions: DashMap::new(),
            discoverable: DashMap::new(),
            online: DashMap::new(),
        })
    }

    /// Opens an ephemeral in-memory broker store (used in unit tests).
    pub fn open_temporary(blob_dir: PathBuf) -> Result<Self, SyncerError> {
        fs::create_dir_all(&blob_dir).map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        let db = sled::Config::new()
            .temporary(true)
            .open()
            .map_err(|e| SyncerError::DatabaseError(e.to_string()))?;
        Ok(Self {
            db,
            blob_dir,
            op_log_capacity: DEFAULT_OP_LOG_CAPACITY,
            sessions: DashMap::new(),
            discoverable: DashMap::new(),
            online: DashMap::new(),
        })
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
        if !is_valid_sha256_hex(expected_hash) {
            return Err(SyncerError::ValidationError("Invalid SHA-256 hash".into()));
        }
        if bytes.len() > MAX_BLOB_SIZE {
            return Err(SyncerError::ValidationError(
                "Blob exceeds maximum size".into(),
            ));
        }
        let actual = sha256_bytes(bytes);
        if actual != expected_hash {
            return Err(SyncerError::HashError(format!(
                "Blob hash mismatch: expected {expected_hash}, got {actual}"
            )));
        }

        let target = self.blob_dir.join(expected_hash);
        if target.exists() {
            return Ok(());
        }
        let seq = BLOB_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp = self
            .blob_dir
            .join(format!(".{expected_hash}.{}.{seq}.tmp", std::process::id()));
        fs::write(&tmp, bytes)?;
        if let Err(e) = fs::rename(&tmp, &target) {
            let _ = fs::remove_file(&tmp);
            return Err(SyncerError::Io(e));
        }
        Ok(())
    }

    /// Reads a stored blob by its validated 64-char SHA-256 hex digest.
    pub fn read_blob(&self, hash: &str) -> Result<Option<Vec<u8>>, SyncerError> {
        if !is_valid_sha256_hex(hash) {
            return Err(SyncerError::ValidationError("Invalid SHA-256 hash".into()));
        }
        let target = self.blob_dir.join(hash);
        if !target.exists() {
            return Ok(None);
        }
        Ok(Some(fs::read(target)?))
    }

    /// Returns `true` if `hash` is a valid SHA-256 hex string and exists in the blob store.
    pub fn has_blob(&self, hash: &str) -> bool {
        is_valid_sha256_hex(hash) && self.blob_dir.join(hash).exists()
    }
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
}
