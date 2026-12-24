use rkyv::{Archive, Deserialize, Serialize};
use tokio_util::codec::LengthDelimitedCodec;

/// Largest frame (one serialized request or response) either side will accept.
/// Shared by the daemon and the CLI so both ends always agree.
pub const MAX_FRAME_LEN: usize = 64 * 1024;

/// The codec both ends of the UDS control socket must use.
pub fn codec() -> LengthDelimitedCodec {
    LengthDelimitedCodec::builder()
        .max_frame_length(MAX_FRAME_LEN)
        .new_codec()
}

/// Wire protocol sent from the CLI to the background daemon over UDS.
#[derive(Debug, Archive, Serialize, Deserialize)]
pub enum ControlRequest {
    Init {
        config_path: String,
        local_config_path: Option<String>,
        node_type: Option<String>,
    },
    Watch {
        source: String,
        destination: String,
        config_path: String,
        debounce_ms: u64,
    },
    Stop {
        source: Option<String>,
        destination: Option<String>,
    },
    /// Mode A: create a single-use invite token for a local directory.
    PairCreate {
        path: String,
        acl: String,
        ttl_secs: u64,
        config_path: String,
    },
    /// Mode A: redeem an invite token and bind its `FolderID` locally.
    PairJoin {
        token: String,
        path: String,
        config_path: String,
    },
    /// Mode B: list queued pairing requests addressed to this node.
    PairPending,
    /// Mode B: approve a pending pairing request and bind its `FolderID` locally.
    PairApprove {
        req_id: String,
        path: String,
        config_path: String,
    },
    /// Mode B: reject a pending pairing request.
    PairReject {
        req_id: String,
    },
    /// Mode B: send a targeted pairing request to a discoverable peer `NodeID`.
    PairRequest {
        target_node_id: String,
        folder_id: String,
        acl: String,
        ttl_secs: u64,
    },
    /// Temporarily mark this node discoverable for targeted pairing.
    Discover {
        ttl_secs: u64,
    },
    /// Suspend sync for a single `FolderID` without disconnecting.
    PauseFolder {
        folder_id: String,
    },
    /// Resume sync for a paused `FolderID` and request missed ops.
    ResumeFolder {
        folder_id: String,
    },
    /// Remove a local `FolderID` binding and revoke server membership.
    Unpair {
        folder_id: String,
    },
    /// Inspect daemon role, watchers, `NodeID`, broker connection, and folders.
    Status,
}

#[derive(Debug, Archive, Serialize, Deserialize)]
pub enum ControlResponse {
    Ok(String),
    Err(String),
}
