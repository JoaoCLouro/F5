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
}

#[derive(Debug, Archive, Serialize, Deserialize)]
pub enum ControlResponse {
    Ok(String),
    Err(String),
}
