use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug)]
pub enum SyncEvent {
    TriggerScan,
    Stop,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncAction {
    CopySourceToDest(PathBuf),
    CopyDestToSource(PathBuf),
    DeleteSource(PathBuf),
    DeleteDest(PathBuf),
    ManualResolution(PathBuf, PathBuf), // Source path, Destination path
    Conflict(PathBuf, u64, u64),        // Path, source modified time, dest modified time
}

#[derive(Debug, Clone, Hash, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct FileMetaData {
    pub relative_path: String, // PathBuf conversion to string for serialization
    pub size: u64,
    pub modified_time: u64, // SystemTime converted to u64 for serialization
    pub hash: String,
}

#[derive(Debug, Clone, Hash, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct Alteration {
    pub file: String,
    pub line: u16,
    pub content: String,
}

#[derive(Debug, Clone, Hash, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct EventLog {
    pub fmt: FileMetaData,
    pub altered_content: Vec<Alteration>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConflictStrategy {
    #[serde(rename = "newer")]
    NewerWins,
    #[serde(rename = "manual")]
    ManualPrompt,
    #[serde(rename = "source")]
    SourceWins,
    #[serde(rename = "dest")]
    DestWins,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum Action {
    Replace,
    Remove,
    Insert,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct Changes {
    pub line: u16,
    pub content: String,
    pub action: Action,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct RequestAction {
    pub path: String,
    pub actions: Vec<Changes>,
}

#[derive(Debug, Clone, Hash, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct NetInfo {
    pub ip: String,
    pub port: u16,
}

#[derive(Debug, Clone, Hash, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct User {
    pub net: NetInfo,
    pub path: String,
}

#[derive(Debug, Clone, Hash, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct RequestInfo {
    pub hash: String,
    pub event: EventLog,
}

#[derive(Debug, Clone, Hash, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct ClientRegistration {
    pub user_hash: String,
    pub net: NetInfo,
}
