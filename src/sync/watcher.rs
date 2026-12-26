use crate::error::SyncerError;
use crate::sync::should_ignore_path;
use notify::{Config, Event, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::Sender;

/// Represents a batch of filesystem events to be processed together.
#[derive(Debug)]
pub struct WatchBatch {
    pub source: String,
    pub destination: String,
    pub paths: Vec<PathBuf>,
    pub ignore_patterns: Vec<String>,
}

/// Handle that manages the background OS watcher thread.
/// Dropping this handle cleans up the underlying OS event subscription.
pub struct DirectoryWatcher {
    _watcher: RecommendedWatcher,
}

impl DirectoryWatcher {
    /// Spawns the native OS watcher on a background thread and returns an event receiver.
    pub fn spawn(
        watch_path: PathBuf,
        ignore_patterns: Vec<String>,
    ) -> Result<(Self, Receiver<Event>), SyncerError> {
        let (tx, rx) = mpsc::channel();
        let root_for_filter = watch_path.clone();

        let event_handler = move |res: Result<Event, notify::Error>| {
            if let Ok(event) = res {
                let should_skip = event
                    .paths
                    .iter()
                    .any(|path| should_ignore_path(path, Some(&root_for_filter), &ignore_patterns));

                if !should_skip {
                    let _ = tx.send(event);
                }
            }
        };

        let mut watcher = RecommendedWatcher::new(event_handler, Config::default())
            .map_err(|e| SyncerError::ValidationError(e.to_string()))?;

        watcher
            .watch(&watch_path, RecursiveMode::Recursive)
            .map_err(|e| SyncerError::ValidationError(e.to_string()))?;

        Ok((Self { _watcher: watcher }, rx))
    }
}

/// Bridges filesystem events from the OS watcher thread to the async runtime.
pub fn bridge_watcher_events(
    rx: Receiver<Event>,
    tx: Sender<WatchBatch>,
    source: String,
    destination: String,
    ignore_patterns: Vec<String>,
    debounce: Duration,
) {
    while let Ok(first) = rx.recv() {
        let mut paths: HashSet<PathBuf> = first.paths.into_iter().collect();

        if !debounce.is_zero() {
            let deadline = Instant::now() + debounce;
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match rx.recv_timeout(remaining) {
                    Ok(ev) => paths.extend(ev.paths),
                    Err(RecvTimeoutError::Timeout) => break,
                    Err(RecvTimeoutError::Disconnected) => return,
                }
            }
        }

        if paths.is_empty() {
            continue;
        }

        let batch = WatchBatch {
            source: source.clone(),
            destination: destination.clone(),
            paths: paths.into_iter().collect(),
            ignore_patterns: ignore_patterns.clone(),
        };
        if tx.blocking_send(batch).is_err() {
            break;
        }
    }
}
