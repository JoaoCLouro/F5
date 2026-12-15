use crate::daemon::WatchBatch;
use crate::types::SyncerError;
use notify::{Config, Event, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::Sender;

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

        // Build the event handler callback to filter events cross-thread
        let event_handler = move |res: Result<Event, notify::Error>| {
            if let Ok(event) = res {
                // Ignore events touching internal database files or user ignore patterns
                let should_skip = event.paths.iter().any(|path| {
                    let path_str = path.to_string_lossy();
                    path_str.contains(".syncer_state")
                        || ignore_patterns
                            .iter()
                            .any(|pattern| path_str.contains(pattern))
                });

                if !should_skip {
                    let _ = tx.send(event);
                }
            }
        };

        // Instantiate platform-recommended watcher
        let mut watcher = RecommendedWatcher::new(event_handler, Config::default())
            .map_err(|e| SyncerError::ValidationError(e.to_string()))?;

        // 3. Register path for recursive watching
        watcher
            .watch(&watch_path, RecursiveMode::Recursive)
            .map_err(|e| SyncerError::ValidationError(e.to_string()))?;

        Ok((Self { _watcher: watcher }, rx))
    }
}

/// Bridges filesystem events from the OS watcher thread to the async runtime.
pub fn bridge_watcher_events(
    rx: std::sync::mpsc::Receiver<notify::Event>,
    tx: Sender<WatchBatch>,
    source: String,
    destination: String,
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
        };
        if tx.blocking_send(batch).is_err() {
            break;
        }
    }
}
