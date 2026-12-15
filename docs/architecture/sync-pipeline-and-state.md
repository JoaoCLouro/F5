# Sync Pipeline & State Storage

`f5` currently contains two synchronization workflows under [src/sync/](../../src/sync/mod.rs):
1. **The active event-driven watch pipeline** (used by `daemon::pipeline` on `f5 watch`).
2. **The local batch reconciliation engine** in `sync::reconcile` (unit-tested, currently unwired from `daemon`).

## 1. Event-Driven Watch Pipeline

```
OS inotify/FSEvents (DirectoryWatcher)
   │  filters `.syncer_state` + TOML `ignore_patterns` relative to watch root
   ▼
bridge_watcher_events (std::sync::mpsc -> debounce window -> WatchBatch)
   │
   ▼
daemon::pipeline::process_watch_batch
   ├─ acquires per-(source, destination) `sync_lock`
   ├─ opens/reuses cached sled DB (`<source>/.syncer_state`)
   ├─ expands directory paths (`WalkDir`, skipping ignored paths)
   └─ for each file:
        1. `sync::diff::build_file_delta` -> Option<(RequestAction, Option<PendingSnapshot>)>
        2. `sync::transport::send_to_destination` (local copy/delete OR HTTP POST)
        3. `sync::store::commit_snapshot` (only after delivery succeeds)
```

### Important Behaviors & Constraints

- **Relative-path ignore matching ([src/sync/mod.rs](../../src/sync/mod.rs)):** `should_ignore_path(path, root, ignore_patterns)` always ignores any path containing `.syncer_state`, then strips `root` before checking `ignore_patterns`. Stripping `root` prevents patterns like `.tmp` from matching ancestor directories (such as `/tmp/.tmpXXXXXX` in tests).
- **Commit-after-delivery ordering ([src/daemon/pipeline.rs](../../src/daemon/pipeline.rs)):** `build_file_delta` returns a `PendingSnapshot` in memory without committing the new content/hash to `sled`, so if `send_to_destination` fails, the next batch still sees the unsynced change.
  - *Exception:* When a file's `size` or `modified_time` changed without changing its SHA-256 hash (e.g., `touch`), `build_file_delta` refreshes the stored `FileMetaData` immediately and returns `Ok(None)`.
- **Line-diff assumptions ([src/sync/diff.rs](../../src/sync/diff.rs)):**
  - `diff_lines` compares snapshots line-by-line by index (`Action::Insert`, `Action::Replace`, `Action::Remove`) rather than computing a minimal Myers diff.
  - Line numbers are `u16`, so diffs stop at line `65535`.
  - Binary files are decoded lossily via `String::from_utf8_lossy` when building `RequestAction` deltas; local filesystem destinations copy/remove the raw file directly via `std::fs::copy` / `std::fs::remove_file`.
- **Raw HTTP client ([src/sync/transport.rs](../../src/sync/transport.rs)):** When `destination` starts with `http://`, `post_rkyv_http` writes a raw HTTP/1.1 `POST` with `Content-Type: application/octet-stream` over `TcpStream`. If no path is given (e.g., `http://host:3000`), it defaults to `/load`. Statuses `200`, `202`, and `204` are treated as success.

## 2. `sled` State Schema ([src/sync/store.rs](../../src/sync/store.rs))

State is stored per watched source root at `<source>/.syncer_state`:

| Tree | Key | Value | Purpose |
|---|---|---|---|
| Default sled tree | `relative_path` (UTF-8 bytes) | `rkyv`-encoded `FileMetaData` | Fast-path `(size, modified_time)` & SHA-256 check; deletion detection |
| `"snapshots"` tree | `relative_path` (UTF-8 bytes) | Raw file bytes | Previous file contents used by `build_file_delta` to compute line diffs |

## 3. Local Batch Reconciliation Engine (`sync::reconcile`)

[src/sync/reconcile/](../../src/sync/reconcile/mod.rs) implements bidirectional full-tree reconciliation using the same `sync::store` metadata tree and `sync::hash` helpers:

- `index::scan_directory_tree` walks a directory and builds `HashMap<String, FileMetaData>`.
- `planner::generate_sync_plan` compares source, destination, and historical `sled` state to emit `SyncAction`s (distinguishing new files from deletions).
- `conflict::{resolve_conflict, handle_manual_resolution}` implements `NewerWins`, `SourceWins`, `DestWins`, and interactive `ManualPrompt`.
- `executor::execute_plan` runs non-interactive copies/deletes first, flushes `sled`, and defers `ManualResolution` prompts to the end.
