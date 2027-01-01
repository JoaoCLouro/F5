# Sync Pipeline & State Storage

Under [src/sync/](../../src/sync/mod.rs), `f5` has the building blocks for watching files, avoiding echo loops, hashing, storing local state, and resolving conflicts. Depending on how you start a watcher, [daemon/pipeline.rs](../../src/daemon/pipeline.rs) routes changes through either the **v2.0.0 paired-folder pipeline** (with bounded-memory chunked blob transfers) or the **legacy local/HTTP delivery helper**.

## 1. Watching & Debouncing ([watcher.rs](../../src/sync/watcher.rs))

- `DirectoryWatcher::spawn()` wraps `notify`'s native OS watcher (`inotify` on Linux, FSEvents on macOS, etc.) recursively on your watched folder.
- Events inside `.syncer_state` or matching your TOML `ignore_patterns` are filtered **before** entering the batch queue.
  - `should_ignore_path()` ([sync/mod.rs](../../src/sync/mod.rs)) strips the watch root first so a pattern like `.tmp` never accidentally ignores a folder sitting under `/tmp/.tmpXXXXXX`.
- `bridge_watcher_events()` collects bursts of edits within your debounce window (default `500 ms`, configurable via `--debounce`) into one `WatchBatch` and sends it to the daemon's async loop.

## 2. Paired v2.0.0 Sync Pipeline (Default for `folder://<id>`)

When you run `f5 watch <dir> folder://<folder_id>` (or pass `broker` / `wss://` / `https://` for a directory that's already paired in `ClientSession`), `resolve_paired_folder()` selects `process_paired_batch()` in [pipeline.rs](../../src/daemon/pipeline.rs):

1. **Quick guard:** If the folder is `paused` or your ACL is `read-only`, the batch returns immediately without touching the network.
2. **Safe path normalization:** Strips the local root and runs `normalize_rel_path()` ([wire.rs](../../src/protocol/wire.rs)) so wire messages only ever carry clean forward-slash relative paths—never absolute OS paths or `..` segments.
3. **Read current disk state:** Streams the file through `sha256_file()` to compute whole-file SHA-256 without buffering content (or marks `None` with current Unix timestamp if deleted). Using current time on deletion ensures a real delete doesn't look like a 1970 timestamp in `newer` conflict checks.
4. **Echo check:** Calls `session.echo_suppressor().check_and_consume(folder_id, rel_path, current_hash)`. If this event came from a remote update we just wrote, we drop the upload and simply keep our local `sled` hash up to date.
5. **No-op / touch fast path:** If the SHA-256 matches `base_hash` from `sled`, nothing is uploaded (if only size or mtime changed, e.g., from `touch`, metadata is refreshed locally).
6. **Chunked upload & commit-after-ACK:** Calls `ClientSession::push_mutation_from_file(...)`, which streams the file through `hash_file_chunks()` (whole-file SHA-256 plus domain-separated 1 MiB chunk hashes) and uploads via the resumable chunk endpoints before waiting for `ServerAck`. Only after the server acknowledges receipt do we update (or remove) the file's record in `sled`—so if the network drops mid-save, the next batch still knows the change needs to go out.

### Chunked Blob Transfers (Fixed 1 MiB Chunks)

Blobs up to `MAX_BLOB_SIZE = 64 MiB` are split into fixed-size `BLOB_CHUNK_SIZE = 1 MiB` chunks (at most `MAX_BLOB_CHUNKS = 64`, last chunk may be shorter). The whole-file SHA-256 remains the blob identity in `payload_ref` / `new_hash`, while each chunk carries a domain-separated digest
`sha256("f5-blob-chunk-v1" || blob_hash || index_be_u64 || len_be_u64 || bytes)` so chunks cannot be substituted across blobs or positions.

- **Upload:** `POST /blobs/{hash}/manifest` → `GET /blobs/{hash}/status` (skip already-staged chunks) → `PUT /blobs/{hash}/chunks/{index}` → `POST /blobs/{hash}/complete`. Chunks are staged in `blobs/.pending/{hash}/` with an atomically written `manifest.json`; re-sending an identical chunk or manifest is idempotent, and a conflicting manifest returns `409`.
- **Atomic publish:** `POST /complete` streams every staged chunk into a temporary file (64 KiB buffers), checks the final whole-file SHA-256 against `hash`, atomically renames the temp file to `blobs/{hash}`, then removes the pending directory. Incomplete or mismatched uploads never become visible and return `409` / `400`.
- **Download:** `GET /blobs/{hash}` streams the published file from disk with an explicit `Content-Length`; the client reads 64 KiB at a time into a staging file, verifying whole-file SHA-256 before `apply_mutation_from_file()` atomically stages-and-renames into the destination. `GET /blobs/{hash}/chunks/{index}` serves verified individual chunks.
- **Cleanup:** Pending uploads older than `DEFAULT_SESSION_TTL_SECS` (24 h) are swept on broker startup and on a throttled 60-second interval when new manifests arrive.

All `/blobs/*` endpoints require a valid `Authorization: Bearer <session_token>` from the Ed25519 handshake.

## 3. Safe Remote Applies & Echo Suppression ([apply.rs](../../src/sync/apply.rs))

Whenever a remote `ForwardMutate`, `MissedOps` entry, or reconciliation pull arrives, `apply_mutation_from_file()` (or `apply_mutation()` for in-memory bytes) protects your local disk in four steps:

1. **Path & hash validation:** Rejects unsafe relative paths and refuses to write bytes whose SHA-256 doesn't match `envelope.new_hash`.
2. **Precondition check against local disk:**
   - `local_hash == new_hash` → **No-op** (already up to date).
   - `local_hash == base_hash` → **Fast-forward** (safe to apply cleanly).
   - `local_hash != base_hash` → **Conflict** (both sides changed the file).
3. **Headless-safe conflict handling:**
   - `source` (`SourceWins`) — applies the remote version.
   - `dest` (`DestWins`) — keeps your local version.
   - `newer` (`NewerWins`) — keeps whichever side has the newer timestamp.
   - `manual` (`ManualPrompt`) — never blocks a background daemon waiting for keyboard input! Instead, it leaves your local file untouched and saves the remote version right next to it as `<path>.conflict-<node8>-<timestamp>`.
4. **Atomic stage-and-rename:** Copies the verified staged download (or in-memory bytes) into `.syncer_state/tmp/<pid>-<seq>.part` with 64 KiB buffers, re-verifies the hash, registers `(folder_id, rel_path, new_hash)` in `EchoSuppressor`, and calls `fs::rename()` over the target path. That way readers never see a half-written file, and the OS watcher doesn't ping-pong the write back to the server.

Because `ClientSession::apply_and_ack` shares the daemon's `dbs` cache (`attach_local_dbs`), it also writes the new `FileMetaData` into `sled` right after applying—so if you immediately edit or delete a file you just received, `base_hash` is already right.

## 4. Legacy Local / HTTP Delivery Helper

If `destination` is a plain directory path or an `http://...` URL (not a paired `folder://`), `process_watch_batch` uses the original helper pipeline:

- `sync::diff::build_file_delta` compares against stored text snapshots and produces line-by-line `RequestAction` deltas (`Insert`, `Replace`, `Remove`).
- `sync::transport::send_to_destination` copies/removes locally or POSTs compressed `rkyv` bytes to the given HTTP path (defaulting to the removed legacy `/load` route, so HTTP delivery only works against an explicit external receiver).
- `sync::store::commit_snapshot` commits metadata and raw snapshot bytes only after delivery succeeds.

This keeps local two-folder mirroring and the transport unit tests working unchanged; the broker and daemon no longer expose `/load` or `/send`.

## 5. `sled` State Schemas

### Client Local Folder State

- **Paired folder mappings:** `<config_dir>/.syncer_state/folders.toml` holds `FolderID -> local_root_path`, `acl`, `last_seen_rev`, `paused`, and `conflict_strategy`. Your local filesystem layout never leaves your machine.
- **Per-folder sync DB:** `<folder_root>/.syncer_state` (opened atomically via `sync::store::get_or_open_db` using `DashMap::entry`, so the watcher and incoming remote applies never fight over `sled`'s exclusive file lock):
  - Default tree: `relative_path` → `rkyv`-encoded `FileMetaData` (`size`, `modified_time`, `hash`).
  - `"snapshots"` tree: `relative_path` → raw file bytes (used by the legacy line-diff pipeline).

### Broker Server Durable Store ([net/server/store.rs](../../src/net/server/store.rs))

Stored under `<server_config_dir>/.syncer_state/broker_db` alongside content-addressed blobs under `<server_config_dir>/.syncer_state/blobs/<sha256>` and in-progress chunk uploads under `<server_config_dir>/.syncer_state/blobs/.pending/<sha256>/` (`manifest.json` and `chunk-000000`…):

| Tree | Key | Value | Purpose |
|---|---|---|---|
| `"nodes"` | `node_id` | 32-byte Ed25519 verifying key | TOFU key pinning (rejects impersonators with a different key) |
| `"folders"` | `folder_id` | `FolderRecord` | Member list, directional ACLs, `needs_sync` flags, and op-log bounds (`oldest_rev`, `latest_rev`) |
| `"op_log"` | `"{folder_id}:{rev:020}"` | `MutationEnvelope` | Bounded per-folder ring buffer (default 1000 ops), zero-padded so scans are strictly ordered |
| `"manifests"` | `"{folder_id}:{rel_path}"` | `ServerManifestEntry` | Latest known file hash/rev/origin for full-tree reconciliation |
| `"invites"` | `F5-XXXX-XXXX` | `InviteRecord` | Single-use, expiring Mode A invite tokens (atomically removed on redeem) |
| `"pending"` | `req_id` | `PendingPairRecord` | Queued Mode B targeted pairing requests with TTL expiry |

Short-lived session tokens (`Bearer`), discoverability windows, and live outbound client channels stay in memory so restarts naturally require fresh authenticated handshakes.

## 6. Standalone Local Reconciliation Engine ([reconcile/](../../src/sync/reconcile/mod.rs))

`f5` also includes a unit-tested bidirectional directory reconciler (`index.rs`, `planner.rs`, `conflict.rs`, `executor.rs`) that scans two local trees, compares them against `sled` history to distinguish creations from deletions, resolves conflicts, and applies non-interactive changes before prompting for any manual resolutions. It isn't wired into the daemon loop yet—online/offline v2.0.0 catch-up uses the broker's `Resume` / `SubmitManifest` / `ReconcilePlan` flow instead.
