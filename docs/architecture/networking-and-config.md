# Networking, Configuration & Testing

## 1. Configuration Model ([src/config/](../../src/config/mod.rs))

`f5` currently uses two configuration formats depending on the command:

- **`.env` files (via `dotenvy`) for node role and ports:**
  - Used by `ControlRequest::Init`, `net::client::serve_client`, and `net::server::build_server`.
  - Variables: `TYPE` (`client` | `server`), `CLIENT_PORT` (default `3000`), `SERVER_PORT` (default `8080`).
  - `config::read_env_file()` parses the `.env` file with `dotenvy::from_path_iter` instead of calling `dotenvy::from_path_override` on global process state. That keeps concurrent in-process daemon tests isolated while still falling back to `std::env::var`.
- **`.toml` files (via `toml` + `serde`) for sync rules:**
  - `TomlConfig` defines `conflict_strategy` (`newer` | `manual` | `source` | `dest`) and `ignore_patterns`.
  - `ControlRequest::Watch` calls `config::load_watch_ignore_patterns(&config_path)`. When `config_path` ends in `.toml` and exists, its `ignore_patterns` are passed to `DirectoryWatcher` and `expand_batch_paths`; missing files or `.env` paths yield an empty list instead of failing.

### Node Identity ([src/config/identity.rs](../../src/config/identity.rs))

`load_or_create_key()` manages an Ed25519 `SigningKey` (created with mode `0o600` on Unix via `create_new(true)`), and `client_id()` derives a domain-separated SHA-256 (`"f5-client-id-v1"`) identifier from the `VerifyingKey`. These helpers are ready for authenticated client-server registration once peer auth is wired into `net`.

## 2. HTTP Nodes ([src/net/](../../src/net/mod.rs))

Both HTTP nodes bind to `local_ip_address::local_ip()` on their configured port and handle bind/IP errors without panicking.

### Client Node ([src/net/client/](../../src/net/client/mod.rs))

- **`POST /load`**: Decodes an `rkyv`-serialized `RequestAction` and pushes it onto `AppState.requests` (`202 Accepted` or `400 Bad Request`).
- **`POST /send`**: Pops from `AppState.requests` and forwards onto the `tokio::sync::mpsc::Sender<RequestAction>` channel (`200 OK`, `204 No Content` if empty, `500 Internal Server Error` if the receiver is closed).
- `serve_client` spawns a background task to drain `AppState.rx` so the bounded channel (capacity `32`) does not block callers while local application of incoming deltas is still being built out.

### Server Node ([src/net/server/](../../src/net/server/mod.rs))

- **`GET /`**: Health check returning `"Server serving"`.
- **`POST /users`**: Decodes an `rkyv`-serialized `(User, User)` pair, hashes the raw payload bytes with SHA-256 as the session key, and inserts into `UserPool` (`201 Created` for new, `200 OK` if already present, `400 Bad Request` on invalid `rkyv`).
- **`POST /quit/{hash}`**: Removes a registered pair (`200 OK` or `404 Not Found`).
- **`POST /send`**: Placeholder endpoint currently returning `501 Not Implemented`.

## 3. Running Tests

The test suite has three layers:

| Target | Scope | Command |
|---|---|---|
| Library unit tests (24 tests) | `protocol`, `config`, `cli`, `sync`, `net` routers (`tower::ServiceExt`) | `cargo test --lib` |
| CLI binary black-box tests (8 tests) | Spawning `f5`, `$XDG_RUNTIME_DIR`, fallback `f5-<uid>` dir permissions, `SIGTERM` | `cargo test --test cli_bin` |
| Daemon integration tests (26 tests) | UDS framing, lock races, local/HTTP watching, `init` client/server listeners | `cargo test --test daemon` |

> **Sandbox note:** 4 tests in [tests/daemon.rs](../../tests/daemon.rs) call `local_ip_address::local_ip()`, which queries Linux netlink sockets (`StrategyError("The Netlink header type is not the expected")` inside network-restricted sandboxes). Run `cargo test` in a normal environment (with netlink allowed) to exercise those 4 tests.
