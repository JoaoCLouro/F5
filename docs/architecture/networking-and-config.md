# Networking, Configuration & Testing

## 1. Configuration Model ([src/config/](../../src/config/mod.rs))

`f5` uses a single shared TOML configuration file (`config.toml`) across `init`, `watch`, `client`, and `server`, with an optional node-local TOML override (`--local-config`, `F5_LOCAL_CONFIG`, or sibling `<stem>.local.toml`) and runtime environment variable overrides (`TYPE`, `CLIENT_PORT`, `SERVER_PORT`, `IP_ADD`) for fields that should not be shared across nodes:

- **Shared TOML config (`TomlConfig` / `SharedConfig`):**
  - Sync rules: `conflict_strategy` (`newer` | `manual` | `source` | `dest`) and `ignore_patterns`.
  - `[client]` table: `ip`, `port` (default `3000`), and `user_hash` (persistent 64-char hex client identity hash).
  - `[server]` table: `ip`, `port` (default `8080`).
  - Optional top-level `role` (`client` | `server`, aliased as `type`) for single-node setups.
- **Per-service local override (`LocalConfig`):**
  - Only holds node-local settings (`role` / `type`, optional local `port` override, and private `key_path`) so shared sync rules and peer endpoints are not duplicated.
- **Role, Port, IP & Identity Registration on `init`:**
  - `resolve_node_role()` resolves role in priority order: CLI `--type` / `TYPE` -> local override TOML -> shared TOML `role` -> daemon `TYPE` env var.
  - `resolve_port()` resolves ports in priority order: `CLIENT_PORT`/`SERVER_PORT` env var -> local override `port` -> `[client].port`/`[server].port` -> default (`3000`/`8080`).
  - `resolve_bind_ip()` resolves the bind IP in priority order: `IP_ADD` env var -> `local_ip_address::local_ip()` -> configured `[client].ip`/`[server].ip` fallback.
  - On `server` init, `register_server_config()` persists `[server].ip` and `[server].port` into the shared TOML file atomically.
  - On `client` init, `resolve_or_create_client_user_hash()` preserves any existing `[client].user_hash` or derives a deterministic SHA-256 `client_id_hex` from the node's local Ed25519 `SigningKey` (`client.key`, mode `0o600`), `register_client_config()` persists `[client].ip`, `[client].port`, and `[client].user_hash` into the shared TOML file, and if `[server].ip` is present, the client best-effort registers/re-attaches via `POST /clients` so an IP switch reconnects to prior server state.
- **Watch ignore rules:** `ControlRequest::Watch` calls `config::load_watch_ignore_patterns(&config_path)` directly on the shared TOML file (returning an empty list when the file is missing).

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
- **`POST /clients`**: Decodes an `rkyv`-serialized `ClientRegistration` (`user_hash`, `NetInfo`) and inserts or updates `ClientPool` (`201 Created` for new, `200 OK` when updating an existing `user_hash`, also updating any matching `NetInfo` entries in `UserPool`).
- **`GET /clients/{hash}`**: Returns the `rkyv`-encoded `NetInfo` registered for `hash` (`200 OK` or `404 Not Found`).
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
