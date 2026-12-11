# File Syncer

A high-performance, multi-threaded bidirectional file synchronization engine built in Rust.
Currently in development to support non-local synchronozation.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE.txt)

## Features

* **Bidirectional Synchronization:** Accurately detects and reconciles changes originating from either the source or destination directory.
* **State-Aware Deletions:** Tracks historical file states to distinguish between new files and deletions.
* **Conflict Resolution:** Handles cryptographic hash collisions seamlessly with configurable strategies.
* **Deferred Interactive Batching:** Executes automated fast-path I/O immediately while queueing interactive decisions for later.
* **Real-time Monitoring:** Reacts instantly to filesystem events using low-level OS hooks.
* **Configurable Debounce:** Fine-tune event batching to smooth out noisy OS file handlers.
* **Dry-Run Support:** Preview path resolution and synchronization steps safely without touching disk.
* **Systemd Integration:** Includes a deployment script to run the engine as a resilient background daemon.

## Installation

### Option 1: Background Daemon (Recommended for Linux)

Download the latest release binary and configure it to run automatically on boot via a systemd user service.

```bash
curl -LO https://github.com/JoaoCLouro/file-syncer/releases/download/v1.0.0/file-syncer-1.0.0-linux-x86_64.tar.gz
tar -xzf file-syncer-1.0.0-linux-x86_64.tar.gz
cd file-syncer-1.0.0
chmod +x install.sh
./install.sh
```

### Option 2: Manual Build

Build the release binary directly with Cargo:

```bash
curl -LO https://github.com/JoaoCLouro/file-syncer/archive/refs/tags/v1.0.0.tar.gz
tar -xzf v1.0.0.tar.gz
cd file-syncer-1.0.0
cargo build --release
```

The optimized production executable will be placed in `target/release/file-syncer`.

## Usage

### Cross-machine synchronization

For synchronization across different machines you need to initialize clients on both machines:

```bash
file-syncer clientinit --config-path ~/.config/file-syncer/config.toml
```

At this point you require a server also to intersept your requests. You can use on of the machines as the server or a totally different machine. **Currently no serverless mode is implemented!!!**

```bash
file-syncer serverinit
```

At this point your usage is simmilar to the local mode. You just need to specify a target folder/file and provide the hash returned/displayed at the each machine as the key to direct synchronization as the destination path. **If a real path is provided local synchronization is assumed to be the mode in use!!!**

To finally clean/kill all servers/clients you just need to run:

```bash
# On the client:
file-syncer clientdrop
# On the server:
file-syncer serverdrop
```

### Locally

Basic live synchronization using the daemon watcher:

```bash
file-syncer watch /path/to/source /path/to/dest --config-path ~/.config/file-syncer/config.toml
```

Run a dry run with verbose execution logging:

```bash
file-syncer watch /path/to/source /path/to/dest --verbose --dry-run
```

## CLI Options

| Flag / Option | Description |
|---|---|
| `<SOURCE>` | Absolute or relative path to the monitored source directory. |
| `<DEST>` | Path to the target destination directory. |
| `--config-path <PATH>` | Path to the TOML configuration file. |
| `-v, --verbose` | Enable real-time logging for path calculations and sync actions. |
| `--dry-run` | Process events and calculate destination paths without touching disk. |
| `--debounce <MS>` | Event debounce duration in milliseconds (default: `500`). |
| ... | |

## Installation Script Details (`install.sh`)

The included `install.sh` script automates a production-ready Linux setup:

### How to Use It

1. Make the script executable:

   ```bash
   chmod +x install.sh
   ```

2. Run it:

   ```bash
   ./install.sh
   ```

After running this script you can also now type `file-syncer` anywhere in your terminal if you ever want to run a manual command or a dry run without using the daemon. (Note: Ensure `~/.local/bin` is in your shell's `$PATH`.)

### Managing Your Service

Now that systemd is managing your engine, you use the standard `systemctl` commands to interact with it. Because it is a `user` service (protecting your personal files), you do not need `sudo`.

* **Check the status:**

  ```bash
  systemctl --user status file-syncer
  ```

* **Stop the synchronizer:**

  ```bash
  systemctl --user stop file-syncer
  ```

* **Start it again:**

  ```bash
  systemctl --user start file-syncer
  ```

* **View your live daemon logs:**

  ```bash
  journalctl --user -u file-syncer -f
  ```

This setup guarantees your daemon will quietly spin up every time you log into your desktop environment, faithfully tracking state and resolving conflicts in the background.


## Settings

You can manage some of the settings of this service via an `.env` file at the root of the project. Some of the allowed environment variables allowed are: 
* `MAX_RAM`: Defines the max amount of ram allowed. Default for servers is 1gb and 2gb for clients. Can be used to control tighter environments where ram usage matters;
* `TYPE`: Defines the type of user the machine running is. Either `client` or `server`. Defaults to `client` if invalid;
* `MODE`: Defines the mode of the run. Either `local` or `remote`. Defaults to `remote` as it is the broadest in utility. If local won't spin up any docker containers.

The following are additional env vars you can configure. This are not necessary and can sometimes break connections if not rewired properly at startup between both connection nodes:
* SERVER_PORT: Used to define what port is used for servers. Must be used with care as it can mess up prestablished connections;
* CLIENT_PORT: Same as `SERVER_PORT` but for clients;
* IP_ADD: Used to set the ip address of either a server or a connection node if you know their exact ip add. Can be usefull for healthcheck;
