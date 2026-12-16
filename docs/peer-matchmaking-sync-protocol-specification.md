# Peer Matchmaking & Synchronization Protocol Specification

**Version:** 1.0.0\
**Status:** Draft / Architectural Specification

---

## 1. Executive Summary & Architectural Overview

This specification defines a server-mediated peer discovery, connection establishment, and real-time directory synchronization protocol. Rather than relying on static IP configurations or complex peer-to-peer NAT traversal, nodes register with a central **Broker/Relay Server** using their active network endpoints (`IP:Port`) and local watch paths.

### Core Architectural Principles

1. **Server as Broker & Live Relay:** The central server performs two distinct roles:
   * **Connection Broker:** Coordinates initial peer discovery, interactive terminal pairing, and session credential issuance.
   * **Stateless Fan-Out Relay:** Routes real-time filesystem change payloads (`deltas`) from an originating node to one or more linked destination nodes without maintaining persistent offline message queues.
2. **Client-Scoped Session Hashes:** Upon completing a pairing handshake, the server issues a unique, persistent **Session Hash** to each participating client. This decouples the logical pairing from ephemeral network addresses (`IP:Port`), enabling seamless IP-agnostic reconnection when machines roam or reboot.
3. **1-to-Many Broadcast Efficiency:** A client watching a directory linked to multiple peers transmits only a **single** upstream delta payload per filesystem event. The server resolves all destination routes mapped to `(ClientHash, OriginDirectory)` and fans out the payload.
4. **Full-Duplex Default with Future ACLs:** All established pairings operate in **full-duplex** mode (`Peer A <-> Peer B`) by default. Future iterations will introduce server-enforced directional Access Control Lists (ACLs) to selectively restrict outbound propagation from specific clients.
5. **Fail-Fast Fault Escalation:** The server does not buffer deltas for offline peers. If a target peer becomes unreachable, the server executes a bounded retry and immediately escalates a connection-fault error back to the sender, instructing the sender to shut down its active network sync link.

---

## 2. Pre-Handshake: Endpoint Inspection & Registration

Before initiating or accepting a pairing handshake, nodes inspect their local network bindings and register their presence with the server.

### 2.1 Local Endpoint Inspection

Both the client and server daemons expose a local CLI diagnostic command (e.g., `status` or `info`) that prints:

* Active bound IP address and listening port (`IP:Port`)
* Daemon operational mode (`server` or `client`)
* Currently active watch directories and stored **Session Hashes**

### 2.2 Server Presence Registration

1. A client daemon connects to the known server `IP:Port`.
2. The client announces its listening `IP:Port`, local host metadata, and candidate watch directory path(s).
3. The server records the client in its in-memory active peer registry, making it discoverable for incoming or interactive pairing requests.

---

## 3. Connection Establishment Handshake

A client initiates a directory link by sending a connection request to the server. Depending on whether the target peer's IP address is known upfront, the handshake follows **Mode A (Direct)** or **Mode B (Interactive Discovery)**.

### 3.1 Mode A: Direct Handshake (Targeted Destination IP)

*Used when the initiating node knows the exact IP address of the target machine.*

```text
Initiator (Source)                  Server (Broker)                   Target (Destination)
        |                                  |                                   |
        |-- 1. ConnectReq(SrcIP, DstIP) -->|                                   |
        |                                  |-- 2. PairingPrompt(SrcInfo) ----->|
        |                                  |      [Target Terminal Prompt]     |
        |                                  |<-- 3. Accept(DstPath) ------------|
        |<-- 4. Ack(SrcHash) --------------|-- 5. Ack(DstHash) -------------->|
        |                                  |                                   |
   [Persist SrcHash]                 [Bind Route]                     [Persist DstHash]
```

1. **Initiation:** The source node sends a `ConnectReq` containing its `IP:Port`, local watch path, and the target peer's `DstIP`.
2. **Broker Relay:** The server locates `DstIP` in its active peer pool and forwards a `PairingPrompt` containing the initiator's metadata.
3. **Target Terminal Confirmation:** The target node opens an interactive terminal prompt displaying the incoming pairing request. To accept, the operator confirms the prompt and specifies the local destination directory path.
4. **Session Hash Issuance:** The server registers the bidirectional route in its routing table, generates a distinct **Session Hash** for each endpoint (`SrcHash` and `DstHash`), and transmits each node's respective hash back to it.
5. **Local Persistence:** Both nodes save their assigned Session Hash and paired directory path to their local configuration files.

---

### 3.2 Mode B: Interactive Discovery Handshake (No Destination IP)

*Used when the initiating node omits a destination IP and selects a peer interactively from the server's active pool.*

```text
Initiator (Source)                  Server (Broker)                   Target (Destination)
        |                                  |                                   |
        |-- 1. ConnectReq(SrcIP, None) --->|                                   |
        |<-- 2. PeerList([PeerA, PeerB]) --|                                   |
        |                                  |                                   |
  [Terminal Selection]                     |                                   |
  [Select Peer + Path]                     |                                   |
        |                                  |                                   |
        |-- 3. SelectPeer(PeerID, Path) -->|-- 4. Notify/Confirm ------------->|
        |<-- 5. Ack(SrcHash) --------------|-- 6. Ack(DstHash) -------------->|
        |                                  |                                   |
   [Persist SrcHash]                 [Bind Route]                     [Persist DstHash]
```

1. **Open Initiation:** The source node sends a `ConnectReq` with `DstIP = None`, signaling that it wants to browse available peers.
2. **Candidate Listing:** The server responds with a `PeerList` payload enumerating currently registered, available machines (`PeerID`, `IP:Port`, and metadata).
3. **Interactive Terminal Selection:** The initiating client halts to present an interactive terminal menu of available peers. The operator selects the desired target peer and enters the local directory path to synchronize.
4. **Link Finalization:** The initiator transmits `SelectPeer(PeerID, LocalPath)` to the server. The server confirms the binding with the target node.
5. **Session Hash Issuance & Persistence:** The server generates and returns `SrcHash` and `DstHash` to the respective nodes, which persist the credentials locally.

---

## 4. Session Hash Architecture & Roaming Reconnection

### 4.1 Role of the Session Hash

Each client receives a **client-scoped Session Hash** bound on the server to:

* The client's logical identity
* The specific local watch directory path
* The set of authorized destination peer routes

### 4.2 IP-Agnostic Reconnection (Roaming Resilience)

Because client machines frequently change IP addresses across reboots or network transitions, the Session Hash eliminates the need to repeat the pairing handshake:

```text
Client (New IP)                                  Server (Router)
      |                                                 |
      |-- 1. Reconnect(ClientHash, NewIP, NewPort) ---->|
      |                                                 |-- [Lookup ClientHash]
      |                                                 |-- [Update Active IP:Port]
      |<-- 2. ReconnectAck(ActiveRoutes) ---------------|
      |                                                 |
```

1. On startup or link recovery, the client reads its stored `ClientHash` from its local configuration file.
2. The client sends a `Reconnect` frame with `(ClientHash, NewIP, NewPort)` to the server.
3. The server validates the hash, updates the endpoint's active network address in the routing table, and immediately resumes delta routing.

---

## 5. Post-Handshake Data Routing & Failure Handling

### 5.1 Normal Operation: `1-to-N` Fan-Out Delivery

When a watched filesystem event occurs on an active node:

```text
Client A (Sender)                 Server (Relay)                  Client B & Client C
        |                                |                                 |
        |-- 1. Delta(SrcHash, Dir, Δ) -->|                                 |
        |                                |-- 2. Resolve (SrcHash + Dir)    |
        |                                |      -> Targets: [Client B, C]  |
        |                                |                                 |
        |                                |-- 3. Forward Δ ---------------->| (Client B)
        |                                |-- 3. Forward Δ ---------------->| (Client C)
        |                                |                                 |
        |                                |<-- 4. Ack ----------------------| (Client B)
        |                                |<-- 4. Ack ----------------------| (Client C)
        |<-- 5. SyncOK ------------------|                                 |
```

1. **Single Upstream Transmission:** Client A sends **one** delta packet tagged with `(SrcHash, OriginDirectory)`.
2. **Route Resolution:** The server queries its routing table for all destination endpoints linked to `(SrcHash, OriginDirectory)`.
3. **Parallel Fan-Out:** The server forwards the delta payload to every matched destination (`Client B`, `Client C`, etc.).
4. **Aggregate Acknowledgment:** Once all target peers apply the filesystem mutation and return `Ack`, the server sends `SyncOK` to Client A.
5. **Loop Prevention:** State tracking (e.g., `.syncer_state` checksums/timestamps) prevents echoed writes from re-triggering outbound delta events in full-duplex links.

---

### 5.2 Failure Mode: Bounded Retry & Fail-Fast Escalation

The server operates as a **live relay** rather than a store-and-forward message queue. If a destination peer goes offline or experiences network degradation during delivery:

```text
Client A (Sender)                 Server (Relay)                   Client B (Offline)
        |                                |                                 |
        |-- 1. Delta(SrcHash, Dir, Δ) -->|                                 |
        |                                |-- 2. Forward Δ ------------X    | (Timeout)
        |                                |-- 3. Bounded Retry --------X    | (Timeout)
        |                                |                                 |
        |<-- 4. ErrPeerUnreachable ------|                                 |
        |       (Action: Shutdown Link)  |                                 |
   [Teardown Active                      |                                 |
    Network Sync]                        |                                 |
```

1. **Delivery Timeout:** The server forwards the delta to Client B and awaits an acknowledgment within a strict timeout window.
2. **Bounded Retry:** If no acknowledgment arrives (e.g., due to a transient packet drop), the server executes a brief, bounded retry.
3. **Fail-Fast Error Escalation:** If the retry also fails—indicating Client B has gone offline or lost connectivity—the server **discards the unacknowledged transit state** (never spooling data to disk) and returns an `ErrPeerUnreachable` response to Client A.
4. **Client-Side Link Shutdown:** Upon receiving `ErrPeerUnreachable`, Client A **shuts down its active remote sync connection** for that link. This prevents wasted network retries, eliminates unbounded local memory/queue growth, and leaves the link cleanly dormant until a `Reconnect(ClientHash, ...)` handshake re-establishes availability.

---

## 6. Lifecycle Management & Future Extensions

* **Scoped Link Teardown (`stop`):** Operators can stop or detach a specific pairing by referencing its `SessionHash` or local directory path without terminating the background client daemon or disrupting other active directory watchers.
* **Directional ACLs (Planned):** Server-side routing entries will support directional flags (e.g., `allow_inbound`, `allow_outbound`) so administrators can convert any full-duplex link into a strict one-way mirror (`Source -> Destination`) without re-pairing nodes.