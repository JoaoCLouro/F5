//! Server-side bidirectional protocol listener and message relay.
//!
//! Accepts persistent outbound client connections, enforces the Ed25519 challenge-response
//! handshake with TOFU key pinning, handles heartbeat `Ping`/`Pong` frames, coordinates Mode A
//! and Mode B pairing, relays mutations with decoupled `ServerAck`s and per-peer fan-out, and
//! serves op-log replay or manifest reconciliation on reconnect.

use crate::config::identity::client_id_hex;
use crate::net::rate_limit::{RateLimiter, should_throttle};
use crate::net::server::store::{BrokerStore, now_secs};
use crate::protocol::wire::{
    MAX_WIRE_FRAME_LEN, PROTOCOL_VERSION, PendingPairNotice, ProtocolErrorCode, WireFrame,
    auth_signing_message, wire_codec,
};
use crate::protocol::{decode_wire_rkyv, encode_wire_rkyv};
use axum::extract::ws::{Message as WsMessage, WebSocket};
use bytes::Bytes;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use futures::{SinkExt, StreamExt};
use rand_core::{OsRng, RngCore};
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const OUTBOUND_CHANNEL_CAP: usize = 256;

/// Unified bidirectional transport carrying `rkyv`-encoded [`WireFrame`] payloads
/// over either a raw length-delimited TCP stream or an upgraded WebSocket (`wss://`).
enum FrameConn {
    Tcp(Framed<TcpStream, LengthDelimitedCodec>),
    Ws(WebSocket),
}

/// Accepts outbound client TCP protocol streams and drives each connection's lifecycle.
pub async fn serve_broker(
    listener: TcpListener,
    store: Arc<BrokerStore>,
    upload_limiter: Option<Arc<RateLimiter>>,
    download_limiter: Option<Arc<RateLimiter>>,
    throttle_lan: bool,
) {
    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                let store = Arc::clone(&store);
                let ul = select_limiter(upload_limiter.as_ref(), Some(addr.ip()), throttle_lan);
                let dl = select_limiter(download_limiter.as_ref(), Some(addr.ip()), throttle_lan);
                tokio::spawn(async move {
                    let conn = FrameConn::Tcp(Framed::new(stream, wire_codec()));
                    if let Err(e) = handle_connection(conn, store, ul, dl).await {
                        eprintln!("Protocol connection closed with error: {e}");
                    }
                });
            }
            Err(e) => {
                eprintln!("Broker accept error: {e}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

/// Drives a single upgraded WebSocket (`wss://<server>/ws`) connection through the same
/// handshake, pairing, relay, and catch-up logic as TCP broker connections.
pub async fn handle_ws_connection(
    ws: WebSocket,
    store: Arc<BrokerStore>,
    upload_limiter: Option<Arc<RateLimiter>>,
    download_limiter: Option<Arc<RateLimiter>>,
    peer_ip: Option<IpAddr>,
    throttle_lan: bool,
) {
    let ul = select_limiter(upload_limiter.as_ref(), peer_ip, throttle_lan);
    let dl = select_limiter(download_limiter.as_ref(), peer_ip, throttle_lan);
    if let Err(e) = handle_connection(FrameConn::Ws(ws), store, ul, dl).await {
        eprintln!("WebSocket protocol connection closed with error: {e}");
    }
}

fn select_limiter(
    limiter: Option<&Arc<RateLimiter>>,
    peer_ip: Option<IpAddr>,
    throttle_lan: bool,
) -> Option<Arc<RateLimiter>> {
    let limiter = limiter?.clone();
    let Some(ip) = peer_ip else {
        // Unknown peer (e.g. WS without connect info): apply cap to be safe.
        return Some(limiter);
    };
    if should_throttle(ip, throttle_lan) {
        Some(limiter)
    } else {
        None
    }
}

/// Serializes and sends a single `WireFrame` over TCP or binary WebSocket framing.
/// When a limiter is present, large payloads are paced in small sub-chunks to avoid bursts.
async fn send_frame(
    conn: &mut FrameConn,
    frame: &WireFrame,
    upload_limiter: Option<&Arc<RateLimiter>>,
) -> Result<(), String> {
    let encoded = encode_wire_rkyv(frame)?;
    let bytes = Bytes::from(encoded);
    match conn {
        FrameConn::Tcp(framed) => {
            if let Some(lim) = upload_limiter {
                // Pace accounting in small slices (smooths scheduler), then send one framed message.
                // (Length-delimited codec requires one send per frame.)
                let chunk_size =
                    crate::net::rate_limit::pace_chunk_bytes(Some(lim.bytes_per_sec()));
                let mut offset = 0usize;
                while offset < bytes.len() {
                    let end = (offset + chunk_size).min(bytes.len());
                    lim.acquire(end - offset).await;
                    offset = end;
                }
            }
            framed
                .send(bytes)
                .await
                .map_err(|e| format!("Failed to send wire frame: {e}"))
        }
        FrameConn::Ws(ws) => {
            // WebSocket frames are message-oriented; pacing is applied by awaiting the limiter
            // per logical frame (and by the blob/chunk transfer paths which dominate bytes).
            if let Some(lim) = upload_limiter {
                // Pace logically in slices so limiter accounting is smooth for large frames.
                let chunk_size =
                    crate::net::rate_limit::pace_chunk_bytes(Some(lim.bytes_per_sec()));
                let mut offset = 0usize;
                while offset < bytes.len() {
                    let end = (offset + chunk_size).min(bytes.len());
                    lim.acquire(end - offset).await;
                    offset = end;
                }
            }
            ws.send(WsMessage::Binary(bytes))
                .await
                .map_err(|e| format!("Failed to send WebSocket frame: {e}"))
        }
    }
}

/// Receives and decodes the next `WireFrame`, returning `Ok(None)` on clean EOF.
/// Transparently responds to WebSocket-level `Ping` frames.
async fn recv_frame(conn: &mut FrameConn) -> Result<Option<WireFrame>, String> {
    match conn {
        FrameConn::Tcp(framed) => match framed.next().await {
            None => Ok(None),
            Some(Ok(bytes)) => decode_wire_rkyv::<WireFrame>(&bytes, MAX_WIRE_FRAME_LEN).map(Some),
            Some(Err(e)) => Err(format!("Transport framing error: {e}")),
        },
        FrameConn::Ws(ws) => loop {
            match ws.recv().await {
                None => return Ok(None),
                Some(Ok(WsMessage::Binary(bytes))) => {
                    return decode_wire_rkyv::<WireFrame>(&bytes, MAX_WIRE_FRAME_LEN).map(Some);
                }
                Some(Ok(WsMessage::Ping(payload))) => {
                    let _ = ws.send(WsMessage::Pong(payload)).await;
                }
                Some(Ok(WsMessage::Pong(_))) => continue,
                Some(Ok(WsMessage::Close(_))) => return Ok(None),
                Some(Ok(WsMessage::Text(_))) => {
                    return Err("Expected binary WebSocket frame".into());
                }
                Some(Err(e)) => return Err(format!("WebSocket error: {e}")),
            }
        },
    }
}

/// Runs the full lifecycle for one client connection: handshake, registration, and bidirectional message loop.
async fn handle_connection(
    mut conn: FrameConn,
    store: Arc<BrokerStore>,
    upload_limiter: Option<Arc<RateLimiter>>,
    download_limiter: Option<Arc<RateLimiter>>,
) -> Result<(), String> {
    let _ = &download_limiter; // reserved for read-side pacing; send path is upload-paced
    // 1. Mandatory Ed25519 challenge-response handshake before any control/sync frames.
    let node_id = match tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        perform_server_handshake(&mut conn, &store, upload_limiter.as_ref()),
    )
    .await
    {
        Ok(Ok(id)) => id,
        Ok(Err((code, msg))) => {
            let _ = send_frame(
                &mut conn,
                &WireFrame::Error {
                    code,
                    message: msg.clone(),
                },
                upload_limiter.as_ref(),
            )
            .await;
            return Err(msg);
        }
        Err(_) => {
            let msg = "Handshake timed out".to_string();
            let _ = send_frame(
                &mut conn,
                &WireFrame::Error {
                    code: ProtocolErrorCode::InvalidHandshake,
                    message: msg.clone(),
                },
                upload_limiter.as_ref(),
            )
            .await;
            return Err(msg);
        }
    };

    // 2. Register outbound fan-out channel for this authenticated NodeID.
    let (out_tx, mut out_rx) = mpsc::channel::<WireFrame>(OUTBOUND_CHANNEL_CAP);
    store.register_online(&node_id, out_tx.clone());

    let result = loop {
        tokio::select! {
            outbound = out_rx.recv() => match outbound {
                Some(frame) => {
                    if let Err(e) = send_frame(&mut conn, &frame, upload_limiter.as_ref()).await {
                        break Err(e);
                    }
                }
                None => break Ok(()),
            },
            incoming = recv_frame(&mut conn) => match incoming {
                Ok(Some(frame)) => {
                    if let Err(e) = dispatch_authenticated_frame(&node_id, frame, &store, &out_tx).await {
                        break Err(e);
                    }
                }
                Ok(None) => break Ok(()),
                Err(e) => break Err(e),
            }
        }
    };

    store.unregister_online(&node_id, &out_tx);
    result
}

/// Executes the server side of the Ed25519 challenge-response handshake and returns the verified `NodeID`.
async fn perform_server_handshake(
    framed: &mut FrameConn,
    store: &BrokerStore,
    upload_limiter: Option<&Arc<RateLimiter>>,
) -> Result<String, (ProtocolErrorCode, String)> {
    let Some(hello) = recv_frame(framed)
        .await
        .map_err(|e| (ProtocolErrorCode::InvalidHandshake, e))?
    else {
        return Err((
            ProtocolErrorCode::InvalidHandshake,
            "Connection closed before Hello".into(),
        ));
    };

    let (protocol_version, node_id, verifying_key_bytes) = match hello {
        WireFrame::Hello {
            protocol_version,
            node_id,
            verifying_key,
        } => (protocol_version, node_id, verifying_key),
        _ => {
            return Err((
                ProtocolErrorCode::Unauthenticated,
                "Expected Hello as first frame".into(),
            ));
        }
    };

    if protocol_version != PROTOCOL_VERSION {
        return Err((
            ProtocolErrorCode::InvalidHandshake,
            format!("Unsupported protocol version {protocol_version}, expected {PROTOCOL_VERSION}"),
        ));
    }

    let verifying_key = VerifyingKey::from_bytes(&verifying_key_bytes).map_err(|e| {
        (
            ProtocolErrorCode::InvalidHandshake,
            format!("Invalid Ed25519 key: {e}"),
        )
    })?;

    let derived_id = client_id_hex(&verifying_key);
    if derived_id != node_id {
        return Err((
            ProtocolErrorCode::InvalidHandshake,
            "NodeID does not match SHA-256 of presented VerifyingKey".into(),
        ));
    }

    // Issue single-use cryptographic nonce and server timestamp.
    let mut nonce = [0u8; 32];
    OsRng.fill_bytes(&mut nonce);
    let server_timestamp = now_secs();

    send_frame(
        framed,
        &WireFrame::Challenge {
            nonce,
            server_timestamp,
        },
        upload_limiter,
    )
    .await
    .map_err(|e| (ProtocolErrorCode::Internal, e))?;

    let Some(proof) = recv_frame(framed)
        .await
        .map_err(|e| (ProtocolErrorCode::InvalidHandshake, e))?
    else {
        return Err((
            ProtocolErrorCode::InvalidHandshake,
            "Connection closed before AuthProof".into(),
        ));
    };

    let signature_bytes = match proof {
        WireFrame::AuthProof { signature } => signature,
        _ => {
            return Err((
                ProtocolErrorCode::InvalidHandshake,
                "Expected AuthProof frame".into(),
            ));
        }
    };

    let signature = Signature::from_bytes(&signature_bytes);
    let signing_msg = auth_signing_message(&nonce, server_timestamp, &node_id);
    verifying_key
        .verify(&signing_msg, &signature)
        .map_err(|_| {
            (
                ProtocolErrorCode::Unauthorized,
                "Ed25519 challenge signature verification failed".into(),
            )
        })?;

    // Enforce TOFU / key pinning against durable node store.
    store.pin_or_verify_node(&node_id, &verifying_key_bytes)?;

    let (session_token, expires_at) = store.create_session(&node_id);
    let active_folders = store.active_folders_for(&node_id);

    send_frame(
        framed,
        &WireFrame::AuthOk {
            session_token,
            expires_at,
            active_folders,
        },
        upload_limiter,
    )
    .await
    .map_err(|e| (ProtocolErrorCode::Internal, e))?;

    Ok(node_id)
}

/// Routes an already-authenticated client frame to pairing, lifecycle, relay, or catch-up handlers.
async fn dispatch_authenticated_frame(
    node_id: &str,
    frame: WireFrame,
    store: &BrokerStore,
    reply_tx: &mpsc::Sender<WireFrame>,
) -> Result<(), String> {
    match frame {
        WireFrame::Ping { timestamp } => {
            let _ = reply_tx.send(WireFrame::Pong { timestamp }).await;
        }
        WireFrame::Pong { .. } => {}

        // --- Mode A: Invite Token Pairing ---
        WireFrame::CreateInvite { acl, ttl_secs } => {
            match store.create_invite(node_id, acl, ttl_secs) {
                Ok(invite) => {
                    let _ = reply_tx
                        .send(WireFrame::InviteCreated {
                            token: invite.token,
                            folder_id: invite.folder_id,
                            expires_at: invite.expires_at,
                        })
                        .await;
                }
                Err((code, message)) => {
                    let _ = reply_tx.send(WireFrame::Error { code, message }).await;
                }
            }
        }

        WireFrame::RedeemInvite { token } => match store.redeem_invite(node_id, &token) {
            Ok((invite, peers)) => {
                let _ = reply_tx
                    .send(WireFrame::FolderLinked {
                        folder_id: invite.folder_id.clone(),
                        acl: invite.acl,
                        peers: peers.clone(),
                    })
                    .await;

                if invite.creator_node_id != node_id {
                    store.send_to_node(
                        &invite.creator_node_id,
                        WireFrame::FolderLinked {
                            folder_id: invite.folder_id,
                            acl: crate::protocol::wire::FolderAcl::ReadWrite,
                            peers,
                        },
                    );
                }
            }
            Err((code, message)) => {
                let _ = reply_tx.send(WireFrame::Error { code, message }).await;
            }
        },

        // --- Mode B: Scoped Pending Queue Pairing ---
        WireFrame::SetDiscoverable { ttl_secs } => {
            let expires_at = store.set_discoverable(node_id, ttl_secs);
            let _ = reply_tx
                .send(WireFrame::DiscoverableAck { expires_at })
                .await;
        }

        WireFrame::PairRequest {
            target_node_id,
            folder_id,
            acl,
            ttl_secs,
        } => match store.create_pair_request(node_id, &target_node_id, &folder_id, acl, ttl_secs) {
            Ok(rec) => {
                let _ = reply_tx
                    .send(WireFrame::RequestQueued {
                        req_id: rec.req_id.clone(),
                        expires_at: rec.expires_at,
                    })
                    .await;

                let notice = PendingPairNotice {
                    req_id: rec.req_id,
                    from_node_id: rec.from_node_id,
                    folder_id: rec.folder_id,
                    acl: rec.acl,
                    expires_at: rec.expires_at,
                };
                store.send_to_node(&rec.target_node_id, WireFrame::PendingNotice { notice });
            }
            Err((code, message)) => {
                let _ = reply_tx.send(WireFrame::Error { code, message }).await;
            }
        },

        WireFrame::ListPending => {
            let requests = store.list_pending_for(node_id);
            let _ = reply_tx.send(WireFrame::PendingList { requests }).await;
        }

        WireFrame::ApprovePair { req_id } => match store.approve_pair(node_id, &req_id) {
            Ok((rec, peers)) => {
                let _ = reply_tx
                    .send(WireFrame::FolderLinked {
                        folder_id: rec.folder_id.clone(),
                        acl: rec.acl,
                        peers: peers.clone(),
                    })
                    .await;

                if rec.from_node_id != node_id {
                    store.send_to_node(
                        &rec.from_node_id,
                        WireFrame::FolderLinked {
                            folder_id: rec.folder_id,
                            acl: peers
                                .iter()
                                .find(|p| p.node_id == rec.from_node_id)
                                .map(|p| p.acl)
                                .unwrap_or(crate::protocol::wire::FolderAcl::ReadWrite),
                            peers,
                        },
                    );
                }
            }
            Err((code, message)) => {
                let _ = reply_tx.send(WireFrame::Error { code, message }).await;
            }
        },

        WireFrame::RejectPair { req_id } => match store.reject_pair(node_id, &req_id) {
            Ok(rec) => {
                let _ = reply_tx
                    .send(WireFrame::PairRejected { req_id: rec.req_id })
                    .await;
            }
            Err((code, message)) => {
                let _ = reply_tx.send(WireFrame::Error { code, message }).await;
            }
        },

        // --- Lifecycle ---
        WireFrame::Unpair { folder_id } => match store.unpair_member(&folder_id, node_id) {
            Ok(remaining) => {
                let _ = reply_tx
                    .send(WireFrame::FolderUnpaired {
                        folder_id: folder_id.clone(),
                        node_id: node_id.to_string(),
                    })
                    .await;
                for peer_id in remaining {
                    store.send_to_node(
                        &peer_id,
                        WireFrame::FolderUnpaired {
                            folder_id: folder_id.clone(),
                            node_id: node_id.to_string(),
                        },
                    );
                }
            }
            Err((code, message)) => {
                let _ = reply_tx.send(WireFrame::Error { code, message }).await;
            }
        },

        // --- Data Routing & Fan-Out ---
        WireFrame::Mutate { envelope } => {
            if let (Some(new_h), Some(payload_h)) = (&envelope.new_hash, &envelope.payload_ref)
                && new_h != payload_h
            {
                let _ = reply_tx
                    .send(WireFrame::Error {
                        code: ProtocolErrorCode::BadRequest,
                        message: "payload_ref must match new_hash".into(),
                    })
                    .await;
                return Ok(());
            }

            let op_id = envelope.op_id.clone();
            let folder_id = envelope.folder_id.clone();
            match store.record_mutation(node_id, envelope) {
                Ok(applied) => {
                    // Immediate decoupled receipt ACK to sender.
                    let _ = reply_tx
                        .send(WireFrame::ServerAck {
                            folder_id: folder_id.clone(),
                            op_id,
                            rev: applied.envelope.rev,
                        })
                        .await;

                    // Independent per-peer fan-out (excluding origin + WriteOnly already filtered).
                    for (peer_id, _acl) in applied.targets {
                        let delivered = store.send_to_node(
                            &peer_id,
                            WireFrame::ForwardMutate {
                                envelope: applied.envelope.clone(),
                            },
                        );
                        if !delivered {
                            store.mark_peer_needs_sync(&folder_id, &peer_id, true);
                        }
                    }
                }
                Err((code, message)) => {
                    let _ = reply_tx.send(WireFrame::Error { code, message }).await;
                }
            }
        }

        WireFrame::PeerAck { .. } => {
            // Peer confirmed receipt; durable catch-up state is maintained per resume/rev.
        }

        // --- Hybrid Catch-Up & Manifest Reconciliation ---
        WireFrame::Resume {
            folder_id,
            last_seen_rev,
        } => match store.resume_folder(node_id, &folder_id, last_seen_rev) {
            Ok(resp) => {
                let _ = reply_tx.send(resp).await;
            }
            Err((code, message)) => {
                let _ = reply_tx.send(WireFrame::Error { code, message }).await;
            }
        },

        WireFrame::SubmitManifest { folder_id, entries } => {
            match store.build_reconcile_plan(node_id, &folder_id, entries) {
                Ok(plan) => {
                    let _ = reply_tx.send(WireFrame::ReconcilePlanReady { plan }).await;
                }
                Err((code, message)) => {
                    let _ = reply_tx.send(WireFrame::Error { code, message }).await;
                }
            }
        }

        _ => {
            let _ = reply_tx
                .send(WireFrame::Error {
                    code: ProtocolErrorCode::BadRequest,
                    message: "Unexpected client frame".into(),
                })
                .await;
        }
    }
    Ok(())
}
