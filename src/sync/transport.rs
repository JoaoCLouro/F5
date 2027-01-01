use crate::error::SyncerError;
use std::path::Path;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Delivers serialized `RequestAction` bytes to a peer HTTP endpoint (`POST /load`
/// by default, or an explicit path such as `http://host:port/send`), or mirrors
/// locally when `destination` is a filesystem path.
///
/// HTTP payloads are sent as compressed wire-encoded rkyv bytes when beneficial.
pub async fn send_to_destination(
    destination: &str,
    abs_source: &Path,
    rel_path: &str,
    payload: &[u8],
) -> Result<(), SyncerError> {
    if let Some(target) = destination.strip_prefix("http://") {
        return post_rkyv_http(target, payload).await;
    }

    let dst_file = Path::new(destination).join(rel_path);
    let src_file = abs_source.to_path_buf();
    tokio::task::spawn_blocking(move || -> Result<(), SyncerError> {
        if src_file.exists() {
            if let Some(parent) = dst_file.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| SyncerError::Daemon(format!("Failed to create dir: {e}")))?;
            }
            std::fs::copy(&src_file, &dst_file)
                .map_err(|e| SyncerError::Daemon(format!("Failed to copy file: {e}")))?;
        } else if dst_file.exists() {
            std::fs::remove_file(&dst_file)
                .map_err(|e| SyncerError::Daemon(format!("Failed to remove file: {e}")))?;
        }
        Ok(())
    })
    .await
    .map_err(|e| SyncerError::Daemon(format!("Local sync task panicked: {e}")))?
}

/// Sends serialized `RequestAction` bytes over HTTP/1.1 to a peer endpoint.
pub async fn post_rkyv_http(target: &str, payload: &[u8]) -> Result<(), SyncerError> {
    let (authority, route) = parse_http_target(target);

    let mut stream = TcpStream::connect(authority)
        .await
        .map_err(|e| SyncerError::Daemon(format!("Failed to connect to peer {authority}: {e}")))?;

    let header = format!(
        "POST {route} HTTP/1.1\r\n\
         Host: {authority}\r\n\
         Content-Type: application/octet-stream\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n",
        payload.len()
    );

    stream
        .write_all(header.as_bytes())
        .await
        .map_err(|e| SyncerError::Daemon(format!("Failed to write HTTP header: {e}")))?;
    stream
        .write_all(payload)
        .await
        .map_err(|e| SyncerError::Daemon(format!("Failed to write HTTP payload: {e}")))?;
    stream
        .flush()
        .await
        .map_err(|e| SyncerError::Daemon(format!("Failed to flush HTTP stream: {e}")))?;

    let mut response = Vec::with_capacity(256);
    stream
        .read_to_end(&mut response)
        .await
        .map_err(|e| SyncerError::Daemon(format!("Failed to read HTTP response: {e}")))?;

    let status_line = std::str::from_utf8(&response)
        .ok()
        .and_then(|s| s.lines().next())
        .unwrap_or("<invalid HTTP response>");

    if status_line.starts_with("HTTP/1.1 200")
        || status_line.starts_with("HTTP/1.1 201")
        || status_line.starts_with("HTTP/1.1 202")
        || status_line.starts_with("HTTP/1.1 204")
    {
        Ok(())
    } else {
        Err(SyncerError::Daemon(format!(
            "Peer {authority}{route} rejected batch: {status_line}"
        )))
    }
}

fn parse_http_target(target: &str) -> (&str, String) {
    match target.split_once('/') {
        Some((host, path)) if !path.is_empty() => (host, format!("/{path}")),
        Some((host, _)) => (host, "/load".to_string()),
        None => (target, "/load".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn parse_http_target_defaults_to_load_route() {
        assert_eq!(
            parse_http_target("127.0.0.1:3000"),
            ("127.0.0.1:3000", "/load".to_string())
        );
        assert_eq!(
            parse_http_target("127.0.0.1:3000/"),
            ("127.0.0.1:3000", "/load".to_string())
        );
        assert_eq!(
            parse_http_target("127.0.0.1:3000/custom"),
            ("127.0.0.1:3000", "/custom".to_string())
        );
    }

    #[tokio::test]
    async fn post_rkyv_http_handles_rejected_status_codes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            // Read the whole request: closing with unread bytes resets the connection.
            let mut request = Vec::new();
            let mut buf = [0u8; 512];
            while !request.ends_with(b"bad") {
                let n = stream.read(&mut buf).await.unwrap();
                assert!(n > 0, "client closed before sending the body");
                request.extend_from_slice(&buf[..n]);
            }
            let _ = stream
                .write_all(
                    b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
        });

        let err = post_rkyv_http(&addr.to_string(), b"bad")
            .await
            .expect_err("expected 400 response to return Err");
        assert!(err.to_string().contains("400 Bad Request"), "got: {err}");
    }
}
