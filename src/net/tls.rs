//! TLS 1.3 configuration, certificate loading, self-signed certificate generation,
//! and HTTPS serving helpers for the broker server and client sessions.
//!
//! All server acceptors and client connectors created here restrict protocol negotiation
//! strictly to TLS 1.3 using the `ring` crypto provider.

use crate::error::SyncerError;
use axum::Router;
use hyper::service::Service as _;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use hyper_util::service::TowerToHyperService;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use std::fs;
use std::io::Write as _;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use tokio::net::TcpListener;
use tokio_rustls::{TlsAcceptor, TlsConnector};

static CRYPTO_PROVIDER_INIT: OnceLock<()> = OnceLock::new();

/// Installs the `ring` rustls crypto provider once per process.
#[allow(deprecated)]
pub fn ensure_crypto_provider() {
    CRYPTO_PROVIDER_INIT.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// Loads a TLS 1.3-only `TlsAcceptor` from PEM-encoded certificate chain and private key files.
pub fn load_tls_acceptor(cert_path: &Path, key_path: &Path) -> Result<TlsAcceptor, SyncerError> {
    let cert_pem = fs::read(cert_path).map_err(|e| {
        SyncerError::Config(format!("Failed to read TLS cert {:?}: {e}", cert_path))
    })?;
    let key_pem = fs::read(key_path)
        .map_err(|e| SyncerError::Config(format!("Failed to read TLS key {:?}: {e}", key_path)))?;
    build_tls_acceptor_from_pem(&cert_pem, &key_pem)
}

/// Builds a TLS 1.3-only `TlsAcceptor` directly from PEM-encoded bytes.
pub fn build_tls_acceptor_from_pem(
    cert_pem: &[u8],
    key_pem: &[u8],
) -> Result<TlsAcceptor, SyncerError> {
    ensure_crypto_provider();
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| SyncerError::Config(format!("Invalid TLS certificate PEM: {e}")))?;
    if certs.is_empty() {
        return Err(SyncerError::Config(
            "TLS certificate PEM contains no certificates".into(),
        ));
    }
    let key = PrivateKeyDer::from_pem_slice(key_pem)
        .map_err(|e| SyncerError::Config(format!("Invalid TLS private key PEM: {e}")))?;

    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| SyncerError::Config(format!("Failed to configure TLS 1.3 server: {e}")))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| SyncerError::Config(format!("Failed to load TLS cert/key pair: {e}")))?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// Builds a TLS 1.3-only rustls `ClientConfig`, trusting either a custom CA PEM file
/// (when `ca_cert_pem` is provided) or the bundled Mozilla `webpki-roots`.
pub fn build_tls_client_config(
    ca_cert_pem: Option<&[u8]>,
) -> Result<Arc<ClientConfig>, SyncerError> {
    ensure_crypto_provider();
    let mut roots = RootCertStore::empty();
    match ca_cert_pem {
        Some(pem) => {
            let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(pem)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| SyncerError::Config(format!("Invalid CA certificate PEM: {e}")))?;
            if certs.is_empty() {
                return Err(SyncerError::Config(
                    "CA certificate PEM contains no certificates".into(),
                ));
            }
            for cert in certs {
                roots.add(cert).map_err(|e| {
                    SyncerError::Config(format!("Failed to add CA cert to root store: {e}"))
                })?;
            }
        }
        None => {
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
    }

    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| SyncerError::Config(format!("Failed to configure TLS 1.3 client: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

/// Loads a TLS 1.3-only `TlsConnector`, optionally trusting a custom CA PEM file on disk.
pub fn load_tls_connector(ca_cert_path: Option<&Path>) -> Result<TlsConnector, SyncerError> {
    let ca_pem =
        match ca_cert_path {
            Some(path) => Some(fs::read(path).map_err(|e| {
                SyncerError::Config(format!("Failed to read CA cert {:?}: {e}", path))
            })?),
            None => None,
        };
    Ok(TlsConnector::from(build_tls_client_config(
        ca_pem.as_deref(),
    )?))
}

/// Parses a host string (IP address or DNS name) into a rustls `ServerName`.
pub fn parse_server_name(host: &str) -> Result<ServerName<'static>, SyncerError> {
    let trimmed = host.trim().trim_start_matches('[').trim_end_matches(']');
    ServerName::try_from(trimmed.to_string())
        .map_err(|e| SyncerError::Config(format!("Invalid TLS server name '{host}': {e}")))
}

/// Generates a self-signed X.509 certificate and PKCS#8 private key in PEM format
/// valid for the given subject alternative names (hostnames and/or IP strings).
pub fn generate_self_signed_pem(sans: Vec<String>) -> Result<(Vec<u8>, Vec<u8>), SyncerError> {
    let certified = rcgen::generate_simple_self_signed(sans)
        .map_err(|e| SyncerError::Config(format!("Failed to generate self-signed cert: {e}")))?;
    let cert_pem = certified.cert.pem().into_bytes();
    let key_pem = certified.signing_key.serialize_pem().into_bytes();
    Ok((cert_pem, key_pem))
}

/// Ensures `cert_path` and `key_path` exist, generating a self-signed pair (key mode `0o600`
/// on Unix) when either file is missing.
pub fn ensure_server_tls_files(
    cert_path: &Path,
    key_path: &Path,
    sans: Vec<String>,
) -> Result<(), SyncerError> {
    if cert_path.exists() && key_path.exists() {
        return Ok(());
    }
    let (cert_pem, key_pem) = generate_self_signed_pem(sans)?;
    if let Some(parent) = cert_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    if let Some(parent) = key_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    fs::write(cert_path, cert_pem)?;
    write_private_key(key_path, &key_pem)?;
    Ok(())
}

/// Writes a private key PEM with owner-only permissions (`0o600`) on Unix.
#[cfg(unix)]
fn write_private_key(path: &Path, data: &[u8]) -> Result<(), SyncerError> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    f.write_all(data)?;
    Ok(())
}

/// Writes a private key PEM on non-Unix platforms.
#[cfg(not(unix))]
fn write_private_key(path: &Path, data: &[u8]) -> Result<(), SyncerError> {
    fs::write(path, data)?;
    Ok(())
}

/// Serves an Axum `Router` (including HTTP/1.1 blob endpoints and WebSocket `/ws` upgrades)
/// over TLS 1.3 on a single TCP listener.
pub async fn serve_axum_tls(listener: TcpListener, app: Router, acceptor: TlsAcceptor) {
    // Router is cloned per connection; peer_addr is injected as ConnectInfo for LAN/WAN classification.
    loop {
        let (stream, peer_addr) = match listener.accept().await {
            Ok(pair) => pair,
            Err(e) => {
                eprintln!("TLS accept error: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                continue;
            }
        };

        let acceptor = acceptor.clone();
        let app = app.clone();
        tokio::spawn(async move {
            let tls_stream = match acceptor.accept(stream).await {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("TLS handshake failed: {e}");
                    return;
                }
            };
            let io = TokioIo::new(tls_stream);
            let router = TowerToHyperService::new(app);
            let service = hyper::service::service_fn(
                move |mut req: hyper::Request<hyper::body::Incoming>| {
                    req.extensions_mut()
                        .insert(axum::extract::ConnectInfo(peer_addr));
                    router.call(req)
                },
            );
            if let Err(e) = AutoBuilder::new(TokioExecutor::new())
                .serve_connection_with_upgrades(io, service)
                .await
            {
                eprintln!("HTTPS/WSS connection error: {e}");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn self_signed_pem_builds_tls13_acceptor_and_connector() {
        let (cert_pem, key_pem) =
            generate_self_signed_pem(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
        assert!(build_tls_acceptor_from_pem(&cert_pem, &key_pem).is_ok());
        assert!(build_tls_client_config(Some(&cert_pem)).is_ok());
        assert!(build_tls_client_config(None).is_ok());
    }

    #[test]
    fn invalid_pem_is_rejected() {
        assert!(build_tls_acceptor_from_pem(b"not a cert", b"not a key").is_err());
        assert!(build_tls_client_config(Some(b"not a ca")).is_err());
    }

    #[test]
    fn ensure_server_tls_files_creates_and_reuses_owner_only_key() {
        let dir = tempdir().unwrap();
        let cert = dir.path().join("server.crt");
        let key = dir.path().join("server.key");

        ensure_server_tls_files(&cert, &key, vec!["127.0.0.1".into()]).unwrap();
        let first_cert = fs::read(&cert).unwrap();
        assert!(!first_cert.is_empty());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&key).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Calling again must reuse existing files without regenerating
        ensure_server_tls_files(&cert, &key, vec!["127.0.0.1".into()]).unwrap();
        assert_eq!(fs::read(&cert).unwrap(), first_cert);
        assert!(load_tls_acceptor(&cert, &key).is_ok());
        assert!(load_tls_connector(Some(&cert)).is_ok());
    }

    #[test]
    fn parse_server_name_handles_ipv4_ipv6_and_dns() {
        assert!(parse_server_name("127.0.0.1").is_ok());
        assert!(parse_server_name("[::1]").is_ok());
        assert!(parse_server_name("sync.example.com").is_ok());
        assert!(parse_server_name("").is_err());
    }
}
