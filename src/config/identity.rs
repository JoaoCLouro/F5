use ed25519_dalek::{SigningKey, VerifyingKey};
use rand_core::OsRng;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use std::{fs, io, io::Write, path::Path};

/// Returns the result of hashing the public key of a client.
/// Used for fast identification of clients by servers.
pub fn client_id(public_key: &VerifyingKey) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(b"f5-client-id-v1");
    h.update(public_key.as_bytes());
    h.finalize().into()
}

/// Returns the lowercase hex-encoded client identifier derived from `public_key`.
pub fn client_id_hex(public_key: &VerifyingKey) -> String {
    let digest = client_id(public_key);
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

/// Loads an existing signing key from the specified path
/// or generates a new one if the file does not exist.
pub fn load_or_create_key(path: &Path) -> io::Result<SigningKey> {
    if path.exists() {
        let bytes = fs::read(path)?;
        let arr: [u8; 32] = bytes
            .try_into()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad key file"))?;
        return Ok(SigningKey::from_bytes(&arr));
    }
    let key = SigningKey::generate(&mut OsRng);
    write_private(path, &key.to_bytes())?;
    Ok(key)
}

#[cfg(unix)]
fn write_private(path: &Path, data: &[u8]) -> io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = fs::OpenOptions::new()
        .write(true)
        .create_new(true) // refuses to overwrite an existing key
        .mode(0o600) // owner-only
        .open(path)?;
    f.write_all(data)
}

#[cfg(not(unix))]
fn write_private(path: &Path, data: &[u8]) -> io::Result<()> {
    fs::write(path, data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn load_or_create_key_persists_and_derives_deterministic_client_id() {
        let dir = tempdir().unwrap();
        let key_path = dir.path().join("client.key");

        let created = load_or_create_key(&key_path).unwrap();
        let reloaded = load_or_create_key(&key_path).unwrap();
        assert_eq!(created.to_bytes(), reloaded.to_bytes());
        assert_eq!(
            client_id(&created.verifying_key()),
            client_id(&reloaded.verifying_key())
        );
    }
}
