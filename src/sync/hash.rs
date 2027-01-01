use crate::error::SyncerError;
use crate::protocol::wire::BLOB_CHUNK_SIZE;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use std::fs::File;
use std::io::{BufReader, Read, Seek};
use std::path::Path;

/// Computes the SHA-256 hash of a byte slice and returns it as lowercase hex.
pub fn sha256_bytes(bytes: &[u8]) -> String {
    format_digest(Sha256::digest(bytes))
}

/// Computes the SHA-256 hash of a file on disk using buffered 8 KiB reads.
pub fn sha256_file(path: &Path) -> Result<String, SyncerError> {
    let file = File::open(path).map_err(SyncerError::Io)?;
    let mut reader = BufReader::new(file);
    let mut hasher = Sha256::new();
    let mut buffer = [0; 8192];

    loop {
        let bytes_read = reader.read(&mut buffer).map_err(SyncerError::Io)?;
        if bytes_read == 0 {
            break;
        }
        hasher.update(&buffer[..bytes_read]);
    }

    Ok(format_digest(hasher.finalize()))
}

/// Computes the domain-separated SHA-256 digest of a single blob chunk.
///
/// Binding the digest to the whole-file identity, chunk index, and chunk length prevents
/// chunks from being substituted across blobs or positions.
pub fn chunk_hash(blob_hash: &str, index: usize, bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"f5-blob-chunk-v1");
    hasher.update(blob_hash.as_bytes());
    hasher.update((index as u64).to_be_bytes());
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
    format_digest(hasher.finalize())
}

/// Streams a reader to compute its whole-file SHA-256 identity, per-chunk hashes,
/// and byte length using bounded 1 MiB chunk buffers.
pub fn hash_reader_chunks<R: Read + Seek>(
    reader: &mut R,
    expected_size: u64,
) -> Result<(String, Vec<String>, u64), SyncerError> {
    if expected_size as usize > crate::protocol::wire::MAX_BLOB_SIZE {
        return Err(SyncerError::ValidationError(
            "Blob exceeds maximum size".into(),
        ));
    }

    // Pass 1: whole-file SHA-256 over the exact byte stream.
    let mut whole = Sha256::new();
    let mut read_buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = reader.read(&mut read_buf)?;
        if n == 0 {
            break;
        }
        whole.update(&read_buf[..n]);
        total += n as u64;
        if total as usize > crate::protocol::wire::MAX_BLOB_SIZE {
            return Err(SyncerError::ValidationError(
                "Blob exceeds maximum size".into(),
            ));
        }
    }
    if total != expected_size {
        return Err(SyncerError::ValidationError(format!(
            "Blob size changed during hashing: expected {expected_size}, got {total}"
        )));
    }
    let whole_hash = format_digest(whole.finalize());

    // Pass 2: domain-separated chunk hashes (bound to whole_hash) with a 1 MiB buffer.
    reader.rewind()?;
    let mut chunk_hashes = Vec::new();
    let mut chunk_buf = Vec::with_capacity(BLOB_CHUNK_SIZE);
    loop {
        let n = reader.read(&mut read_buf)?;
        if n == 0 {
            break;
        }
        let mut slice = &read_buf[..n];
        while !slice.is_empty() {
            let room = BLOB_CHUNK_SIZE - chunk_buf.len();
            let take = room.min(slice.len());
            chunk_buf.extend_from_slice(&slice[..take]);
            slice = &slice[take..];
            if chunk_buf.len() == BLOB_CHUNK_SIZE {
                chunk_hashes.push(chunk_hash(&whole_hash, chunk_hashes.len(), &chunk_buf));
                chunk_buf.clear();
            }
        }
    }
    if !chunk_buf.is_empty() {
        chunk_hashes.push(chunk_hash(&whole_hash, chunk_hashes.len(), &chunk_buf));
    }

    Ok((whole_hash, chunk_hashes, total))
}

/// Streams a file to compute its whole-file SHA-256 identity, per-chunk hashes,
/// and byte length using bounded 1 MiB chunk buffers.
pub fn hash_file_chunks(path: &Path) -> Result<(String, Vec<String>, u64), SyncerError> {
    let size = std::fs::metadata(path)?.len();
    let mut file = File::open(path)?;
    hash_reader_chunks(&mut file, size)
}

/// Formats a 32-byte SHA-256 digest as lowercase hex.
pub fn format_sha256_digest(digest: impl IntoIterator<Item = u8>) -> String {
    format_digest(digest)
}

fn format_digest(digest: impl IntoIterator<Item = u8>) -> String {
    let mut hex = String::with_capacity(64);
    for byte in digest {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn sha256_bytes_produces_expected_hex() {
        assert_eq!(
            sha256_bytes(b"hello"),
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
    }

    #[test]
    fn sha256_file_produces_expected_hex() {
        let mut temp_file = NamedTempFile::new().expect("Failed to create temp file");
        write!(temp_file, "hello world").expect("Failed to write buffer");
        assert_eq!(
            sha256_file(temp_file.path()).unwrap(),
            "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9"
        );
    }

    #[test]
    fn chunk_hash_is_domain_separated_and_hash_file_chunks_matches_whole_file() {
        let data = vec![0xABu8; BLOB_CHUNK_SIZE + 123];
        let mut temp_file = NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut temp_file, &data).unwrap();
        temp_file.flush().unwrap();

        let (hash, chunks, size) = hash_file_chunks(temp_file.path()).unwrap();
        assert_eq!(hash, sha256_bytes(&data));
        assert_eq!(size, data.len() as u64);
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0], chunk_hash(&hash, 0, &data[..BLOB_CHUNK_SIZE]));
        assert_eq!(chunks[1], chunk_hash(&hash, 1, &data[BLOB_CHUNK_SIZE..]));
        assert_ne!(chunks[0], sha256_bytes(&data[..BLOB_CHUNK_SIZE]));
        assert_ne!(chunks[0], chunk_hash(&hash, 1, &data[..BLOB_CHUNK_SIZE]));
    }
}
