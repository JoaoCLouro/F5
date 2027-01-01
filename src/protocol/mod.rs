pub mod ipc;
pub mod sync;
pub mod wire;

use rkyv::{
    Archive, Portable, Serialize,
    api::high::{HighDeserializer, HighSerializer, HighValidator},
    bytecheck::CheckBytes,
    rancor::Error as RkyvError,
    ser::allocator::ArenaHandle,
    util::AlignedVec,
};

/// Magic prefix for compressed wire payloads (`F5Z1` = f5 + zstd/lz4 v1 marker).
const WIRE_COMPRESS_MAGIC: &[u8; 4] = b"F5Z1";
/// Do not attempt compression for tiny payloads where overhead dominates.
const WIRE_COMPRESS_MIN_LEN: usize = 128;

/// Validates and deserializes an `rkyv` payload, copying into a 16-byte aligned buffer
/// only when the input slice is not already aligned.
pub fn decode_rkyv<T>(bytes: &[u8]) -> Result<T, String>
where
    T: Archive,
    T::Archived: Portable + for<'a> CheckBytes<HighValidator<'a, RkyvError>>,
    T::Archived: rkyv::Deserialize<T, HighDeserializer<RkyvError>>,
{
    if bytes.as_ptr().align_offset(16) == 0 {
        rkyv::from_bytes::<T, RkyvError>(bytes).map_err(|e| format!("Invalid rkyv archive: {e}"))
    } else {
        let mut aligned = AlignedVec::<16>::with_capacity(bytes.len());
        aligned.extend_from_slice(bytes);
        rkyv::from_bytes::<T, RkyvError>(&aligned).map_err(|e| format!("Invalid rkyv archive: {e}"))
    }
}

/// Serializes a value into an `rkyv` aligned byte buffer.
pub fn encode_rkyv<T>(value: &T) -> Result<AlignedVec, String>
where
    T: for<'a> Serialize<HighSerializer<AlignedVec, ArenaHandle<'a>, RkyvError>>,
{
    rkyv::to_bytes::<RkyvError>(value).map_err(|e| format!("Failed to serialize archive: {e}"))
}

/// Encodes a value as `rkyv` and compresses it for wire transport when beneficial.
/// Format: `F5Z1` + u32le(uncompressed_len) + lz4_block(compressed_rkyv).
/// Falls back to raw rkyv bytes when compression is not beneficial.
pub fn encode_wire_rkyv<T>(value: &T) -> Result<Vec<u8>, String>
where
    T: for<'a> Serialize<HighSerializer<AlignedVec, ArenaHandle<'a>, RkyvError>>,
{
    let raw = encode_rkyv(value)?;
    if raw.len() < WIRE_COMPRESS_MIN_LEN {
        return Ok(raw.into_vec());
    }

    let compressed = lz4_flex::block::compress(&raw);
    // Store only when it actually saves space (include 8-byte header overhead).
    if compressed.len() + 8 >= raw.len() {
        return Ok(raw.into_vec());
    }

    let mut out = Vec::with_capacity(8 + compressed.len());
    out.extend_from_slice(WIRE_COMPRESS_MAGIC);
    out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
    out.extend_from_slice(&compressed);
    Ok(out)
}

/// Decodes a wire payload produced by [`encode_wire_rkyv`], accepting both compressed
/// (`F5Z1` header) and legacy raw-rkyv payloads. Decompressed size is bounded to
/// `max_uncompressed` to prevent compression-bomb amplification.
pub fn decode_wire_rkyv<T>(bytes: &[u8], max_uncompressed: usize) -> Result<T, String>
where
    T: Archive,
    T::Archived: Portable + for<'a> CheckBytes<HighValidator<'a, RkyvError>>,
    T::Archived: rkyv::Deserialize<T, HighDeserializer<RkyvError>>,
{
    if bytes.starts_with(WIRE_COMPRESS_MAGIC) {
        if bytes.len() < 8 {
            return Err("Compressed wire payload is truncated".into());
        }
        let uncompressed_len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        if uncompressed_len > max_uncompressed {
            return Err(format!(
                "Compressed wire payload too large: {uncompressed_len} bytes (max {max_uncompressed})"
            ));
        }
        let decompressed = lz4_flex::block::decompress(&bytes[8..], uncompressed_len)
            .map_err(|e| format!("Failed to decompress wire payload: {e}"))?;
        if decompressed.len() != uncompressed_len {
            return Err(format!(
                "Decompressed wire payload size mismatch: expected {uncompressed_len}, got {}",
                decompressed.len()
            ));
        }
        return decode_rkyv::<T>(&decompressed);
    }

    // Legacy/raw rkyv payload.
    if bytes.len() > max_uncompressed {
        return Err(format!(
            "Wire payload too large: {} bytes (max {max_uncompressed})",
            bytes.len()
        ));
    }
    decode_rkyv::<T>(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::ipc::{ControlRequest, ControlResponse};

    #[test]
    fn decode_rkyv_handles_aligned_unaligned_and_corrupt_slices() {
        let resp = ControlResponse::Ok("hello".to_string());
        let encoded = encode_rkyv(&resp).unwrap();

        let decoded_aligned: ControlResponse = decode_rkyv(&encoded).unwrap();
        assert!(matches!(decoded_aligned, ControlResponse::Ok(ref m) if m == "hello"));

        // Shift slice by 1 byte in memory while keeping valid payload bytes
        let mut padded = vec![0u8; encoded.len() + 1];
        padded[1..].copy_from_slice(&encoded);
        let decoded_unaligned: ControlResponse = decode_rkyv(&padded[1..]).unwrap();
        assert!(matches!(decoded_unaligned, ControlResponse::Ok(ref m) if m == "hello"));

        assert!(decode_rkyv::<ControlRequest>(b"not-valid-rkyv").is_err());
    }
}
