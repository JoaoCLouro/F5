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
        rkyv::from_bytes::<T, RkyvError>(&aligned)
            .map_err(|e| format!("Invalid rkyv archive: {e}"))
    }
}

/// Serializes a value into an `rkyv` aligned byte buffer.
pub fn encode_rkyv<T>(value: &T) -> Result<AlignedVec, String>
where
    T: for<'a> Serialize<HighSerializer<AlignedVec, ArenaHandle<'a>, RkyvError>>,
{
    rkyv::to_bytes::<RkyvError>(value).map_err(|e| format!("Failed to serialize archive: {e}"))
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
