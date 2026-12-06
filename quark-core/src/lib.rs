pub mod block_offset;
pub mod error;
pub mod net;
pub mod tracing;

/// Computes the CRC32 integrity checksum for a transferred block chunk.
#[must_use]
pub fn chunk_checksum(data: &[u8]) -> Vec<u8> {
    crc32fast::hash(data).to_le_bytes().to_vec()
}

/// Verifies a transferred block chunk against its CRC32 checksum.
#[must_use]
pub fn verify_chunk_checksum(data: &[u8], checksum: &[u8]) -> bool {
    checksum == crc32fast::hash(data).to_le_bytes()
}

pub mod proto {
    pub mod coordinator {
        tonic::include_proto!("coordinator");

        impl BlockId {
            #[must_use]
            pub fn from_uuid(uuid: uuid::Uuid) -> Self {
                let (high, low) = uuid.as_u64_pair();
                Self { high, low }
            }

            #[must_use]
            pub fn to_uuid(&self) -> uuid::Uuid {
                uuid::Uuid::from_u64_pair(self.high, self.low)
            }
        }
    }
    pub mod worker {
        tonic::include_proto!("worker");
    }

    pub use coordinator::*;
    pub use worker::*;
}
