pub mod block_offset;
pub mod error;
pub mod net;
pub mod tracing;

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
