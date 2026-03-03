#![allow(
    clippy::missing_errors_doc,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap
)]

pub mod compute;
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

    pub mod compute {
        tonic::include_proto!("compute");
    }

    pub use compute::*;
    pub use coordinator::*;
    pub use worker::*;
}
