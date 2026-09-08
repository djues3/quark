use crate::backend::QuarkBuilder;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct QuarkConfig {
    pub coordinator_url: String,
    pub root: String,
}

impl opendal_core::Configurator for QuarkConfig {
    type Builder = QuarkBuilder;

    fn into_builder(self) -> Self::Builder {
        QuarkBuilder { config: self }
    }
}
