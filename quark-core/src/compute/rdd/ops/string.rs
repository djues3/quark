use crate::compute::rdd::ops::serialized::SerializedOp;
use crate::compute::traits::{FilterFn, FlatMapFn, MapFn, SerializableOp};

#[derive(Clone, Debug, Default)]
pub struct ToUpperCase;

impl MapFn<String, String> for ToUpperCase {
    fn apply(&self, item: String) -> String {
        item.to_uppercase()
    }
}

impl SerializableOp for ToUpperCase {
    fn to_serialized_op(&self) -> SerializedOp {
        SerializedOp::ToUpperCase
    }
}

#[derive(Clone, Debug, Default)]
pub struct ToLowerCase;

impl MapFn<String, String> for ToLowerCase {
    fn apply(&self, item: String) -> String {
        item.to_lowercase()
    }
}

impl SerializableOp for ToLowerCase {
    fn to_serialized_op(&self) -> SerializedOp {
        SerializedOp::ToLowerCase
    }
}

pub struct Split {
    pub delimiter: String,
}

impl FlatMapFn<String, String> for Split {
    fn apply(&self, item: String) -> impl Iterator<Item = String> {
        item.split(&self.delimiter)
            .map(std::string::ToString::to_string)
            .collect::<Vec<String>>()
            .into_iter()
    }
}

impl SerializableOp for Split {
    fn to_serialized_op(&self) -> SerializedOp {
        SerializedOp::Split {
            delimiter: self.delimiter.clone(),
        }
    }
}

pub struct Length;

impl MapFn<String, u64> for Length {
    fn apply(&self, item: String) -> u64 {
        item.len() as u64
    }
}

impl SerializableOp for Length {
    fn to_serialized_op(&self) -> SerializedOp {
        SerializedOp::Length
    }
}
#[derive(Clone, Debug, Default)]
pub struct IsNotEmpty;

impl FilterFn<String> for IsNotEmpty {
    fn apply(&self, item: String) -> bool {
        !item.is_empty()
    }
}

impl SerializableOp for IsNotEmpty {
    fn to_serialized_op(&self) -> SerializedOp {
        SerializedOp::IsNotEmpty
    }
}
