use std::borrow::Cow;

use crate::Value;

/// A decoded row: field names paired with values, in schema order. Field
/// names borrow the plan/schema (they are pure duplicates of it) and string
/// values borrow the input buffer wherever decoding allowed it.
#[derive(Clone, Debug, Default)]
pub struct Row<'a>(Vec<(&'a str, Value<'a>)>);

impl<'a> Row<'a> {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self(Vec::with_capacity(capacity))
    }

    pub(crate) fn line(line: Cow<'a, str>) -> Self {
        Self(vec![("line", Value::Utf8(line))])
    }

    pub(crate) fn get(&self, name: &str) -> Option<&Value<'a>> {
        self.0
            .iter()
            .find_map(|(field, value)| (*field == name).then_some(value))
    }

    pub(crate) fn insert(&mut self, name: &'a str, value: Value<'a>) {
        if let Some((_, existing)) = self.0.iter_mut().find(|(field, _)| *field == name) {
            *existing = value;
        } else {
            self.0.push((name, value));
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&'a str, &Value<'a>)> {
        self.0.iter().map(|(name, value)| (*name, value))
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &Value<'a>> {
        self.0.iter().map(|(_, value)| value)
    }

    pub(crate) fn into_values(self) -> impl Iterator<Item = Value<'a>> {
        self.0.into_iter().map(|(_, value)| value)
    }
}
