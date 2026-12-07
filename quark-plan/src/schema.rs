use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::{PlanError, Result};

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum DataType {
    Utf8,
    Int64,
    Float64,
    Boolean,
    /// UTC-naive timestamp with microsecond precision (microseconds since Unix epoch).
    Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Field {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Schema {
    pub fields: Vec<Field>,
}

impl Field {
    #[must_use]
    pub fn new(name: impl Into<String>, data_type: DataType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable,
        }
    }
}

impl Schema {
    pub fn new(fields: impl IntoIterator<Item = Field>) -> Result<Self> {
        let mut names = HashSet::new();
        let fields = fields.into_iter().collect::<Vec<_>>();

        for field in &fields {
            if !names.insert(field.name.as_str()) {
                return Err(PlanError::DuplicateField(field.name.clone()));
            }
        }

        Ok(Self { fields })
    }

    #[must_use]
    pub fn empty() -> Self {
        Self { fields: Vec::new() }
    }

    #[must_use]
    pub fn fields(&self) -> &[Field] {
        &self.fields
    }

    #[must_use]
    pub fn field(&self, name: &str) -> Option<&Field> {
        self.fields.iter().find(|field| field.name == name)
    }

    #[must_use]
    pub fn has_field(&self, name: &str) -> bool {
        self.field(name).is_some()
    }

    pub fn push_unique(&mut self, field: Field) -> Result<()> {
        if self.has_field(&field.name) {
            return Err(PlanError::DuplicateField(field.name));
        }

        self.fields.push(field);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_accepts_unique_fields() {
        let schema = Schema::new([
            Field::new("name", DataType::Utf8, false),
            Field::new("count", DataType::Int64, true),
        ])
        .unwrap();

        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field("name").unwrap().data_type, DataType::Utf8);
        assert!(schema.has_field("count"));
        assert!(!schema.has_field("missing"));
    }

    #[test]
    fn schema_rejects_duplicate_fields() {
        let error = Schema::new([
            Field::new("line", DataType::Utf8, false),
            Field::new("line", DataType::Boolean, true),
        ])
        .unwrap_err();

        assert_eq!(error, PlanError::DuplicateField("line".to_string()));
    }

    #[test]
    fn push_unique_rejects_duplicate_fields() {
        let mut schema = Schema::empty();
        schema
            .push_unique(Field::new("line", DataType::Utf8, false))
            .unwrap();

        let error = schema
            .push_unique(Field::new("line", DataType::Utf8, false))
            .unwrap_err();

        assert_eq!(error, PlanError::DuplicateField("line".to_string()));
    }
}
