use std::sync::Arc;

use arrow::datatypes as arrow;

pub type Schema = arrow::SchemaRef;

/// Canonical Arrow representation for [`quark_plan::DataType::Timestamp`]:
/// UTC-naive microseconds since the Unix epoch.
pub const TIMESTAMP_DATA_TYPE: arrow::DataType =
    arrow::DataType::Timestamp(arrow::TimeUnit::Microsecond, None);

/// Converts a [`quark_plan::Schema`] into an [`arrow::datatypes::SchemaRef`]
pub fn to_arrow_schema(schema: &quark_plan::Schema) -> arrow::SchemaRef {
    schema.to_arrow_schema()
}

pub trait SchemaExt {
    /// Converts a [`quark_plan::Schema`] into an [`arrow::datatypes::SchemaRef`]
    fn to_arrow_schema(&self) -> arrow::SchemaRef;
}

impl SchemaExt for quark_plan::Schema {
    fn to_arrow_schema(&self) -> arrow::SchemaRef {
        Arc::new(arrow::Schema::new(
            self.fields
                .iter()
                .map(|f| f.to_arrow_field())
                .collect::<arrow::Fields>(),
        ))
    }
}

trait FieldExt {
    fn to_arrow_field(&self) -> arrow::Field;
}

impl FieldExt for quark_plan::Field {
    fn to_arrow_field(&self) -> arrow::Field {
        arrow::Field::new(
            &self.name,
            self.data_type.to_arrow_data_type(),
            self.nullable,
        )
    }
}

trait DataTypeExt {
    fn to_arrow_data_type(&self) -> arrow::DataType;
}

impl DataTypeExt for quark_plan::DataType {
    fn to_arrow_data_type(&self) -> arrow::DataType {
        match self {
            quark_plan::DataType::Utf8 => arrow::DataType::Utf8,
            quark_plan::DataType::Int64 => arrow::DataType::Int64,
            quark_plan::DataType::Float64 => arrow::DataType::Float64,
            quark_plan::DataType::Boolean => arrow::DataType::Boolean,
            quark_plan::DataType::Timestamp => TIMESTAMP_DATA_TYPE,
        }
    }
}
