use crate::{
    Result, columnar_value::ColumnarValue, physical_expr::PhysicalExpression, schema::Schema,
};

#[derive(Debug, PartialEq, Eq, Hash, Clone)]
pub struct Column {
    name: String,
    index: usize,
}

impl Column {
    pub fn new(name: &str, index: usize) -> Self {
        Self {
            name: name.to_owned(),
            index,
        }
    }

    pub fn new_with_schema(name: &str, schema: Schema) -> Result<Self> {
        Ok(Self::new(name, schema.index_of(name)?))
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn index(&self) -> usize {
        self.index
    }

    fn bounds_check(&self, schema: &Schema) -> Result<()> {
        if self.index < schema.fields().len() {
            Ok(())
        } else {
            Err(crate::error::ComputeError::ColumnIndexOutOfBounds)
        }
    }
}

impl std::fmt::Display for Column {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        super::fmt_identifier(&self.name, f)?;
        write!(f, "@{}", self.index)
    }
}

impl PhysicalExpression for Column {
    fn data_type(&self, schema: &crate::schema::Schema) -> Result<arrow::datatypes::DataType> {
        self.bounds_check(schema)?;
        Ok(schema.field(self.index).data_type().clone())
    }

    fn evaluate(&self, batch: &arrow::array::RecordBatch) -> Result<ColumnarValue> {
        self.bounds_check(&batch.schema())?;
        Ok(batch.column(self.index).clone().into())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::{
        array::{Int64Array, RecordBatch, StringArray},
        datatypes::{DataType, Field, Schema as ArrowSchema},
    };

    use super::*;
    use crate::error::ComputeError;

    fn batch() -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["x", "y", "z"])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn evaluate_returns_column() {
        let expr = Column::new("s", 1);
        let result = expr.evaluate(&batch()).unwrap();
        let ColumnarValue::Array(array) = result else {
            panic!("expected array");
        };
        assert_eq!(array.as_ref(), batch().column(1).as_ref());
    }

    #[test]
    fn out_of_bounds_index_errors() {
        let batch = batch();
        let expr = Column::new("missing", 2);
        assert!(matches!(
            expr.evaluate(&batch),
            Err(ComputeError::ColumnIndexOutOfBounds)
        ));
        assert!(matches!(
            expr.data_type(&batch.schema()),
            Err(ComputeError::ColumnIndexOutOfBounds)
        ));
    }

    #[test]
    fn new_with_schema_resolves_index() {
        let batch = batch();
        let expr = Column::new_with_schema("s", batch.schema()).unwrap();
        assert_eq!(expr.index(), 1);
        assert_eq!(expr.data_type(&batch.schema()).unwrap(), DataType::Utf8);
    }
}
