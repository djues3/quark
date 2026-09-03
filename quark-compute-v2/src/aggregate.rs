use arrow::array::ArrayRef;

use crate::columnar_value::ScalarValue;
use crate::error::Result;

pub struct SumAccumulator {
    value: Option<f64>,
}
impl SumAccumulator {
    pub fn update_batch(&mut self, _values: &ArrayRef) -> Result<()> {
        todo!()
    }
    pub fn evaluate(&self) -> ScalarValue {
        ScalarValue::Float64(self.value)
    }
}

pub struct CountAccumulator {
    count: usize,
}
impl CountAccumulator {
    pub fn update_batch(&mut self, values: &ArrayRef) -> Result<()> {
        self.count += values.len();

        Ok(())
    }
    pub fn evaluate(&self) -> ScalarValue {
        ScalarValue::Int64(Some(self.count as i64))
    }
}

pub enum Accumulator {
    Count(CountAccumulator),
    Sum(SumAccumulator),
    // ... one variant per AggregateFunction
}
