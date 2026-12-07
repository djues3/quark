use std::sync::Arc;

use arrow::{
    array::{
        Array, ArrayData, ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array, Scalar,
        StringArray, TimestampMicrosecondArray, make_array,
    },
    buffer::BooleanBuffer,
    datatypes::{DataType, Float64Type, Int64Type, TimestampMicrosecondType},
};

use crate::{
    error::{ComputeError, Result},
    schema::TIMESTAMP_DATA_TYPE,
};

/// The result of evaluating an expression.
/// {`ColumnarValue::Scalar`] represents a single value repeated any number of times.
/// [`ColumnarValue::Array`] represents a column of data.
#[derive(Clone, Debug)]
pub enum ColumnarValue {
    Array(ArrayRef),
    Scalar(ScalarValue),
}

impl From<ArrayRef> for ColumnarValue {
    fn from(array: ArrayRef) -> Self {
        ColumnarValue::Array(array)
    }
}

impl From<ScalarValue> for ColumnarValue {
    fn from(scalar: ScalarValue) -> Self {
        ColumnarValue::Scalar(scalar)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum ScalarValue {
    Null,
    Boolean(Option<bool>),
    Int64(Option<i64>),
    Float64(Option<f64>),
    Utf8(Option<String>),
    /// UTC-naive timestamp in microseconds since the Unix epoch.
    Timestamp(Option<i64>),
}

impl From<bool> for ScalarValue {
    fn from(value: bool) -> Self {
        Self::Boolean(Some(value))
    }
}

impl From<i64> for ScalarValue {
    fn from(value: i64) -> Self {
        Self::Int64(Some(value))
    }
}

impl From<f64> for ScalarValue {
    fn from(value: f64) -> Self {
        Self::Float64(Some(value))
    }
}

impl From<String> for ScalarValue {
    fn from(value: String) -> Self {
        Self::Utf8(Some(value))
    }
}

impl ColumnarValue {
    pub fn data_type(&self) -> DataType {
        match self {
            ColumnarValue::Array(array) => array.data_type().clone(),
            ColumnarValue::Scalar(scalar) => scalar.data_type(),
        }
    }

    pub fn into_array(self, num_rows: usize) -> ArrayRef {
        self.try_into_array(num_rows).unwrap()
    }

    pub fn try_into_array(self, num_rows: usize) -> Result<ArrayRef> {
        match self {
            ColumnarValue::Array(array) => Ok(array),
            ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(num_rows),
        }
    }

    pub(crate) fn cast_as(&self, cast_type: &DataType) -> Result<ColumnarValue> {
        Ok(match self {
            ColumnarValue::Array(array) => arrow::compute::kernels::cast(array, cast_type)?.into(),
            ColumnarValue::Scalar(scalar_value) => {
                let array = scalar_value.to_array_of_size(1)?;
                let cast = arrow::compute::kernels::cast(&array, cast_type)?;
                ScalarValue::try_from_array(&cast, 0)?.into()
            }
        })
    }
}

impl ScalarValue {
    pub fn to_array_of_size(&self, size: usize) -> Result<ArrayRef> {
        Ok(match self {
            ScalarValue::Null => make_null_array(&DataType::Null, size),
            ScalarValue::Boolean(b) => match b {
                Some(b) => make_boolean_array(size, *b),
                None => make_null_array(&DataType::Boolean, size),
            },
            ScalarValue::Int64(v) => match v {
                Some(v) => make_int64_array(size, *v),
                None => make_null_array(&DataType::Int64, size),
            },
            ScalarValue::Float64(v) => match v {
                Some(v) => make_float64_array(size, *v),
                None => make_null_array(&DataType::Float64, size),
            },
            ScalarValue::Utf8(v) => match v {
                Some(v) => make_string_array(size, v),
                None => make_null_array(&DataType::Utf8, size),
            },
            ScalarValue::Timestamp(v) => match v {
                Some(v) => make_timestamp_array(size, *v),
                None => make_null_array(&TIMESTAMP_DATA_TYPE, size),
            },
        })
    }

    /// Converts this value into an arrow [`Scalar`], a 1-row array which
    /// broadcasts natively inside `Datum`-based kernels.
    pub fn to_scalar(&self) -> Result<Scalar<ArrayRef>> {
        Ok(Scalar::new(self.to_array_of_size(1)?))
    }

    pub fn data_type(&self) -> DataType {
        match self {
            ScalarValue::Null => DataType::Null,
            ScalarValue::Boolean(_) => DataType::Boolean,
            ScalarValue::Int64(_) => DataType::Int64,
            ScalarValue::Float64(_) => DataType::Float64,
            ScalarValue::Utf8(_) => DataType::Utf8,
            ScalarValue::Timestamp(_) => TIMESTAMP_DATA_TYPE,
        }
    }

    pub fn try_from_array(array: &dyn Array, index: usize) -> Result<Self> {
        Ok(match array.data_type() {
            DataType::Null => ScalarValue::Null,
            DataType::Boolean => {
                let a = array.as_boolean();
                ScalarValue::Boolean(a.is_valid(index).then(|| a.value(index)))
            }
            DataType::Int64 => {
                let a = array.as_primitive::<Int64Type>();
                ScalarValue::Int64(a.is_valid(index).then(|| a.value(index)))
            }
            DataType::Float64 => {
                let a = array.as_primitive::<Float64Type>();
                ScalarValue::Float64(a.is_valid(index).then(|| a.value(index)))
            }
            DataType::Utf8 => {
                let a = array.as_string::<i32>();
                ScalarValue::Utf8(a.is_valid(index).then(|| a.value(index).to_owned()))
            }
            dt if *dt == TIMESTAMP_DATA_TYPE => {
                let a = array.as_primitive::<TimestampMicrosecondType>();
                ScalarValue::Timestamp(a.is_valid(index).then(|| a.value(index)))
            }
            other => return Err(ComputeError::UnsupportedDataType(other.clone())),
        })
    }

    pub fn is_null(&self) -> bool {
        match self {
            ScalarValue::Null => true,
            ScalarValue::Boolean(x) => x.is_none(),
            ScalarValue::Int64(x) => x.is_none(),
            ScalarValue::Float64(x) => x.is_none(),
            ScalarValue::Utf8(x) => x.is_none(),
            ScalarValue::Timestamp(x) => x.is_none(),
        }
    }

    pub fn is_not_null(&self) -> bool {
        !self.is_null()
    }
}

fn make_null_array(datatype: &DataType, size: usize) -> ArrayRef {
    make_array(ArrayData::new_null(datatype, size))
}

fn make_boolean_array(size: usize, value: bool) -> ArrayRef {
    Arc::new(match value {
        true => BooleanArray::new(BooleanBuffer::new_set(size), None),
        false => BooleanArray::new(BooleanBuffer::new_unset(size), None),
    })
}

fn make_int64_array(size: usize, value: i64) -> ArrayRef {
    Arc::new(Int64Array::from_value(value, size))
}

fn make_float64_array(size: usize, value: f64) -> ArrayRef {
    Arc::new(Float64Array::from_value(value, size))
}

fn make_string_array(size: usize, value: &str) -> ArrayRef {
    Arc::new(StringArray::new_repeated(value, size))
}

fn make_timestamp_array(size: usize, value: i64) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from_value(value, size))
}
