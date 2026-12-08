use std::sync::Arc;
use std::time::Duration;

use arrow::datatypes::{DataType as ArrowDataType, Schema as ArrowSchema};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::file::metadata::{FooterTail, ParquetMetaData, ParquetMetaDataReader};
use quark_client::BlockReader;
use quark_core::block_offset::BlockOffsetIndex;
use quark_plan::{DataType, Field, Schema};

use crate::catalog::normalize_remote_path;
use crate::error::{Result, SqlError};

const PARQUET_FOOTER_SIZE: u64 = 8;
const PARQUET_FOOTER_PREFETCH_BYTES: u64 = 64 * 1024;
const BLOCK_SIZE_WAIT_ATTEMPTS: usize = 50;
const BLOCK_SIZE_WAIT_INTERVAL: Duration = Duration::from_millis(50);

/// Maps an Arrow data type to the corresponding Quark [`DataType`], matching the
/// Parquet reader's coercion rules in `quark-compute`.
fn map_arrow_type(column_name: &str, data_type: &ArrowDataType) -> Result<DataType> {
    match data_type {
        ArrowDataType::Boolean => Ok(DataType::Boolean),
        ArrowDataType::Int8
        | ArrowDataType::Int16
        | ArrowDataType::Int32
        | ArrowDataType::Int64
        | ArrowDataType::UInt8
        | ArrowDataType::UInt16
        | ArrowDataType::UInt32
        | ArrowDataType::UInt64 => Ok(DataType::Int64),
        ArrowDataType::Float16
        | ArrowDataType::Float32
        | ArrowDataType::Float64
        | ArrowDataType::Decimal128(_, _)
        | ArrowDataType::Decimal256(_, _) => Ok(DataType::Float64),
        ArrowDataType::Utf8
        | ArrowDataType::LargeUtf8
        | ArrowDataType::Utf8View
        | ArrowDataType::Binary
        | ArrowDataType::LargeBinary
        | ArrowDataType::BinaryView
        | ArrowDataType::FixedSizeBinary(_)
        | ArrowDataType::Date32
        | ArrowDataType::Date64
        | ArrowDataType::Null => Ok(DataType::Utf8),
        ArrowDataType::Timestamp(_, _) => Ok(DataType::Timestamp),
        ArrowDataType::Dictionary(_, value_type) => map_arrow_type(column_name, value_type),
        other => Err(SqlError::Unsupported(format!(
            "unsupported Parquet column type for `{column_name}`: {other:?}"
        ))),
    }
}

/// Converts an Arrow schema into a Quark [`Schema`].
pub fn quark_schema_from_arrow(arrow_schema: &ArrowSchema) -> Result<Schema> {
    let fields = arrow_schema
        .fields()
        .iter()
        .map(|field| {
            let data_type = map_arrow_type(field.name(), field.data_type())?;
            Ok(Field::new(field.name(), data_type, field.is_nullable()))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Schema::new(fields)?)
}

/// Converts Parquet footer metadata into a Quark [`Schema`].
pub fn quark_schema_from_parquet_metadata(metadata: ParquetMetaData) -> Result<Schema> {
    let arrow_metadata =
        ArrowReaderMetadata::try_new(Arc::new(metadata), ArrowReaderOptions::default())?;
    quark_schema_from_arrow(arrow_metadata.schema().as_ref())
}

/// Reads only the Parquet footer of `remote_path` from QuarkFS and infers its
/// Quark [`Schema`].
pub async fn infer_parquet_schema(reader: &mut BlockReader, remote_path: &str) -> Result<Schema> {
    let remote_path = normalize_remote_path(remote_path);
    let mut coordinator = reader.coordinator().clone();
    let mut blocks = coordinator.get_file_blocks(&remote_path).await?;
    for _ in 0..BLOCK_SIZE_WAIT_ATTEMPTS {
        if !blocks.blocks.is_empty() && blocks.blocks.iter().all(|b| b.size > 0) {
            break;
        }
        tokio::time::sleep(BLOCK_SIZE_WAIT_INTERVAL).await;
        blocks = coordinator.get_file_blocks(&remote_path).await?;
    }
    let offsets = BlockOffsetIndex::try_new(blocks.blocks.iter().map(|block| block.size))
        .ok_or_else(|| {
            SqlError::InvalidQuery(format!(
                "coordinator returned invalid block sizes for `{remote_path}`"
            ))
        })?;
    let file_size = offsets.file_end();
    if file_size < PARQUET_FOOTER_SIZE {
        return Err(SqlError::InvalidQuery(format!(
            "Parquet file `{remote_path}` is too small ({file_size} bytes)"
        )));
    }

    let tail_start = file_size.saturating_sub(PARQUET_FOOTER_PREFETCH_BYTES);
    let mut tail_bytes = Vec::new();
    reader
        .download_file_range_with_blocks(
            &remote_path,
            &blocks,
            tail_start..file_size,
            &mut tail_bytes,
        )
        .await?;
    if tail_bytes.len() < PARQUET_FOOTER_SIZE as usize {
        return Err(SqlError::InvalidQuery(format!(
            "short Parquet footer read for `{remote_path}`"
        )));
    }

    let tail_arr: &[u8; 8] = tail_bytes[tail_bytes.len() - 8..]
        .try_into()
        .expect("tail_bytes verified >= 8 bytes");
    let footer_tail = FooterTail::try_new(tail_arr)?;
    let metadata_len = footer_tail.metadata_length() as u64;
    let metadata_end = file_size - PARQUET_FOOTER_SIZE;
    let metadata_start = metadata_end.checked_sub(metadata_len).ok_or_else(|| {
        SqlError::InvalidQuery(format!(
            "Parquet metadata length {metadata_len} exceeds file size {file_size} for `{remote_path}`"
        ))
    })?;

    let metadata = if metadata_start >= tail_start {
        let rel_start = (metadata_start - tail_start) as usize;
        let rel_end = (metadata_end - tail_start) as usize;
        ParquetMetaDataReader::decode_metadata(&tail_bytes[rel_start..rel_end])?
    } else {
        let mut full_meta = Vec::with_capacity(metadata_len as usize);
        reader
            .download_file_range_with_blocks(
                &remote_path,
                &blocks,
                metadata_start..metadata_end,
                &mut full_meta,
            )
            .await?;
        ParquetMetaDataReader::decode_metadata(&full_meta)?
    };

    quark_schema_from_parquet_metadata(metadata)
}
