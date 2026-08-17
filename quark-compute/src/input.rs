use quark_plan::{CsvOptions, DataType, Field, LogicalPlan, Schema};

use crate::error::{ComputeError, Result};
use crate::logical::apply_relational;
use crate::row::Row;
use crate::types::Value;

pub(crate) fn scan_source(plan: &LogicalPlan, input: &[u8]) -> Result<Vec<Row>> {
    match source_node(plan)? {
        SourceKind::Lines => Ok(decode_lines(input)),
        SourceKind::JsonLines { schema } => decode_json_lines(input, schema),
        SourceKind::Csv { schema, options } => decode_csv(input, schema, options),
    }
}

/// The source scan node underneath any relational wrappers.
enum SourceKind<'a> {
    Lines,
    JsonLines {
        schema: &'a Schema,
    },
    Csv {
        schema: &'a Schema,
        options: &'a CsvOptions,
    },
}

fn source_node(plan: &LogicalPlan) -> Result<SourceKind<'_>> {
    match plan {
        LogicalPlan::Lines { input } => match input.as_ref() {
            LogicalPlan::TextFile { .. } => Ok(SourceKind::Lines),
            _ => Err(ComputeError::UnsupportedPlan(
                "Lines currently supports only TextFile input".to_string(),
            )),
        },
        LogicalPlan::Csv {
            schema, options, ..
        } => Ok(SourceKind::Csv { schema, options }),
        LogicalPlan::JsonLines { schema, .. } => Ok(SourceKind::JsonLines { schema }),
        LogicalPlan::TextFile { .. } => Err(ComputeError::UnsupportedPlan(
            "TextFile must be followed by Lines".to_string(),
        )),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::WithColumn { input, .. } => source_node(input),
        LogicalPlan::Aggregate { .. } => Err(ComputeError::UnsupportedPlan(
            "Aggregate is not supported by the execution MVP".to_string(),
        )),
    }
}

/// A block split into records without decoding them.
struct Split<'a> {
    /// Raw first record including its terminator, or the whole block when it
    /// contains no terminator (a mid-record fragment).
    head: Option<&'a [u8]>,
    /// Whether `head` is a complete record (terminated), or still mid-record.
    head_complete: bool,
    /// Contiguous complete records after the head.
    records: &'a [u8],
    /// Raw trailing partial record (bytes after the last record terminator);
    /// empty when the block ends on a terminator or when EOF terminates it.
    tail: &'a [u8],
}

struct CsvScan {
    rows: Vec<Row>,
    tail: Vec<u8>,
    column_map: Option<Vec<(String, u32)>>,
}

/// A block scanned without its predecessor's head context.
pub struct BlockScan {
    /// Raw first record (with terminator) held for the head merge; the whole
    /// block when it is an unterminated fragment. `None` for empty blocks.
    head: Option<Vec<u8>>,
    /// Whether `head` is a complete record.
    head_complete: bool,
    /// Decoded and evaluated rows (relational ops applied). Empty when
    /// decoding was deferred to the head merge.
    pub rows: Vec<Row>,
    /// Raw trailing partial record bytes (empty on the last block).
    pub tail: Vec<u8>,
    /// CSV name->index column map resolved by this block (the header consumer).
    pub csv_column_map: Option<Vec<(String, u32)>>,
}

/// The result of merging the predecessor's tail with the held head.
pub struct MergedBlock {
    /// All rows for the block in file order, relational ops applied.
    pub rows: Vec<Row>,
    /// Raw trailing partial record bytes to report for the successor.
    pub tail: Vec<u8>,
    /// CSV name->index column map to report (propagated or resolved from the
    /// header by this block's merge).
    pub csv_column_map: Option<Vec<(String, u32)>>,
}

/// Scans a block for a multi-block source. The first record is held raw when
/// the block has a predecessor; decoding may be deferred when the CSV column
/// map is only resolvable once the head context arrives.
pub fn scan_block(
    plan: &LogicalPlan,
    block: &[u8],
    is_last: bool,
    has_predecessor: bool,
) -> Result<BlockScan> {
    match source_node(plan)? {
        SourceKind::Lines | SourceKind::JsonLines { .. } => {
            let split = split_lines(block, is_last);
            let rows = decode_records(plan, &split, has_predecessor, None)?;
            Ok(BlockScan {
                head: split.head.map(<[u8]>::to_vec),
                head_complete: split.head_complete,
                rows,
                tail: split.tail.to_vec(),
                csv_column_map: None,
            })
        }
        SourceKind::Csv { schema, options } => {
            if has_predecessor {
                // The predecessor retained its final undecided record, so
                // this block is joined to it before parsing. That makes the
                // joined input start at a known CSV record boundary.
                return Ok(BlockScan {
                    head: Some(block.to_vec()),
                    head_complete: false,
                    rows: Vec::new(),
                    tail: Vec::new(),
                    csv_column_map: None,
                });
            }
            let csv_scan = scan_csv_prefix(plan, block, schema, options, None, is_last)?;
            Ok(BlockScan {
                head: None,
                head_complete: false,
                rows: csv_scan.rows,
                tail: csv_scan.tail,
                csv_column_map: csv_scan.column_map,
            })
        }
    }
}

/// Merges the predecessor's tail artifact into the held head and completes
/// any decoding deferred by `scan_block`.
pub fn merge_scan_block(
    plan: &LogicalPlan,
    scan: BlockScan,
    pred_tail: &[u8],
    context_map: Option<Vec<(String, u32)>>,
    is_last: bool,
) -> Result<MergedBlock> {
    let mut merged = Vec::with_capacity(pred_tail.len() + scan.head.as_ref().map_or(0, Vec::len));
    merged.extend_from_slice(pred_tail);
    if let Some(head) = &scan.head {
        merged.extend_from_slice(head);
    }
    let complete = scan.head_complete || is_last || merged.is_empty();

    match source_node(plan)? {
        SourceKind::Lines => {
            let mut rows = Vec::new();
            let mut tail = scan.tail;
            if !merged.is_empty() {
                if complete {
                    rows = apply_relational(plan, vec![decode_lines_record(&merged)])?;
                } else {
                    tail = merged;
                }
            }
            rows.extend(scan.rows);
            Ok(MergedBlock {
                rows,
                tail,
                csv_column_map: None,
            })
        }
        SourceKind::JsonLines { schema } => {
            let mut rows = Vec::new();
            let mut tail = scan.tail;
            if !merged.is_empty() {
                if complete {
                    if let Some(row) = decode_json_line_record(&merged, schema)? {
                        rows = apply_relational(plan, vec![row])?;
                    }
                } else {
                    tail = merged;
                }
            }
            rows.extend(scan.rows);
            Ok(MergedBlock {
                rows,
                tail,
                csv_column_map: None,
            })
        }
        SourceKind::Csv { schema, options } => {
            let mut block = Vec::with_capacity(
                pred_tail.len() + scan.head.as_ref().map_or(0, Vec::len) + scan.tail.len(),
            );
            block.extend_from_slice(pred_tail);
            if let Some(head) = &scan.head {
                block.extend_from_slice(head);
            }
            block.extend_from_slice(&scan.tail);
            let csv_scan = scan_csv_prefix(plan, &block, schema, options, context_map, is_last)?;
            Ok(MergedBlock {
                rows: csv_scan.rows,
                tail: csv_scan.tail,
                csv_column_map: csv_scan.column_map,
            })
        }
    }
}

fn decode_records(
    plan: &LogicalPlan,
    split: &Split<'_>,
    has_predecessor: bool,
    column_map: Option<&[(String, u32)]>,
) -> Result<Vec<Row>> {
    let mut buffer = Vec::new();
    if !has_predecessor
        && split.head_complete
        && let Some(head) = &split.head
    {
        buffer.extend_from_slice(head);
    }
    buffer.extend_from_slice(split.records);
    let rows = match source_node(plan)? {
        SourceKind::Lines => decode_lines(&buffer),
        SourceKind::JsonLines { schema } => decode_json_lines(&buffer, schema)?,
        SourceKind::Csv { schema, options } => {
            decode_csv_with_map(&buffer, schema, options, column_map)?
        }
    };
    apply_relational(plan, rows)
}

fn scan_csv_prefix(
    plan: &LogicalPlan,
    input: &[u8],
    schema: &Schema,
    options: &CsvOptions,
    mut column_map: Option<Vec<(String, u32)>>,
    is_last: bool,
) -> Result<CsvScan> {
    let complete_end = csv_complete_prefix_end(input, options.delimiter, is_last)?;
    let complete = &input[..complete_end];
    let tail = input[complete_end..].to_vec();

    let rows = if complete.is_empty() {
        Vec::new()
    } else {
        let source_rows = decode_csv_with_map(complete, schema, options, column_map.as_deref())?;
        if options.has_header && column_map.is_none() {
            column_map = Some(resolve_csv_column_map(complete, schema, options)?);
        }
        apply_relational(plan, source_rows)?
    };

    Ok(CsvScan {
        rows,
        tail,
        column_map: if options.has_header { column_map } else { None },
    })
}

fn split_lines(block: &[u8], is_last: bool) -> Split<'_> {
    let Some(first_newline) = block.iter().position(|&byte| byte == b'\n') else {
        return if block.is_empty() {
            Split {
                head: None,
                head_complete: false,
                records: &[],
                tail: &[],
            }
        } else if is_last {
            Split {
                head: Some(block),
                head_complete: true,
                records: &[],
                tail: &[],
            }
        } else {
            Split {
                head: Some(block),
                head_complete: false,
                records: &[],
                tail: block,
            }
        };
    };

    let head_end = first_newline + 1;
    let records_end = if is_last {
        block.len()
    } else {
        block[head_end..]
            .iter()
            .rposition(|&byte| byte == b'\n')
            .map_or(head_end, |position| head_end + position + 1)
    };
    Split {
        head: Some(&block[..head_end]),
        head_complete: true,
        records: &block[head_end..records_end],
        tail: &block[records_end..],
    }
}

/// Finds the prefix ending before the last record recognized by the CSV
/// parser. On non-final blocks that record remains undecided: it may only look
/// complete because the parser reached the temporary end of the block while
/// inside a quoted field. Retaining it means every subsequent parse starts at
/// a known record boundary and needs no separately maintained quote state.
fn csv_complete_prefix_end(input: &[u8], delimiter: u8, is_last: bool) -> Result<usize> {
    validate_csv_delimiter(delimiter)?;
    if input.is_empty() || is_last {
        return Ok(input.len());
    }

    let mut reader = csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .has_headers(false)
        .flexible(true)
        .from_reader(input);
    let mut last_record_start = 0;
    for record in reader.byte_records() {
        let record = record.map_err(csv_error)?;
        last_record_start = record
            .position()
            .map(|position| position.byte() as usize)
            .ok_or_else(|| {
                ComputeError::InvalidStructuredInput(
                    "CSV parser did not report a record position".to_string(),
                )
            })?;
    }
    Ok(last_record_start)
}

fn decode_lines(input: &[u8]) -> Vec<Row> {
    String::from_utf8_lossy(input)
        .lines()
        .map(|line| Row::line(line.into()))
        .collect()
}

fn decode_lines_record(record: &[u8]) -> Row {
    let mut end = record.len();
    let mut stripped_newline = false;
    if end > 0 && record[end - 1] == b'\n' {
        end -= 1;
        stripped_newline = true;
    }
    if stripped_newline && end > 0 && record[end - 1] == b'\r' {
        end -= 1;
    }
    Row::line(String::from_utf8_lossy(&record[..end]).into_owned())
}

pub(crate) fn decode_csv(input: &[u8], schema: &Schema, options: &CsvOptions) -> Result<Vec<Row>> {
    decode_csv_with_map(input, schema, options, None)
}

fn decode_csv_with_map(
    input: &[u8],
    schema: &Schema,
    options: &CsvOptions,
    column_map: Option<&[(String, u32)]>,
) -> Result<Vec<Row>> {
    validate_csv_delimiter(options.delimiter)?;
    let text = std::str::from_utf8(input).map_err(|error| {
        ComputeError::InvalidStructuredInput(format!("CSV input is not valid UTF-8: {error}"))
    })?;

    // Let the `csv` crate do the parsing, but treat every record alike: the
    // header, when present, is just the first record and is consumed
    // explicitly below instead of being handled by the reader itself. Width
    // validation is left to the crate's strict default: a record with more or
    // fewer columns than the header is rejected with a positional error. This
    // is stricter than the parser this replaces (which only checked width for
    // headerless files) but the crate's error includes the offending line and
    // column, which the hand-rolled one never had.
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(options.delimiter)
        // set to false since we handle the header separately
        .has_headers(false)
        .from_reader(text.as_bytes());
    let mut records = reader.records();

    let field_indexes = match column_map {
        Some(map) => {
            let by_name: std::collections::HashMap<&str, usize> = map
                .iter()
                .map(|(name, index)| (name.as_str(), *index as usize))
                .collect();
            schema
                .fields()
                .iter()
                .map(|field| {
                    by_name.get(field.name.as_str()).copied().ok_or_else(|| {
                        ComputeError::InvalidStructuredInput(format!(
                            "CSV column map is missing field {}",
                            field.name
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?
        }
        None if options.has_header => {
            let header = match records.next() {
                Some(Ok(header)) => header,
                Some(Err(error)) => return Err(csv_error(error)),
                None => return Ok(Vec::new()),
            };
            schema
                .fields()
                .iter()
                .map(|field| {
                    header
                        .iter()
                        .position(|name| name == field.name)
                        .ok_or_else(|| {
                            ComputeError::InvalidStructuredInput(format!(
                                "CSV header is missing field {}",
                                field.name
                            ))
                        })
                })
                .collect::<Result<Vec<_>>>()?
        }
        None => (0..schema.fields().len()).collect(),
    };

    // Pair each schema field with the column it comes from once. Rows are
    // always decoded in schema order regardless of the column order in the
    // file, and since the pairing is identical for every record it is built
    // here once and reused below rather than rezipped inside the loop.
    let fields: Vec<(&Field, usize)> = schema
        .fields()
        .iter()
        .zip(field_indexes.iter().copied())
        .collect();

    records
        .enumerate()
        .map(|(row_index, record)| {
            let record = record.map_err(csv_error)?;
            // With a header, the crate already enforces that every record has
            // the header's width. Without one there is no reference to compare
            // against, and the crate only checks records against the *first*
            // record's width -- so check every record against the schema
            // width ourselves, which also catches a ragged first record.
            if !options.has_header && record.len() != schema.fields().len() {
                return Err(ComputeError::InvalidStructuredInput(format!(
                    "CSV record {} has {} fields, expected {}",
                    row_index + 1,
                    record.len(),
                    schema.fields().len()
                )));
            }
            let mut row = Row::new();
            for (field, column_index) in fields.iter().copied() {
                row.insert(
                    field.name.clone(),
                    decode_csv_field(record.get(column_index), field, row_index + 1)?,
                );
            }
            Ok(row)
        })
        .collect()
}

fn validate_csv_delimiter(delimiter: u8) -> Result<()> {
    if delimiter == b'\n' || delimiter == b'\r' || delimiter == b'"' {
        return Err(ComputeError::InvalidStructuredInput(
            "CSV delimiter cannot be a newline or quote".to_string(),
        ));
    }
    Ok(())
}

fn resolve_csv_column_map(
    record: &[u8],
    schema: &Schema,
    options: &CsvOptions,
) -> Result<Vec<(String, u32)>> {
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(options.delimiter)
        .has_headers(false)
        .from_reader(record);
    let header = reader.records().next().transpose()?.ok_or_else(|| {
        ComputeError::InvalidStructuredInput("CSV header record is empty".to_string())
    })?;
    schema
        .fields()
        .iter()
        .map(|field| {
            header
                .iter()
                .position(|name| name == field.name)
                .map(|index| (field.name.clone(), index as u32))
                .ok_or_else(|| {
                    ComputeError::InvalidStructuredInput(format!(
                        "CSV header is missing field {}",
                        field.name
                    ))
                })
        })
        .collect()
}

fn csv_error(error: csv::Error) -> ComputeError {
    ComputeError::InvalidStructuredInput(error.to_string())
}

fn decode_csv_field(raw: Option<&str>, field: &Field, row_number: usize) -> Result<Value> {
    match raw {
        None | Some("") if field.nullable => Ok(Value::Null),
        None | Some("") => Err(ComputeError::NullabilityViolation(format!(
            "CSV row {row_number} field {} is required",
            field.name
        ))),
        Some(value) => decode_text_value(value, field, format!("CSV row {row_number}")),
    }
}

pub(crate) fn decode_json_lines(input: &[u8], schema: &Schema) -> Result<Vec<Row>> {
    let text = std::str::from_utf8(input).map_err(|error| {
        ComputeError::InvalidStructuredInput(format!(
            "JSON Lines input is not valid UTF-8: {error}"
        ))
    })?;

    text.lines()
        .enumerate()
        .filter(|(_, line)| !line.trim().is_empty())
        .map(|(line_index, line)| decode_json_line(line, schema, line_index + 1))
        .collect()
}

fn decode_json_line_record(record: &[u8], schema: &Schema) -> Result<Option<Row>> {
    let line = record_text(record)?;
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    Ok(Some(decode_json_line(trimmed, schema, 1)?))
}

fn decode_json_line(line: &str, schema: &Schema, line_number: usize) -> Result<Row> {
    let value = serde_json::from_str::<serde_json::Value>(line).map_err(|error| {
        ComputeError::InvalidStructuredInput(format!(
            "JSON Lines line {line_number} is malformed: {error}"
        ))
    })?;
    let serde_json::Value::Object(object) = value else {
        return Err(ComputeError::InvalidStructuredInput(format!(
            "JSON Lines line {line_number} is not an object"
        )));
    };

    let mut row = Row::new();
    for field in schema.fields() {
        let value = object.get(&field.name);
        row.insert(
            field.name.clone(),
            decode_json_field(value, field, line_number)?,
        );
    }
    Ok(row)
}

fn record_text(record: &[u8]) -> Result<&str> {
    let mut end = record.len();
    let mut stripped_newline = false;
    if end > 0 && record[end - 1] == b'\n' {
        end -= 1;
        stripped_newline = true;
    }
    if stripped_newline && end > 0 && record[end - 1] == b'\r' {
        end -= 1;
    }
    std::str::from_utf8(&record[..end]).map_err(|error| {
        ComputeError::InvalidStructuredInput(format!(
            "JSON Lines input is not valid UTF-8: {error}"
        ))
    })
}

fn decode_json_field(
    value: Option<&serde_json::Value>,
    field: &Field,
    line_number: usize,
) -> Result<Value> {
    match value {
        None | Some(serde_json::Value::Null) if field.nullable => Ok(Value::Null),
        None | Some(serde_json::Value::Null) => Err(ComputeError::NullabilityViolation(format!(
            "JSON Lines line {line_number} field {} is required",
            field.name
        ))),
        Some(serde_json::Value::String(value)) => {
            decode_text_value(value, field, format!("JSON Lines line {line_number}"))
        }
        Some(serde_json::Value::Number(value)) => decode_json_number(value, field, line_number),
        Some(serde_json::Value::Bool(value)) => match field.data_type {
            DataType::Boolean => Ok(Value::Boolean(*value)),
            _ => Err(ComputeError::InvalidStructuredInput(format!(
                "JSON Lines line {line_number} field {} cannot decode boolean as {:?}",
                field.name, field.data_type
            ))),
        },
        Some(other) => Err(ComputeError::InvalidStructuredInput(format!(
            "JSON Lines line {line_number} field {} has unsupported value {other}",
            field.name
        ))),
    }
}

fn decode_json_number(
    value: &serde_json::Number,
    field: &Field,
    line_number: usize,
) -> Result<Value> {
    match field.data_type {
        DataType::Int64 => value.as_i64().map(Value::Int64).ok_or_else(|| {
            ComputeError::InvalidStructuredInput(format!(
                "JSON Lines line {line_number} field {} is not an Int64",
                field.name
            ))
        }),
        DataType::Float64 => value.as_f64().map(Value::Float64).ok_or_else(|| {
            ComputeError::InvalidStructuredInput(format!(
                "JSON Lines line {line_number} field {} is not a Float64",
                field.name
            ))
        }),
        _ => Err(ComputeError::InvalidStructuredInput(format!(
            "JSON Lines line {line_number} field {} cannot decode number as {:?}",
            field.name, field.data_type
        ))),
    }
}

fn decode_text_value(value: &str, field: &Field, context: String) -> Result<Value> {
    match field.data_type {
        DataType::Utf8 => Ok(Value::Utf8(value.to_string())),
        DataType::Int64 => value.parse::<i64>().map(Value::Int64).map_err(|error| {
            ComputeError::InvalidStructuredInput(format!(
                "{context} field {} is not an Int64: {error}",
                field.name
            ))
        }),
        DataType::Float64 => value.parse::<f64>().map(Value::Float64).map_err(|error| {
            ComputeError::InvalidStructuredInput(format!(
                "{context} field {} is not a Float64: {error}",
                field.name
            ))
        }),
        DataType::Boolean => value.parse::<bool>().map(Value::Boolean).map_err(|error| {
            ComputeError::InvalidStructuredInput(format!(
                "{context} field {} is not a Boolean: {error}",
                field.name
            ))
        }),
    }
}
