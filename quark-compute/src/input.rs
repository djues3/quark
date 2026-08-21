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

/// CSV name->index column map propagated between blocks, plus the width of the
/// header it was resolved from. Later blocks validate every record against the
/// original header width, so malformed (wider or narrower) records fail the
/// same way regardless of block boundaries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CsvColumnMap {
    /// Number of columns in the CSV header the map was resolved from.
    pub width: usize,
    /// Name->index pairs for each schema field, in schema order.
    pub columns: Vec<(String, u32)>,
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
    /// Raw complete records after the head (newline-terminated, except the
    /// final one at EOF). Held undecoded for header-CSV blocks whose column
    /// map only arrives with the head context; empty otherwise.
    records: Vec<u8>,
    /// Raw trailing partial record bytes (empty on the last block).
    pub tail: Vec<u8>,
    /// CSV name->index column map resolved by this block (the header consumer).
    pub csv_column_map: Option<CsvColumnMap>,
}

/// The result of merging the predecessor's tail with the held head.
pub struct MergedBlock {
    /// Rows resolved by the head merge: the single head record for
    /// Lines/JSONL/headerless CSV, or the head plus deferred records for header
    /// CSV once the column map arrives. Eagerly scanned rows are not included;
    /// callers order `merged.rows ++ scan.rows`.
    pub rows: Vec<Row>,
    /// Raw trailing partial record bytes to report for the successor.
    pub tail: Vec<u8>,
    /// CSV name->index column map to report (propagated or resolved from the
    /// header by this block's merge).
    pub csv_column_map: Option<CsvColumnMap>,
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
            let (rows, _) = decode_records(plan, &split, !has_predecessor, None)?;
            Ok(BlockScan {
                head: split.head.map(<[u8]>::to_vec),
                head_complete: split.head_complete,
                rows,
                records: Vec::new(),
                tail: split.tail.to_vec(),
                csv_column_map: None,
            })
        }
        SourceKind::Csv { options, .. } => {
            let split = split_lines(block, is_last);
            if has_predecessor {
                // CSV records never contain newlines, so a block boundary can
                // only cut a record mid-line. The predecessor's tail holds the
                // line fragment and this block's first line is joined to it by
                // the merge. Headerless CSV (positional schema) decodes its
                // complete records eagerly; header-CSV defers them because the
                // name->index column map only arrives with the head context.
                let (rows, records) = if options.has_header {
                    (Vec::new(), split.records.to_vec())
                } else {
                    let (rows, _) = decode_records(plan, &split, false, None)?;
                    (rows, Vec::new())
                };
                return Ok(BlockScan {
                    head: split.head.map(<[u8]>::to_vec),
                    head_complete: split.head_complete,
                    rows,
                    records,
                    tail: split.tail.to_vec(),
                    csv_column_map: None,
                });
            }
            let (rows, column_map) = decode_records(plan, &split, true, None)?;
            Ok(BlockScan {
                head: split.head.map(<[u8]>::to_vec),
                head_complete: split.head_complete,
                rows,
                records: Vec::new(),
                tail: split.tail.to_vec(),
                csv_column_map: column_map,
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
    context_map: Option<CsvColumnMap>,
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
            Ok(MergedBlock {
                rows,
                tail,
                csv_column_map: None,
            })
        }
        SourceKind::Csv { schema, options } => {
            // Since records never contain newlines, a record boundary is
            // always a `\n`. The joined head record completes the
            // predecessor's partial line (or is still partial when it spans
            // more blocks); the block's complete records follow it and decode
            // once the column map is known.
            let mut joined =
                Vec::with_capacity(pred_tail.len() + scan.head.as_ref().map_or(0, Vec::len));
            joined.extend_from_slice(pred_tail);
            if let Some(head) = &scan.head {
                joined.extend_from_slice(head);
            }
            let complete = scan.head_complete || is_last || joined.is_empty();

            // Resolve the column map from the joined head record (a header
            // spanning the boundary) or decode it against the propagated map.
            // Partial records are held as the successor's tail instead.
            let (head_rows, resolved_map) = if joined.is_empty() {
                (Vec::new(), None)
            } else if complete {
                let (rows, map) =
                    decode_csv_with_map(&joined, schema, options, context_map.as_ref())?;
                (apply_relational(plan, rows)?, map)
            } else {
                (Vec::new(), None)
            };

            // The block's complete records decode with the freshly resolved
            // map (when this merge consumed the header) or the propagated one.
            // Headerless CSV decoded its records eagerly and defers nothing.
            let records_rows = if options.has_header {
                let records_map = resolved_map.as_ref().or(context_map.as_ref());
                let (rows, _) = decode_csv_with_map(&scan.records, schema, options, records_map)?;
                apply_relational(plan, rows)?
            } else {
                Vec::new()
            };

            let mut rows = head_rows;
            rows.extend(records_rows);

            Ok(MergedBlock {
                rows,
                tail: if !complete && !joined.is_empty() {
                    joined
                } else {
                    scan.tail
                },
                // The map is immutable once resolved, so a merge that only
                // consumed the propagated map must still report it for the
                // next successor; a merge that resolved it freshly (the split
                // header) reports that instead.
                csv_column_map: if options.has_header {
                    resolved_map.or(context_map)
                } else {
                    None
                },
            })
        }
    }
}

fn decode_records(
    plan: &LogicalPlan,
    split: &Split<'_>,
    include_head: bool,
    column_map: Option<&CsvColumnMap>,
) -> Result<(Vec<Row>, Option<CsvColumnMap>)> {
    let mut buffer = Vec::new();
    if include_head
        && split.head_complete
        && let Some(head) = &split.head
    {
        buffer.extend_from_slice(head);
    }
    buffer.extend_from_slice(split.records);
    let (rows, resolved_map) = match source_node(plan)? {
        SourceKind::Lines => (decode_lines(&buffer), None),
        SourceKind::JsonLines { schema } => (decode_json_lines(&buffer, schema)?, None),
        SourceKind::Csv { schema, options } => {
            decode_csv_with_map(&buffer, schema, options, column_map)?
        }
    };
    Ok((apply_relational(plan, rows)?, resolved_map))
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
    decode_csv_with_map(input, schema, options, None).map(|(rows, _)| rows)
}

/// Decodes CSV bytes that contain only complete records. Records must not
/// contain newlines: the multi-block scanner splits blocks on `\n` alone, so a
/// newline inside a quoted field would silently cut a record and is rejected
/// by `decode_csv_field` whenever a whole file is decoded in one go.
///
/// Returns the rows plus the name->index column map when this buffer consumed
/// the header; the map (including the original header width) is what later
/// blocks need to decode without the header present.
fn decode_csv_with_map(
    input: &[u8],
    schema: &Schema,
    options: &CsvOptions,
    column_map: Option<&CsvColumnMap>,
) -> Result<(Vec<Row>, Option<CsvColumnMap>)> {
    validate_csv_delimiter(options.delimiter)?;
    let text = std::str::from_utf8(input).map_err(|error| {
        ComputeError::InvalidStructuredInput(format!("CSV input is not valid UTF-8: {error}"))
    })?;

    // Let the `csv` crate do the record framing, but treat every record alike:
    // the header, when present, is just the first record and is consumed
    // explicitly below instead of being handled by the reader itself. Width
    // validation is performed against the original header width (carried in
    // the propagated column map, or resolved from the header itself when this
    // buffer consumes it) so that extra and missing columns are rejected the
    // same way in single-block and multi-block execution.
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(options.delimiter)
        // set to false since we handle the header separately
        .has_headers(false)
        .from_reader(text.as_bytes());
    let mut records = reader.records();

    let (field_indexes, resolved_map, expected_width) = match column_map {
        Some(map) => {
            let by_name: std::collections::HashMap<&str, usize> = map
                .columns
                .iter()
                .map(|(name, index)| (name.as_str(), *index as usize))
                .collect();
            let indexes = schema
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
                .collect::<Result<Vec<_>>>()?;
            (indexes, None, Some(map.width))
        }
        None if options.has_header => {
            let header = match records.next() {
                Some(Ok(header)) => header,
                Some(Err(error)) => return Err(csv_error(error)),
                None => return Ok((Vec::new(), None)),
            };
            let map: Vec<(String, u32)> = schema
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
                .collect::<Result<_>>()?;
            let column_map = CsvColumnMap {
                width: header.len(),
                columns: map.clone(),
            };
            (
                map.iter().map(|(_, index)| *index as usize).collect(),
                Some(column_map),
                Some(header.len()),
            )
        }
        None => ((0..schema.fields().len()).collect(), None, None),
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

    let rows = records
        .enumerate()
        .map(|(row_index, record)| {
            let record = record.map_err(csv_error)?;
            // The newline ban is checked at the record level before width
            // validation: a record spanning blocks inside a quoted field is
            // decoded by the csv crate with the newline swallowed into a
            // field, and should report the newline rather than a width
            // mismatch.
            let raw = record.as_slice();
            if raw.contains('\n') || raw.contains('\r') {
                return Err(ComputeError::InvalidStructuredInput(format!(
                    "CSV record {} contains a newline; embedded newlines in CSV \
                     records are not supported",
                    row_index + 1
                )));
            }
            // With a header (either consumed here or propagated via a column
            // map), reject any record whose width differs from the header's.
            // Without a header there is no reference to compare against, and
            // the crate only checks records against the *first* record's width
            // -- so check every record against the schema width ourselves,
            // which also catches a ragged first record.
            if let Some(expected_width) = expected_width {
                if record.len() != expected_width {
                    return Err(ComputeError::InvalidStructuredInput(format!(
                        "CSV record {} has {} fields, expected header width {}",
                        row_index + 1,
                        record.len(),
                        expected_width
                    )));
                }
            } else if !options.has_header && record.len() != schema.fields().len() {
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
        .collect::<Result<Vec<_>>>()?;

    Ok((rows, resolved_map))
}

fn validate_csv_delimiter(delimiter: u8) -> Result<()> {
    if delimiter == b'\n' || delimiter == b'\r' || delimiter == b'"' {
        return Err(ComputeError::InvalidStructuredInput(
            "CSV delimiter cannot be a newline or quote".to_string(),
        ));
    }
    Ok(())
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
        Some(value) => {
            if value.contains(['\n', '\r']) {
                return Err(ComputeError::InvalidStructuredInput(format!(
                    "CSV row {row_number} field {} contains a newline; \
                     embedded newlines in CSV records are not supported",
                    field.name
                )));
            }
            decode_text_value(value, field, format!("CSV row {row_number}"))
        }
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
