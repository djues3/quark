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
struct Split {
    /// Raw first record including its terminator, or the whole block when it
    /// contains no terminator (a mid-record fragment).
    head: Option<Vec<u8>>,
    /// Whether `head` is a complete record (terminated), or still mid-record.
    head_complete: bool,
    /// Complete records after the head, each including its terminator.
    records: Vec<Vec<u8>>,
    /// Raw trailing partial record (bytes after the last record terminator);
    /// empty when the block ends on a terminator or when EOF terminates it.
    tail: Vec<u8>,
}

/// A block scanned without its predecessor's head context.
pub struct BlockScan {
    /// Raw first record (with terminator) held for the head merge; the whole
    /// block when it is an unterminated fragment. `None` for empty blocks.
    pub head: Option<Vec<u8>>,
    /// Whether `head` is a complete record.
    pub head_complete: bool,
    /// Decoded and evaluated rows (relational ops applied). Empty when
    /// decoding was deferred to the head merge.
    pub rows: Vec<Row>,
    /// Raw complete records held when decoding was deferred to the merge.
    pub records: Vec<Vec<u8>>,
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
                head: split.head,
                head_complete: split.head_complete,
                rows,
                records: Vec::new(),
                tail: split.tail,
                csv_column_map: None,
            })
        }
        SourceKind::Csv { schema, options } => {
            if has_predecessor {
                // A block starting mid-record cannot be split without the
                // quote state inherited from the predecessor's tail (the
                // block may begin inside a quoted field); hold the whole block
                // and defer splitting, decoding, and map resolution to the
                // head merge.
                return Ok(BlockScan {
                    head: Some(block.to_vec()),
                    head_complete: false,
                    rows: Vec::new(),
                    records: Vec::new(),
                    tail: Vec::new(),
                    csv_column_map: None,
                });
            }
            let split = split_csv_records(block, options.delimiter, is_last);
            let rows = decode_records(plan, &split, has_predecessor, None)?;
            let csv_column_map = if options.has_header {
                resolve_map_from_split(&split, schema, options)?
            } else {
                None
            };
            Ok(BlockScan {
                head: split.head,
                head_complete: split.head_complete,
                rows,
                records: Vec::new(),
                tail: split.tail,
                csv_column_map,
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
            // Reconstruct the block and re-split it with the quote state
            // inherited from the predecessor's tail: a block may begin inside
            // a quoted field, so its record boundaries are not decidable from
            // the block alone.
            let mut block = Vec::new();
            if let Some(head) = &scan.head {
                block.extend_from_slice(head);
            }
            for record in &scan.records {
                block.extend_from_slice(record);
            }
            block.extend_from_slice(&scan.tail);
            let initial = csv_state_after(pred_tail, options.delimiter);
            let split = split_csv_records_with_state(&block, options.delimiter, is_last, initial);

            let mut effective_map = context_map;
            let mut source_rows = Vec::new();
            let mut merged = pred_tail.to_vec();
            if let Some(head) = &split.head {
                merged.extend_from_slice(head);
            }
            let complete = split.head_complete || is_last || merged.is_empty();
            let tail = if !merged.is_empty() && !complete {
                merged.clone()
            } else {
                split.tail
            };
            if !merged.is_empty() && complete {
                if options.has_header && effective_map.is_none() {
                    // The file's first complete record, still unresolved, is
                    // the header: consume it and resolve the map.
                    effective_map = Some(resolve_csv_column_map(&merged, schema, options)?);
                } else {
                    let map = effective_map
                        .clone()
                        .unwrap_or_else(|| positional_map(schema));
                    source_rows.push(decode_csv_record(&merged, schema, options, &map, 1)?);
                }
            }
            if !split.records.is_empty() {
                let mut buffer = Vec::new();
                for record in &split.records {
                    buffer.extend_from_slice(record);
                }
                if options.has_header {
                    let map = effective_map.as_ref().ok_or_else(|| {
                        ComputeError::UnsupportedPlan(
                            "CSV records were held without a resolved column map".to_string(),
                        )
                    })?;
                    source_rows.extend(decode_csv_with_map(&buffer, schema, options, Some(map))?);
                } else {
                    source_rows.extend(decode_csv_with_map(&buffer, schema, options, None)?);
                }
            }
            let rows = apply_relational(plan, source_rows)?;
            Ok(MergedBlock {
                rows,
                tail,
                csv_column_map: if options.has_header {
                    effective_map
                } else {
                    None
                },
            })
        }
    }
}

fn decode_records(
    plan: &LogicalPlan,
    split: &Split,
    has_predecessor: bool,
    column_map: Option<&[(String, u32)]>,
) -> Result<Vec<Row>> {
    let mut buffer = Vec::new();
    if !has_predecessor && split.head_complete && let Some(head) = &split.head {
        buffer.extend_from_slice(head);
    }
    for record in &split.records {
        buffer.extend_from_slice(record);
    }
    let rows = match source_node(plan)? {
        SourceKind::Lines => decode_lines(&buffer),
        SourceKind::JsonLines { schema } => decode_json_lines(&buffer, schema)?,
        SourceKind::Csv { schema, options } => {
            decode_csv_with_map(&buffer, schema, options, column_map)?
        }
    };
    apply_relational(plan, rows)
}

fn positional_map(schema: &Schema) -> Vec<(String, u32)> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| (field.name.clone(), index as u32))
        .collect()
}

fn resolve_map_from_split(
    split: &Split,
    schema: &Schema,
    options: &CsvOptions,
) -> Result<Option<Vec<(String, u32)>>> {
    let header = if split.head_complete {
        split.head.as_deref()
    } else {
        split.records.first().map(Vec::as_slice)
    };
    match header {
        Some(header) => Ok(Some(resolve_csv_column_map(header, schema, options)?)),
        None => Ok(None),
    }
}

fn split_lines(block: &[u8], is_last: bool) -> Split {
    let mut head = None;
    let mut head_complete = false;
    let mut records = Vec::new();
    let mut start = 0;
    let mut pos = 0;
    while let Some(offset) = block[pos..].iter().position(|&byte| byte == b'\n') {
        let end = pos + offset + 1;
        let span = block[start..end].to_vec();
        if head.is_none() {
            head = Some(span);
            head_complete = true;
        } else {
            records.push(span);
        }
        pos = end;
        start = end;
    }
    finish_split(block, start, head, head_complete, records, is_last)
}

fn split_csv_records(block: &[u8], delimiter: u8, is_last: bool) -> Split {
    split_csv_records_with_state(
        block,
        delimiter,
        is_last,
        CsvScanState {
            in_quotes: false,
            at_field_start: true,
        },
    )
}

/// Scanner state carried across block boundaries: whether the current record
/// is inside a quoted field, and whether the next byte starts a new field.
#[derive(Clone, Copy)]
struct CsvScanState {
    in_quotes: bool,
    at_field_start: bool,
}

/// Runs the CSV scanner over `bytes`, returning the state at the end. Used to
/// recover the quote state at the start of a block from its predecessor's
/// tail (the tail begins mid-record).
fn csv_state_after(bytes: &[u8], delimiter: u8) -> CsvScanState {
    csv_state_after_with_state(
        bytes,
        delimiter,
        CsvScanState {
            in_quotes: false,
            at_field_start: true,
        },
    )
}

fn csv_state_after_with_state(
    bytes: &[u8],
    delimiter: u8,
    mut state: CsvScanState,
) -> CsvScanState {
    let mut pos = 0;
    while pos < bytes.len() {
        let byte = bytes[pos];
        if state.in_quotes {
            if byte == b'"' && bytes.get(pos + 1) == Some(&b'"') {
                pos += 2;
                continue;
            }
            if byte == b'"' {
                state.in_quotes = false;
                state.at_field_start = false;
            }
            pos += 1;
            continue;
        }
        match byte {
            b'"' if state.at_field_start => {
                state.in_quotes = true;
                state.at_field_start = false;
                pos += 1;
            }
            b'\n' => {
                state.in_quotes = false;
                state.at_field_start = true;
                pos += 1;
            }
            byte if byte == delimiter => {
                state.at_field_start = true;
                pos += 1;
            }
            _ => {
                state.at_field_start = false;
                pos += 1;
            }
        }
    }
    state
}

fn split_csv_records_with_state(
    block: &[u8],
    delimiter: u8,
    is_last: bool,
    mut state: CsvScanState,
) -> Split {
    let mut head = None;
    let mut head_complete = false;
    let mut records = Vec::new();
    let mut start = 0;
    let mut pos = 0;
    while pos < block.len() {
        let byte = block[pos];
        if state.in_quotes {
            if byte == b'"' && block.get(pos + 1) == Some(&b'"') {
                pos += 2;
                continue;
            }
            if byte == b'"' {
                state.in_quotes = false;
                state.at_field_start = false;
            }
            pos += 1;
            continue;
        }
        match byte {
            b'"' if state.at_field_start => {
                state.in_quotes = true;
                state.at_field_start = false;
                pos += 1;
            }
            b'\n' => {
                let end = pos + 1;
                let span = block[start..end].to_vec();
                if head.is_none() {
                    head = Some(span);
                    head_complete = true;
                } else {
                    records.push(span);
                }
                start = end;
                state.at_field_start = true;
                pos = end;
            }
            byte if byte == delimiter => {
                state.at_field_start = true;
                pos += 1;
            }
            _ => {
                state.at_field_start = false;
                pos += 1;
            }
        }
    }
    finish_split(block, start, head, head_complete, records, is_last)
}

fn finish_split(
    block: &[u8],
    start: usize,
    mut head: Option<Vec<u8>>,
    mut head_complete: bool,
    mut records: Vec<Vec<u8>>,
    is_last: bool,
) -> Split {
    let trailing = &block[start..];
    if trailing.is_empty() {
        return Split {
            head,
            head_complete,
            records,
            tail: Vec::new(),
        };
    }
    let span = trailing.to_vec();
    if is_last {
        // EOF acts as a record terminator: the trailing fragment is a record.
        if head.is_none() {
            head = Some(span);
            head_complete = true;
        } else {
            records.push(span);
        }
        Split {
            head,
            head_complete,
            records,
            tail: Vec::new(),
        }
    } else if head.is_none() {
        // The whole block is one mid-record fragment: held as the head.
        Split {
            head: Some(span.clone()),
            head_complete: false,
            records,
            tail: span,
        }
    } else {
        Split {
            head,
            head_complete,
            records,
            tail: span,
        }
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
    decode_csv_with_map(input, schema, options, None)
}

fn decode_csv_with_map(
    input: &[u8],
    schema: &Schema,
    options: &CsvOptions,
    column_map: Option<&[(String, u32)]>,
) -> Result<Vec<Row>> {
    let text = std::str::from_utf8(input).map_err(|error| {
        ComputeError::InvalidStructuredInput(format!("CSV input is not valid UTF-8: {error}"))
    })?;

    if options.delimiter == b'\n' || options.delimiter == b'\r' || options.delimiter == b'"' {
        return Err(ComputeError::InvalidStructuredInput(
            "CSV delimiter cannot be a newline or quote".to_string(),
        ));
    }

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

fn decode_csv_record(
    record: &[u8],
    schema: &Schema,
    options: &CsvOptions,
    column_map: &[(String, u32)],
    row_number: usize,
) -> Result<Row> {
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(options.delimiter)
        .has_headers(false)
        .from_reader(record);
    let parsed = reader.records().next().transpose()?.ok_or_else(|| {
        ComputeError::InvalidStructuredInput(format!(
            "CSV head merge produced an empty record at row {row_number}"
        ))
    })?;
    if !options.has_header && parsed.len() != schema.fields().len() {
        return Err(ComputeError::InvalidStructuredInput(format!(
            "CSV record {row_number} has {} fields, expected {}",
            parsed.len(),
            schema.fields().len()
        )));
    }
    let mut row = Row::new();
    let column_by_name: std::collections::HashMap<&str, u32> = column_map
        .iter()
        .map(|(name, index)| (name.as_str(), *index))
        .collect();
    for field in schema.fields() {
        let column_index = column_by_name
            .get(field.name.as_str())
            .copied()
            .ok_or_else(|| {
                ComputeError::InvalidStructuredInput(format!(
                    "CSV column map is missing field {}",
                    field.name
                ))
            })? as usize;
        row.insert(
            field.name.clone(),
            decode_csv_field(parsed.get(column_index), field, row_number)?,
        );
    }
    Ok(row)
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
    let line = record_text(record);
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

fn record_text(record: &[u8]) -> std::borrow::Cow<'_, str> {
    let mut end = record.len();
    let mut stripped_newline = false;
    if end > 0 && record[end - 1] == b'\n' {
        end -= 1;
        stripped_newline = true;
    }
    if stripped_newline && end > 0 && record[end - 1] == b'\r' {
        end -= 1;
    }
    String::from_utf8_lossy(&record[..end])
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
