use std::borrow::Cow;
use std::collections::HashMap;
use std::ops::Range;

use quark_plan::{CsvOptions, DataType, Field, LogicalPlan, Schema};
use serde::Deserialize;

use crate::error::{ComputeError, Result};
use crate::logical::apply_relational;
use crate::row::Row;
use crate::types::Value;

pub(crate) fn scan_source<'a>(plan: &'a LogicalPlan, input: &'a [u8]) -> Result<Vec<Row<'a>>> {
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
    /// The complete head and the records as one contiguous slice of the
    /// block, so decoding both together needs no concatenation. Empty when
    /// the head is incomplete.
    body: &'a [u8],
    /// Raw trailing partial record (bytes after the last record terminator);
    /// empty when the block ends on a terminator or when EOF terminates it.
    tail: &'a [u8],
}

/// A block scanned without its predecessor's head context. Borrows the block
/// bytes; the caller keeps them alive until the head merge resolves.
pub struct BlockScan<'a> {
    /// Raw first record (with terminator) held for the head merge; the whole
    /// block when it is an unterminated fragment. `None` for empty blocks.
    head: Option<&'a [u8]>,
    /// Whether `head` is a complete record.
    head_complete: bool,
    /// Decoded and evaluated rows (relational ops applied). Empty when
    /// decoding was deferred to the head merge.
    pub rows: Vec<Row<'a>>,
    /// Raw complete records after the head (newline-terminated, except the
    /// final one at EOF). Held undecoded for header-CSV blocks whose column
    /// map only arrives with the head context; empty otherwise.
    records: &'a [u8],
    /// Raw trailing partial record bytes (empty on the last block).
    pub tail: &'a [u8],
    /// CSV name->index column map resolved by this block (the header consumer).
    pub csv_column_map: Option<CsvColumnMap>,
}

/// The result of merging the predecessor's tail with the held head.
pub struct MergedBlock<'a> {
    /// Rows resolved by the head merge: the single head record for
    /// Lines/JSONL/headerless CSV, or the head plus deferred records for header
    /// CSV once the column map arrives. Eagerly scanned rows are not included;
    /// callers order `merged.rows ++ scan.rows`.
    pub rows: Vec<Row<'a>>,
    /// Raw trailing partial record bytes to report for the successor.
    pub tail: Vec<u8>,
    /// CSV name->index column map to report (propagated or resolved from the
    /// header by this block's merge).
    pub csv_column_map: Option<CsvColumnMap>,
}

/// A `BlockScan` skeleton that owns its block bytes, so it can cross a
/// `'static` boundary (e.g. `tokio::task::spawn_blocking`) without copying
/// them. The raw head/records/tail sections survive as ranges into the owned
/// block; rows must have been consumed before conversion.
pub struct OwnedBlockScan {
    block: Vec<u8>,
    head: Option<Range<usize>>,
    head_complete: bool,
    /// Header-CSV deferred records; empty otherwise.
    records: Range<usize>,
    tail: Range<usize>,
    pub csv_column_map: Option<CsvColumnMap>,
}

/// The plain-data skeleton of a `BlockScan`: ranges into the block instead of
/// slices. Extracting it consumes the scan and ends its borrow of the block,
/// which can then be moved into an `OwnedBlockScan`.
pub struct ScanParts {
    head: Option<Range<usize>>,
    head_complete: bool,
    records: Range<usize>,
    tail: Range<usize>,
    csv_column_map: Option<CsvColumnMap>,
}

impl BlockScan<'_> {
    /// Converts the scan skeleton into ranges relative to `block`, consuming
    /// the scan. The rows must already be consumed: they borrow the block and
    /// cannot cross the ownership transfer.
    pub fn into_parts(self, block: &[u8]) -> ScanParts {
        debug_assert!(
            self.rows.is_empty(),
            "rows must be consumed before extracting scan parts"
        );
        ScanParts {
            head: self.head.map(|head| subslice_range(block, head)),
            head_complete: self.head_complete,
            records: subslice_range(block, self.records),
            tail: subslice_range(block, self.tail),
            csv_column_map: self.csv_column_map,
        }
    }
}

impl OwnedBlockScan {
    /// Assembles the owned scan from the extracted skeleton and the block it
    /// was scanned from. The ranges stay valid because the block is moved,
    /// never reallocated.
    pub fn new(parts: ScanParts, block: Vec<u8>) -> Self {
        Self {
            block,
            head: parts.head,
            head_complete: parts.head_complete,
            records: parts.records,
            tail: parts.tail,
            csv_column_map: parts.csv_column_map,
        }
    }

    /// Reborrows the owned block as a `BlockScan` (rows empty -- already
    /// consumed by the eager scan) so `merge_scan_block` is reused unchanged.
    pub fn as_scan(&self) -> BlockScan<'_> {
        BlockScan {
            head: self.head.clone().map(|range| &self.block[range]),
            head_complete: self.head_complete,
            rows: Vec::new(),
            records: &self.block[self.records.clone()],
            tail: &self.block[self.tail.clone()],
            csv_column_map: self.csv_column_map.clone(),
        }
    }
}

/// The range of `sub` within `base`, computed from pointer offsets. Empty
/// subslices map to `0..0` regardless of provenance (scans use detached empty
/// slices for absent sections).
fn subslice_range(base: &[u8], sub: &[u8]) -> Range<usize> {
    if sub.is_empty() {
        return 0..0;
    }
    let base_start = base.as_ptr() as usize;
    let sub_start = sub.as_ptr() as usize;
    debug_assert!(
        sub_start >= base_start && sub_start + sub.len() <= base_start + base.len(),
        "subslice does not point into the base block"
    );
    let start = sub_start - base_start;
    start..start + sub.len()
}

/// Scans a block for a multi-block source. The first record is held raw when
/// the block has a predecessor; decoding may be deferred when the CSV column
/// map is only resolvable once the head context arrives.
pub fn scan_block<'a>(
    plan: &'a LogicalPlan,
    block: &'a [u8],
    is_last: bool,
    has_predecessor: bool,
) -> Result<BlockScan<'a>> {
    match source_node(plan)? {
        SourceKind::Lines | SourceKind::JsonLines { .. } => {
            let split = split_lines(block, is_last);
            let (rows, _) = decode_records(plan, &split, !has_predecessor, None)?;
            Ok(BlockScan {
                head: split.head,
                head_complete: split.head_complete,
                rows,
                records: &[],
                tail: split.tail,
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
                    (Vec::new(), split.records)
                } else {
                    let (rows, _) = decode_records(plan, &split, false, None)?;
                    (rows, &[][..])
                };
                return Ok(BlockScan {
                    head: split.head,
                    head_complete: split.head_complete,
                    rows,
                    records,
                    tail: split.tail,
                    csv_column_map: None,
                });
            }
            let (rows, column_map) = decode_records(plan, &split, true, None)?;
            Ok(BlockScan {
                head: split.head,
                head_complete: split.head_complete,
                rows,
                records: &[],
                tail: split.tail,
                csv_column_map: column_map,
            })
        }
    }
}

/// Merges the predecessor's tail artifact into the held head and completes
/// any decoding deferred by `scan_block`.
pub fn merge_scan_block<'a>(
    plan: &'a LogicalPlan,
    scan: BlockScan<'a>,
    pred_tail: &[u8],
    context_map: Option<CsvColumnMap>,
    is_last: bool,
) -> Result<MergedBlock<'a>> {
    let mut merged = Vec::with_capacity(pred_tail.len() + scan.head.map_or(0, <[u8]>::len));
    merged.extend_from_slice(pred_tail);
    if let Some(head) = scan.head {
        merged.extend_from_slice(head);
    }
    let complete = scan.head_complete || is_last || merged.is_empty();

    match source_node(plan)? {
        SourceKind::Lines => {
            let mut rows = Vec::new();
            let mut tail = scan.tail.to_vec();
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
            let mut tail = scan.tail.to_vec();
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
            //
            // Resolve the column map from the joined head record (a header
            // spanning the boundary) or decode it against the propagated map.
            // Partial records are held as the successor's tail instead.
            let (head_rows, resolved_map) = if merged.is_empty() || !complete {
                (Vec::new(), None)
            } else {
                let (rows, map) =
                    decode_csv_with_map(&merged, schema, options, context_map.as_ref())?;
                (apply_relational(plan, rows)?, map)
            };

            // The block's complete records decode with the freshly resolved
            // map (when this merge consumed the header) or the propagated one.
            // Headerless CSV decoded its records eagerly and defers nothing.
            let records_rows = if options.has_header {
                let records_map = resolved_map.as_ref().or(context_map.as_ref());
                let (rows, _) = decode_csv_with_map(scan.records, schema, options, records_map)?;
                apply_relational(plan, rows)?
            } else {
                Vec::new()
            };

            let mut rows = head_rows;
            rows.extend(records_rows);

            Ok(MergedBlock {
                rows,
                tail: if !complete && !merged.is_empty() {
                    merged
                } else {
                    scan.tail.to_vec()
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

fn decode_records<'a>(
    plan: &'a LogicalPlan,
    split: &Split<'a>,
    include_head: bool,
    column_map: Option<&CsvColumnMap>,
) -> Result<(Vec<Row<'a>>, Option<CsvColumnMap>)> {
    // The head and the records are adjacent slices of the block, so decoding
    // them together borrows the contiguous `body` instead of concatenating.
    let buffer = if include_head && split.head_complete && split.head.is_some() {
        split.body
    } else {
        split.records
    };
    let (rows, resolved_map) = match source_node(plan)? {
        SourceKind::Lines => (decode_lines(buffer), None),
        SourceKind::JsonLines { schema } => (decode_json_lines(buffer, schema)?, None),
        SourceKind::Csv { schema, options } => {
            decode_csv_with_map(buffer, schema, options, column_map)?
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
                body: &[],
                tail: &[],
            }
        } else if is_last {
            Split {
                head: Some(block),
                head_complete: true,
                records: &[],
                body: block,
                tail: &[],
            }
        } else {
            Split {
                head: Some(block),
                head_complete: false,
                records: &[],
                body: &[],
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
        body: &block[..records_end],
        tail: &block[records_end..],
    }
}

fn decode_lines(input: &[u8]) -> Vec<Row<'_>> {
    // Valid UTF-8 lines borrow the input block; the lossy fallback owns them.
    match String::from_utf8_lossy(input) {
        Cow::Borrowed(text) => text
            .lines()
            .map(|line| Row::line(Cow::Borrowed(line)))
            .collect(),
        Cow::Owned(text) => text
            .lines()
            .map(|line| Row::line(Cow::Owned(line.to_owned())))
            .collect(),
    }
}

fn decode_lines_record(record: &[u8]) -> Row<'static> {
    let mut end = record.len();
    let mut stripped_newline = false;
    if end > 0 && record[end - 1] == b'\n' {
        end -= 1;
        stripped_newline = true;
    }
    if stripped_newline && end > 0 && record[end - 1] == b'\r' {
        end -= 1;
    }
    Row::line(Cow::Owned(
        String::from_utf8_lossy(&record[..end]).into_owned(),
    ))
}

pub(crate) fn decode_csv<'a>(
    input: &[u8],
    schema: &'a Schema,
    options: &CsvOptions,
) -> Result<Vec<Row<'a>>> {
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
fn decode_csv_with_map<'a>(
    input: &[u8],
    schema: &'a Schema,
    options: &CsvOptions,
    column_map: Option<&CsvColumnMap>,
) -> Result<(Vec<Row<'a>>, Option<CsvColumnMap>)> {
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
            let by_name: HashMap<&str, usize> = map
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
    let fields: Vec<(&'a Field, usize)> = schema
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
            let mut row = Row::with_capacity(fields.len());
            for (field, column_index) in fields.iter().copied() {
                row.insert(
                    field.name.as_str(),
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

fn decode_csv_field(raw: Option<&str>, field: &Field, row_number: usize) -> Result<Value<'static>> {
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
            // The `csv` reader reuses its record buffer, so CSV values are
            // detached into owned strings.
            decode_text_value(value, field, format!("CSV row {row_number}")).map(Value::into_owned)
        }
    }
}

pub(crate) fn decode_json_lines<'a>(input: &'a [u8], schema: &'a Schema) -> Result<Vec<Row<'a>>> {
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

fn decode_json_line_record<'a>(record: &[u8], schema: &'a Schema) -> Result<Option<Row<'a>>> {
    let line = record_text(record)?;
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    // The joined record buffer is local to the head merge, so the row is
    // rebuilt to own its values; field names still borrow the schema. The
    // decoder inserts exactly one field per schema field, in schema order.
    let row = decode_json_line(trimmed, schema, 1)?;
    let mut owned = Row::with_capacity(schema.fields().len());
    for (field, value) in schema.fields().iter().zip(row.into_values()) {
        owned.insert(field.name.as_str(), value.into_owned());
    }
    Ok(Some(owned))
}

/// A JSON object key. The newtype keeps serde borrowing the key text from
/// the input line whenever it contains no escapes.
#[derive(Deserialize, PartialEq, Eq, Hash)]
struct JsonKey<'a>(#[serde(borrow)] Cow<'a, str>);

impl std::borrow::Borrow<str> for JsonKey<'_> {
    fn borrow(&self) -> &str {
        &self.0
    }
}

/// A decoded JSON scalar. Strings borrow the input line when they contain no
/// escapes; nested arrays/objects land in `Other` and are rejected per field.
#[derive(Deserialize)]
#[serde(untagged)]
enum JsonValue<'a> {
    Null,
    Boolean(bool),
    Number(serde_json::Number),
    Str(#[serde(borrow)] Cow<'a, str>),
    Other(serde_json::Value),
}

#[derive(Deserialize)]
struct JsonRecord<'a>(#[serde(borrow)] HashMap<JsonKey<'a>, JsonValue<'a>>);

fn parse_json_object<'a>(
    line: &'a str,
    line_number: usize,
) -> Result<HashMap<JsonKey<'a>, JsonValue<'a>>> {
    match serde_json::from_str::<JsonRecord<'a>>(line) {
        Ok(JsonRecord(object)) => Ok(object),
        // Re-parse on the failure path only, to keep the error split:
        // malformed JSON reports the parser error, valid non-object JSON
        // reports the shape.
        Err(_) => match serde_json::from_str::<serde_json::Value>(line) {
            Ok(_) => Err(ComputeError::InvalidStructuredInput(format!(
                "JSON Lines line {line_number} is not an object"
            ))),
            Err(error) => Err(ComputeError::InvalidStructuredInput(format!(
                "JSON Lines line {line_number} is malformed: {error}"
            ))),
        },
    }
}

fn decode_json_line<'a>(line: &'a str, schema: &'a Schema, line_number: usize) -> Result<Row<'a>> {
    let mut object = parse_json_object(line, line_number)?;

    let mut row = Row::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let value = object.remove(field.name.as_str());
        row.insert(
            field.name.as_str(),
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

fn decode_json_field<'a>(
    value: Option<JsonValue<'a>>,
    field: &Field,
    line_number: usize,
) -> Result<Value<'a>> {
    match value {
        None | Some(JsonValue::Null) if field.nullable => Ok(Value::Null),
        None | Some(JsonValue::Null) => Err(ComputeError::NullabilityViolation(format!(
            "JSON Lines line {line_number} field {} is required",
            field.name
        ))),
        Some(JsonValue::Str(value)) => match field.data_type {
            // The decoded string is passed through as-is: borrowed from the
            // line when it had no escapes, owned otherwise.
            DataType::Utf8 => Ok(Value::Utf8(value)),
            _ => decode_text_value(&value, field, format!("JSON Lines line {line_number}"))
                .map(Value::into_owned),
        },
        Some(JsonValue::Number(value)) => decode_json_number(&value, field, line_number),
        Some(JsonValue::Boolean(value)) => match field.data_type {
            DataType::Boolean => Ok(Value::Boolean(value)),
            _ => Err(ComputeError::InvalidStructuredInput(format!(
                "JSON Lines line {line_number} field {} cannot decode boolean as {:?}",
                field.name, field.data_type
            ))),
        },
        Some(JsonValue::Other(other)) => Err(ComputeError::InvalidStructuredInput(format!(
            "JSON Lines line {line_number} field {} has unsupported value {other}",
            field.name
        ))),
    }
}

fn decode_json_number(
    value: &serde_json::Number,
    field: &Field,
    line_number: usize,
) -> Result<Value<'static>> {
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

fn decode_text_value<'v>(value: &'v str, field: &Field, context: String) -> Result<Value<'v>> {
    match field.data_type {
        DataType::Utf8 => Ok(Value::Utf8(Cow::Borrowed(value))),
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

#[cfg(test)]
mod tests {
    use quark_plan::{CsvOptions, DataType, Field, LogicalPlan, Schema};

    use super::{BlockScan, OwnedBlockScan, merge_scan_block, scan_block};

    fn lines_plan() -> LogicalPlan {
        LogicalPlan::Lines {
            input: Box::new(LogicalPlan::TextFile {
                path: "/input.log".to_string(),
            }),
        }
    }

    fn json_lines_plan() -> LogicalPlan {
        LogicalPlan::JsonLines {
            path: "/input.jsonl".to_string(),
            schema: schema(),
        }
    }

    fn csv_plan(has_header: bool) -> LogicalPlan {
        LogicalPlan::Csv {
            path: "/input.csv".to_string(),
            schema: schema(),
            options: CsvOptions {
                has_header,
                delimiter: b',',
                has_embedded_newlines: false,
            },
        }
    }

    fn schema() -> Schema {
        Schema::new([
            Field::new("path", DataType::Utf8, false),
            Field::new("status", DataType::Int64, false),
        ])
        .unwrap()
    }

    /// The raw skeleton of a scan, detached from the block for comparison.
    #[derive(Debug, PartialEq, Eq)]
    struct Skeleton {
        head: Option<Vec<u8>>,
        head_complete: bool,
        records: Vec<u8>,
        tail: Vec<u8>,
        has_column_map: bool,
    }

    impl Skeleton {
        fn of(scan: &BlockScan<'_>) -> Self {
            Self {
                head: scan.head.map(<[u8]>::to_vec),
                head_complete: scan.head_complete,
                records: scan.records.to_vec(),
                tail: scan.tail.to_vec(),
                has_column_map: scan.csv_column_map.is_some(),
            }
        }
    }

    /// Scans `block`, consumes the rows, and asserts that the skeleton
    /// survives the round-trip through `OwnedBlockScan` unchanged.
    fn assert_roundtrip(plan: &LogicalPlan, block: &[u8], is_last: bool) -> OwnedBlockScan {
        let mut scan = scan_block(plan, block, is_last, true).unwrap();
        scan.rows = Vec::new();
        let expected = Skeleton::of(&scan);
        let parts = scan.into_parts(block);
        let owned = OwnedBlockScan::new(parts, block.to_vec());
        assert_eq!(Skeleton::of(&owned.as_scan()), expected);
        owned
    }

    #[test]
    fn lines_scan_roundtrips_through_owned_scan() {
        let plan = lines_plan();
        let owned = assert_roundtrip(&plan, b"alpha\nbeta\ngamma", false);
        let scan = owned.as_scan();
        assert_eq!(scan.head, Some(&b"alpha\n"[..]));
        assert!(scan.head_complete);
        assert_eq!(scan.tail, b"gamma");
    }

    #[test]
    fn json_lines_scan_roundtrips_through_owned_scan() {
        let plan = json_lines_plan();
        assert_roundtrip(
            &plan,
            b"{\"path\":\"/a\",\"status\":200}\n{\"path\":\"/b\",\"status\":500}\n{\"path\":\"/c\"",
            false,
        );
    }

    #[test]
    fn header_csv_scan_roundtrips_deferred_records() {
        let plan = csv_plan(true);
        let owned = assert_roundtrip(&plan, b"/a,200\n/b,500\n/c,404\n/d,30", false);
        let scan = owned.as_scan();
        // Header-CSV defers its complete records to the head merge.
        assert_eq!(scan.records, b"/b,500\n/c,404\n");
        assert_eq!(scan.tail, b"/d,30");
    }

    #[test]
    fn headerless_csv_scan_roundtrips_through_owned_scan() {
        let plan = csv_plan(false);
        let owned = assert_roundtrip(&plan, b"/a,200\n/b,500\n", true);
        let scan = owned.as_scan();
        // Headerless CSV decodes its records eagerly and defers nothing.
        assert_eq!(scan.records, b"");
        assert_eq!(scan.tail, b"");
    }

    #[test]
    fn empty_block_roundtrips_through_owned_scan() {
        let plan = lines_plan();
        let owned = assert_roundtrip(&plan, b"", false);
        assert_eq!(owned.as_scan().head, None);
    }

    #[test]
    fn unterminated_head_roundtrips_through_owned_scan() {
        let plan = lines_plan();
        let owned = assert_roundtrip(&plan, b"no newline here", false);
        let scan = owned.as_scan();
        assert_eq!(scan.head, Some(&b"no newline here"[..]));
        assert!(!scan.head_complete);
        assert_eq!(scan.tail, b"no newline here");
    }

    #[test]
    fn merge_scan_block_accepts_reborrowed_scan() {
        let plan = lines_plan();
        let owned = assert_roundtrip(&plan, b"lpha\nbeta\ngamma", false);
        let merged = merge_scan_block(&plan, owned.as_scan(), b"a", None, false).unwrap();
        assert_eq!(merged.rows.len(), 1);
        assert_eq!(merged.tail, b"gamma");
    }
}
