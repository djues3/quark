use std::fmt::Alignment;
use std::io::{self, Write};

use console::Term;
use quark_client::prelude::{DataType, Schema};
use serde_json::{Map, Value};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

const DEFAULT_TERMINAL_WIDTH: usize = 120;
const MAX_CELL_WIDTH: usize = 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RenderStats {
    pub(super) shown_columns: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ColumnSlot {
    Col(usize),
    Ellipsis,
}

fn terminal_width() -> usize {
    if let Some((_, cols)) = Term::stdout().size_checked()
        && cols > 0
    {
        return usize::from(cols);
    }
    if let Ok(raw) = std::env::var("COLUMNS")
        && let Ok(cols) = raw.parse::<usize>()
        && cols > 0
    {
        return cols;
    }
    DEFAULT_TERMINAL_WIDTH
}

fn type_name(data_type: &DataType) -> &'static str {
    match data_type {
        DataType::Utf8 => "utf8",
        DataType::Int64 => "int64",
        DataType::Float64 => "float64",
        DataType::Boolean => "boolean",
        DataType::Timestamp => "timestamp",
    }
}

fn single_line(text: &str) -> String {
    let mut line = String::new();
    for ch in text.chars() {
        if ch.is_control() {
            line.extend(ch.escape_default());
        } else {
            line.push(ch);
        }
    }
    line
}

fn truncate_to_width(text: &str, max_width: usize) -> String {
    if text.width() <= max_width {
        return text.to_string();
    }
    if max_width == 0 {
        return String::new();
    }
    if max_width == 1 {
        return "…".to_string();
    }
    let limit = max_width - 1;
    let mut out = String::new();
    let mut used = 0usize;
    for ch in text.chars() {
        let w = ch.width().unwrap_or(0);
        if used + w > limit {
            break;
        }
        out.push(ch);
        used += w;
    }
    out.push('…');
    out
}

fn cell(value: Option<&Value>, data_type: &DataType, max_cell_width: usize) -> String {
    let raw = match value {
        None | Some(Value::Null) => "NULL".into(),
        Some(Value::String(text)) if *data_type == DataType::Timestamp => {
            single_line(&text.replacen('T', " ", 1))
        }
        Some(Value::String(text)) => single_line(text),
        Some(value) => value.to_string(),
    };
    truncate_to_width(&raw, max_cell_width)
}

fn select_columns(col_widths: &[usize], max_width: usize) -> Vec<ColumnSlot> {
    let n = col_widths.len();
    if n == 0 {
        return Vec::new();
    }
    let total_width = 1 + col_widths.iter().map(|w| w + 3).sum::<usize>();
    if total_width <= max_width || n <= 1 {
        return (0..n).map(ColumnSlot::Col).collect();
    }

    // Reserve leading `│` (1) + ellipsis column ` … │` (4) + leftmost column.
    let mut used = 1 + 4 + (col_widths[0] + 3);
    let mut left_end = 1usize; // exclusive
    let mut right_start = n; // inclusive
    let mut pick_right = true;

    while left_end < right_start {
        let mut progressed = false;
        for _ in 0..2 {
            if left_end >= right_start {
                break;
            }
            if pick_right {
                let candidate = right_start - 1;
                let cost = col_widths[candidate] + 3;
                if used + cost <= max_width {
                    used += cost;
                    right_start = candidate;
                    progressed = true;
                }
            } else {
                let candidate = left_end;
                let cost = col_widths[candidate] + 3;
                if used + cost <= max_width {
                    used += cost;
                    left_end += 1;
                    progressed = true;
                }
            }
            pick_right = !pick_right;
            if progressed {
                break;
            }
        }
        if !progressed {
            break;
        }
    }

    let mut slots = Vec::with_capacity(left_end + 1 + (n - right_start));
    for idx in 0..left_end {
        slots.push(ColumnSlot::Col(idx));
    }
    if left_end < right_start {
        slots.push(ColumnSlot::Ellipsis);
    }
    for idx in right_start..n {
        slots.push(ColumnSlot::Col(idx));
    }
    slots
}

fn border(
    out: &mut impl Write,
    widths: &[usize],
    left: char,
    join: char,
    right: char,
) -> io::Result<()> {
    write!(out, "{left}")?;
    for (i, width) in widths.iter().enumerate() {
        if i > 0 {
            write!(out, "{join}")?;
        }
        write!(out, "{}", "─".repeat(width + 2))?;
    }
    writeln!(out, "{right}")
}

fn row<'a>(
    out: &mut impl Write,
    widths: &[usize],
    cells: impl Iterator<Item = (&'a str, Alignment)>,
) -> io::Result<()> {
    write!(out, "│")?;
    for (width, (text, alignment)) in widths.iter().zip(cells) {
        let padding = width - text.width();
        let left = match alignment {
            Alignment::Left => 0,
            Alignment::Center => padding / 2,
            Alignment::Right => padding,
        };
        let right = padding - left;
        write!(out, " {:left$}{text}{:right$} │", "", "")?;
    }
    writeln!(out)
}

pub(super) fn write(
    out: &mut impl Write,
    schema: &Schema,
    rows: &[Map<String, Value>],
) -> io::Result<RenderStats> {
    write_with_max_width(out, schema, rows, terminal_width())
}

pub(super) fn write_with_max_width(
    out: &mut impl Write,
    schema: &Schema,
    rows: &[Map<String, Value>],
    max_width: usize,
) -> io::Result<RenderStats> {
    let fields = schema.fields();
    let max_cell = MAX_CELL_WIDTH.min(max_width.saturating_sub(4).max(1));
    let names: Vec<_> = fields
        .iter()
        .map(|f| truncate_to_width(&single_line(&f.name), max_cell))
        .collect();
    let types: Vec<_> = fields.iter().map(|f| type_name(&f.data_type)).collect();
    let mut col_widths: Vec<_> = names
        .iter()
        .zip(&types)
        .map(|(name, ty)| name.width().max(ty.width()))
        .collect();

    let rendered_rows: Vec<Vec<String>> = rows
        .iter()
        .map(|record| {
            fields
                .iter()
                .map(|f| cell(record.get(&f.name), &f.data_type, max_cell))
                .collect()
        })
        .collect();
    for values in &rendered_rows {
        for (width, value) in col_widths.iter_mut().zip(values) {
            *width = (*width).max(value.width());
        }
    }

    let slots = select_columns(&col_widths, max_width);
    let shown_columns = slots
        .iter()
        .filter(|slot| matches!(slot, ColumnSlot::Col(_)))
        .count();
    let widths: Vec<usize> = slots
        .iter()
        .map(|slot| match *slot {
            ColumnSlot::Col(idx) => col_widths[idx],
            ColumnSlot::Ellipsis => 1,
        })
        .collect();

    border(out, &widths, '┌', '┬', '┐')?;
    row(
        out,
        &widths,
        slots.iter().map(|slot| match *slot {
            ColumnSlot::Col(idx) => (names[idx].as_str(), Alignment::Center),
            ColumnSlot::Ellipsis => ("…", Alignment::Center),
        }),
    )?;
    row(
        out,
        &widths,
        slots.iter().map(|slot| match *slot {
            ColumnSlot::Col(idx) => (types[idx], Alignment::Center),
            ColumnSlot::Ellipsis => ("", Alignment::Center),
        }),
    )?;
    if !rendered_rows.is_empty() {
        border(out, &widths, '├', '┼', '┤')?;
    }
    for values in &rendered_rows {
        row(
            out,
            &widths,
            slots.iter().map(|slot| match *slot {
                ColumnSlot::Col(idx) => {
                    let alignment = match fields[idx].data_type {
                        DataType::Int64 | DataType::Float64 => Alignment::Right,
                        _ => Alignment::Left,
                    };
                    (values[idx].as_str(), alignment)
                }
                ColumnSlot::Ellipsis => ("…", Alignment::Center),
            }),
        )?;
    }
    border(out, &widths, '└', '┴', '┘')?;
    Ok(RenderStats { shown_columns })
}
