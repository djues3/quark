use std::fmt::Alignment;
use std::io::{self, Write};

use quark_client::prelude::DataType;
use quark_sql::SqlQueryResult;
use serde_json::Value;
use unicode_width::UnicodeWidthStr;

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

fn cell(value: Option<&Value>, data_type: &DataType) -> String {
    match value {
        None | Some(Value::Null) => "NULL".into(),
        Some(Value::String(text)) if *data_type == DataType::Timestamp => {
            single_line(&text.replacen('T', " ", 1))
        }
        Some(Value::String(text)) => single_line(text),
        Some(value) => value.to_string(),
    }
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

pub(super) fn write(out: &mut impl Write, result: &SqlQueryResult) -> io::Result<()> {
    let fields = result.schema.fields();
    let names: Vec<_> = fields.iter().map(|f| single_line(&f.name)).collect();
    let types: Vec<_> = fields.iter().map(|f| type_name(&f.data_type)).collect();
    let mut widths: Vec<_> = names
        .iter()
        .zip(&types)
        .map(|(name, ty)| name.width().max(ty.width()))
        .collect();
    let cells = |record: &serde_json::Map<String, Value>| {
        fields
            .iter()
            .map(|f| cell(record.get(&f.name), &f.data_type))
            .collect::<Vec<_>>()
    };
    for record in &result.rows {
        for (width, value) in widths.iter_mut().zip(cells(record)) {
            *width = (*width).max(value.width());
        }
    }

    border(out, &widths, '┌', '┬', '┐')?;
    row(
        out,
        &widths,
        names.iter().map(|name| (name.as_str(), Alignment::Center)),
    )?;
    row(
        out,
        &widths,
        types.iter().map(|ty| (*ty, Alignment::Center)),
    )?;
    if !result.rows.is_empty() {
        border(out, &widths, '├', '┼', '┤')?;
    }
    for record in &result.rows {
        let values = cells(record);
        row(
            out,
            &widths,
            values.iter().zip(fields).map(|(value, f)| {
                let alignment = match f.data_type {
                    DataType::Int64 | DataType::Float64 => Alignment::Right,
                    _ => Alignment::Left,
                };
                (value.as_str(), alignment)
            }),
        )?;
    }
    border(out, &widths, '└', '┴', '┘')
}
