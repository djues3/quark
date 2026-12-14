use std::io::{self, IsTerminal, Write};
use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use quark_sql::{SqlQueryResult, SqlSession};

use super::ClientConfig;

mod repl;
mod table;

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub enum Format {
    Table,
    Jsonl,
}

impl Format {
    fn for_terminal(is_terminal: bool) -> Self {
        if is_terminal {
            Self::Table
        } else {
            Self::Jsonl
        }
    }

    fn write(self, out: &mut impl Write, result: &SqlQueryResult) -> Result<Option<usize>> {
        let shown = match self {
            Self::Table => Some(table::write(out, result)?.shown_columns),
            Self::Jsonl => {
                for row in &result.rows {
                    serde_json::to_writer(&mut *out, row)?;
                    writeln!(out)?;
                }
                None
            }
        };
        out.flush()?;
        Ok(shown)
    }
}

pub async fn run(
    config: &ClientConfig,
    tables: Vec<String>,
    file: Option<PathBuf>,
    query: Option<String>,
    format: Option<Format>,
    verbose: bool,
) -> Result<()> {
    let sql = match (file, query) {
        (Some(_), Some(_)) => bail!("specify either a SQL query argument or --file, not both"),
        (Some(path), None) => Some(
            std::fs::read_to_string(&path)
                .with_context(|| format!("failed to read SQL file `{}`", path.display()))?,
        ),
        (None, Some(q)) => Some(q),
        (None, None) => None,
    };

    let mut session =
        SqlSession::connect_with_identity(config.coordinator.clone(), config.identity).await?;

    for spec in tables {
        let Some((name, path)) = spec.split_once('=') else {
            bail!("invalid --table `{spec}`: expected NAME=REMOTE_PATH");
        };
        if name.trim().is_empty() || path.trim().is_empty() {
            bail!("invalid --table `{spec}`: both NAME and REMOTE_PATH must be non-empty");
        }
        session
            .register(name.trim(), path.trim())
            .await
            .with_context(|| format!("failed to register table `{name}` from `{path}`"))?;
    }

    let format = format.unwrap_or_else(|| Format::for_terminal(io::stdout().is_terminal()));
    match sql {
        Some(sql) => execute_and_render(&mut session, &sql, format, verbose).await,
        None => repl::run_repl(&mut session, &config.coordinator, format, verbose).await,
    }
}

pub(super) async fn execute_and_render(
    session: &mut SqlSession,
    sql: &str,
    format: Format,
    verbose: bool,
) -> Result<()> {
    let total_started = Instant::now();
    let datasets = session.prepare_all(sql).await?;
    let count = datasets.len();
    for (idx, dataset) in datasets.into_iter().enumerate() {
        let q_started = Instant::now();
        let result = session.execute_dataset(dataset).await?;
        let shown_columns = format.write(&mut io::stdout().lock(), &result)?;
        let started = if count == 1 { total_started } else { q_started };
        let rows = result.rows.len();
        let columns = result.schema.fields().len();
        let row_label = if rows == 1 { "row" } else { "rows" };
        let column_label = if columns == 1 { "column" } else { "columns" };
        let shown_note = match shown_columns {
            Some(shown) if shown < columns => format!(" ({shown} shown)"),
            _ => String::new(),
        };
        let job = if verbose {
            format!(" (job {})", result.job_id)
        } else {
            String::new()
        };
        if count > 1 {
            eprint!("[{}/{}] ", idx + 1, count);
        }
        eprintln!(
            "{rows} {row_label} · {columns} {column_label}{shown_note} · {:.3}s{job}",
            started.elapsed().as_secs_f64()
        );
    }
    if count > 1 {
        eprintln!(
            "Completed {count} queries in {:.3}s total",
            total_started.elapsed().as_secs_f64()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use quark_client::prelude::{DataType, Field, Schema};
    use serde_json::json;
    use unicode_width::UnicodeWidthStr;

    #[test]
    fn terminal_and_pipe_output_preserve_the_same_values() {
        let schema = Schema::new([
            Field::new("時刻", DataType::Timestamp, false),
            Field::new("n", DataType::Int64, true),
            Field::new("label", DataType::Utf8, false),
        ])
        .unwrap();
        let record = json!({"label": "a\nb", "n": 7, "時刻": "2013-07-15T12:40:00"});
        let mut result = SqlQueryResult {
            metrics: None,
            tasks: Vec::new(),
            schema,
            rows: vec![record.as_object().unwrap().clone()],
            job_id: "job".into(),
        };
        let mut out = Vec::new();
        Format::for_terminal(false)
            .write(&mut out, &result)
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&out), format!("{record}\n"));

        out.clear();
        Format::for_terminal(true).write(&mut out, &result).unwrap();
        let table = std::str::from_utf8(&out).unwrap();
        let lines: Vec<_> = table.lines().collect();
        assert_eq!(lines.len(), 6);
        assert!(lines.iter().all(|l| l.width() == lines[0].width()));
        assert_eq!(lines[4], "│ 2013-07-15 12:40:00 │     7 │ a\\nb  │");

        result.rows[0].insert("n".into(), serde_json::Value::Null);
        out.clear();
        Format::Table.write(&mut out, &result).unwrap();
        assert!(String::from_utf8_lossy(&out).contains("│  NULL │"));

        result.rows.clear();
        out.clear();
        Format::Table.write(&mut out, &result).unwrap();
        let table = std::str::from_utf8(&out).unwrap();
        assert_eq!(table.lines().count(), 4);
        assert!(table.contains("timestamp"));
    }

    #[test]
    fn wide_table_elides_middle_columns_and_truncates_long_cells() {
        let fields: Vec<Field> = (0..90)
            .map(|i| {
                Field::new(
                    format!("SUM(ResolutionWidth + {i})"),
                    DataType::Int64,
                    false,
                )
            })
            .collect();
        let mut row = serde_json::Map::new();
        for i in 0..90 {
            row.insert(
                format!("SUM(ResolutionWidth + {i})"),
                json!(151_345_005_230_i64 + i),
            );
        }
        let result = SqlQueryResult {
            metrics: None,
            tasks: Vec::new(),
            schema: Schema::new(fields).unwrap(),
            rows: vec![row],
            job_id: "job".into(),
        };

        let mut out = Vec::new();
        let stats = table::write_with_max_width(&mut out, &result, 100).unwrap();
        assert!(stats.shown_columns < 90);
        assert!(stats.shown_columns >= 2);

        let rendered = std::str::from_utf8(&out).unwrap();
        let lines: Vec<_> = rendered.lines().collect();
        assert_eq!(lines.len(), 6);
        assert!(lines.iter().all(|l| l.width() == lines[0].width()));
        assert!(
            lines[0].width() <= 100,
            "rendered width {} exceeded 100:\n{rendered}",
            lines[0].width()
        );
        assert!(lines[1].contains("SUM(ResolutionWidth + 0)"));
        assert!(lines[1].contains("│ … │"));
        assert!(lines[1].contains("SUM(ResolutionWidth + 89)"));

        // Long string cells are truncated cleanly without breaking border alignment.
        let long_result = SqlQueryResult {
            metrics: None,
            tasks: Vec::new(),
            schema: Schema::new([Field::new("url", DataType::Utf8, false)]).unwrap(),
            rows: vec![
                json!({"url": format!("https://example.com/{}", "a".repeat(200))})
                    .as_object()
                    .unwrap()
                    .clone(),
            ],
            job_id: "job".into(),
        };
        out.clear();
        table::write_with_max_width(&mut out, &long_result, 80).unwrap();
        let rendered = std::str::from_utf8(&out).unwrap();
        let lines: Vec<_> = rendered.lines().collect();
        assert!(lines.iter().all(|l| l.width() == lines[0].width()));
        assert!(lines[0].width() <= 80);
        assert!(lines[4].contains('…'));
    }
}
