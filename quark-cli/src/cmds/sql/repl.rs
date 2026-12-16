use std::io::{self, IsTerminal, Read};
use std::path::PathBuf;
use std::time::Instant;

use anyhow::Result;
use quark_client::prelude::{DataType, Field, Schema};
use quark_sql::SqlSession;
use rustyline::DefaultEditor;
use rustyline::error::ReadlineError;
use serde_json::{Map, Value};

use super::{Format, execute_and_render};

const PROMPT: &str = "quark> ";
const CONT_PROMPT: &str = "    -> ";

pub(super) async fn run_repl(
    session: &mut SqlSession,
    coordinator: &str,
    mut format: Format,
    verbose: bool,
    mut show_metrics: bool,
) -> Result<()> {
    // Piped stdin: read the entire stream and execute all statements cleanly.
    if !io::stdin().is_terminal() {
        let mut sql = String::new();
        io::stdin().read_to_string(&mut sql)?;
        if sql.trim().is_empty() {
            return Ok(());
        }
        return execute_and_render(session, &sql, format, verbose, show_metrics).await;
    }

    let mut editor = DefaultEditor::new()?;
    let history_path = history_file_path();
    if let Some(ref path) = history_path {
        let _ = editor.load_history(path);
    }

    eprintln!("Quark SQL — connected to {coordinator}");
    eprintln!("Enter SQL statements terminated with ';', or .help for commands.");

    let mut buffer = String::new();
    loop {
        let prompt = if buffer.is_empty() {
            PROMPT
        } else {
            CONT_PROMPT
        };
        match editor.readline(prompt) {
            Ok(line) => {
                let trimmed = line.trim();
                if buffer.is_empty() && trimmed.is_empty() {
                    continue;
                }
                if buffer.is_empty() && trimmed.starts_with('.') {
                    let _ = editor.add_history_entry(trimmed);
                    match handle_dot_command(trimmed, session, &mut format, &mut show_metrics).await
                    {
                        Ok(DotAction::Continue) => {}
                        Ok(DotAction::Quit) => break,
                        Err(err) => eprintln!("Error: {err}"),
                    }
                    continue;
                }

                if !buffer.is_empty() {
                    buffer.push('\n');
                }
                buffer.push_str(&line);

                if statement_complete(&buffer) {
                    let sql = std::mem::take(&mut buffer);
                    let entry = sql.trim();
                    if !entry.is_empty() {
                        let _ = editor.add_history_entry(entry);
                        if let Err(err) =
                            execute_and_render(session, entry, format, verbose, show_metrics).await
                        {
                            eprintln!("Error: {err}");
                        }
                    }
                }
            }
            Err(ReadlineError::Interrupted) => {
                if buffer.is_empty() {
                    eprintln!("Use .quit or Ctrl-D to exit.");
                } else {
                    buffer.clear();
                    eprintln!("^C");
                }
            }
            Err(ReadlineError::Eof) => break,
            Err(err) => return Err(err.into()),
        }
    }

    if let Some(ref path) = history_path {
        let _ = editor.save_history(path);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DotAction {
    Continue,
    Quit,
}

async fn handle_dot_command(
    line: &str,
    session: &mut SqlSession,
    format: &mut Format,
    show_metrics: &mut bool,
) -> Result<DotAction> {
    let mut parts = line.split_whitespace();
    let cmd = parts.next().unwrap_or("");
    let rest: Vec<&str> = parts.collect();

    match cmd {
        ".quit" | ".exit" | ".q" => Ok(DotAction::Quit),
        ".help" | ".h" => {
            eprintln!("Commands:");
            eprintln!("  .register <name> <path>  Register a Parquet/text table from QuarkFS");
            eprintln!("  .tables                  List registered tables");
            eprintln!("  .schema <table>          Show column names and types for a table");
            eprintln!("  .format [table|jsonl]    Show or change output format");
            eprintln!("  .metrics [on|off]        Toggle query metrics display");
            eprintln!("  .help                    Show this help");
            eprintln!("  .quit                    Exit the REPL");
            eprintln!("SQL:");
            eprintln!("  SELECT ...;              Run a query on the cluster");
            eprintln!(
                "  EXPLAIN SELECT ...;      Show logical and distributed plan without running"
            );
            Ok(DotAction::Continue)
        }
        ".register" => {
            let (name, path) = match rest.as_slice() {
                [name, path] => (*name, *path),
                [spec] if spec.contains('=') => spec.split_once('=').expect("checked contains ="),
                _ => anyhow::bail!("usage: .register <name> <remote_path>"),
            };
            let started = Instant::now();
            let schema = session.register(name, path).await?;
            eprintln!(
                "Registered `{name}` ({} columns) in {:.3}s",
                schema.fields().len(),
                started.elapsed().as_secs_f64()
            );
            Ok(DotAction::Continue)
        }
        ".tables" => {
            let names: Vec<String> = session.catalog().table_names().map(str::to_owned).collect();
            if names.is_empty() {
                eprintln!("(no registered tables; use .register <name> <remote_path>)");
            } else {
                let schema = Schema::new([
                    Field::new("table", DataType::Utf8, false),
                    Field::new("columns", DataType::Int64, false),
                ])?;
                let rows: Vec<_> = names
                    .into_iter()
                    .map(|name| {
                        let cols = session
                            .catalog()
                            .get(&name)
                            .map_or(0, |src| src.schema().fields().len());
                        let mut map = Map::new();
                        map.insert("table".into(), Value::String(name));
                        map.insert("columns".into(), Value::from(cols as i64));
                        map
                    })
                    .collect();
                format.write_rows(&mut io::stdout().lock(), &schema, &rows)?;
            }
            Ok(DotAction::Continue)
        }
        ".schema" => {
            let [name] = rest.as_slice() else {
                anyhow::bail!("usage: .schema <table>");
            };
            let Some(source) = session.catalog().get(name) else {
                anyhow::bail!("unknown table `{name}`");
            };
            let table_schema = source.schema();
            let schema = Schema::new([
                Field::new("column", DataType::Utf8, false),
                Field::new("type", DataType::Utf8, false),
                Field::new("nullable", DataType::Boolean, false),
            ])?;
            let rows: Vec<_> = table_schema
                .fields()
                .iter()
                .map(|f| {
                    let mut map = Map::new();
                    map.insert("column".into(), Value::String(f.name.clone()));
                    map.insert("type".into(), Value::String(format!("{:?}", f.data_type)));
                    map.insert("nullable".into(), Value::Bool(f.nullable));
                    map
                })
                .collect();
            format.write_rows(&mut io::stdout().lock(), &schema, &rows)?;
            Ok(DotAction::Continue)
        }
        ".format" => {
            match rest.as_slice() {
                [] => eprintln!("Current format: {}", format_name(*format)),
                ["table"] => {
                    *format = Format::Table;
                    eprintln!("Format set to table");
                }
                ["jsonl"] => {
                    *format = Format::Jsonl;
                    eprintln!("Format set to jsonl");
                }
                _ => anyhow::bail!("usage: .format [table|jsonl]"),
            }
            Ok(DotAction::Continue)
        }
        ".metrics" => {
            match rest.as_slice() {
                [] => show_metrics.toggle(),
                ["on"] => *show_metrics = true,
                ["off"] => *show_metrics = false,
                _ => anyhow::bail!("usage: .metrics [on|off]"),
            }
            eprintln!("Metrics: {}", if *show_metrics { "on" } else { "off" });
            Ok(DotAction::Continue)
        }
        other => anyhow::bail!("unknown command `{other}` (try .help)"),
    }
}

fn format_name(format: Format) -> &'static str {
    match format {
        Format::Table => "table",
        Format::Jsonl => "jsonl",
    }
}

fn history_file_path() -> Option<PathBuf> {
    std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".quark_sql_history"))
}

/// Returns `true` when `sql` ends with a statement-terminating `;` outside of
/// single-quoted strings, double-quoted identifiers, and `--` line comments.
pub(super) fn statement_complete(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut last_significant = None;

    while i < bytes.len() {
        let b = bytes[i];
        if in_line_comment {
            if b == b'\n' {
                in_line_comment = false;
            }
            i += 1;
            continue;
        }
        if in_single {
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            if b == b'"' {
                if bytes.get(i + 1) == Some(&b'"') {
                    i += 2;
                    continue;
                }
                in_double = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                in_line_comment = true;
                i += 2;
            }
            b'\'' => {
                in_single = true;
                last_significant = Some(b);
                i += 1;
            }
            b'"' => {
                in_double = true;
                last_significant = Some(b);
                i += 1;
            }
            c if c.is_ascii_whitespace() => {
                i += 1;
            }
            c => {
                last_significant = Some(c);
                i += 1;
            }
        }
    }

    !in_single && !in_double && last_significant == Some(b';')
}

#[cfg(test)]
mod tests {
    use super::statement_complete;

    #[test]
    fn statement_complete_ignores_semicolons_in_quotes_and_comments() {
        assert!(!statement_complete("SELECT COUNT(*) FROM hits"));
        assert!(statement_complete("SELECT COUNT(*) FROM hits;"));
        assert!(statement_complete(
            "SELECT COUNT(*) FROM hits;  \n-- trailing comment"
        ));
        assert!(!statement_complete("SELECT ';' FROM hits"));
        assert!(statement_complete("SELECT ';' FROM hits;"));
        assert!(!statement_complete("SELECT 'it''s;not' FROM hits"));
        assert!(statement_complete("SELECT 'it''s;not' FROM hits;"));
        assert!(!statement_complete("SELECT \"a;b\" FROM hits"));
        assert!(!statement_complete("SELECT 1 -- comment with ;"));
        assert!(statement_complete("SELECT 1 -- comment\nFROM hits;"));
    }
}
