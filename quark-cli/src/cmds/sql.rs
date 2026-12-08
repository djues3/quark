use std::time::Instant;

use anyhow::{Context, Result, bail};
use quark_sql::SqlSession;

use super::ClientConfig;

pub async fn run(config: &ClientConfig, tables: Vec<String>, query: String) -> Result<()> {
    let started = Instant::now();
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

    let result = session.execute(&query).await?;
    for row in &result.rows {
        println!("{}", serde_json::to_string(row)?);
    }
    eprintln!(
        "{} row(s) in {:.3}s (job {})",
        result.rows.len(),
        started.elapsed().as_secs_f64(),
        result.job_id
    );
    Ok(())
}
