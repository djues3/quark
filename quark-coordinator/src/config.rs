use clap::Parser;
use figment::{
    Figment,
    providers::{Env, Format, Serialized, Toml},
};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoordinatorConfig {
    pub listen_addr: String,
    pub default_replication_factor: u8,
    pub heartbeat_interval_secs: u64,
    pub stale_timeout_secs: u64,
    pub dead_timeout_secs: u64,
    pub safe_mode_threshold: f32,
    pub wal_path: Option<String>,
    /// How long an analysis task may be queued or running before the
    /// coordinator fails it (and the job) when its assigned worker has no live
    /// stream. Guards against tasks whose terminal report can never arrive.
    pub analysis_task_timeout_secs: u64,
    /// Root span trace sampling probability in `0.0..=1.0`.
    pub trace_sample_ratio: f64,
}

impl CoordinatorConfig {
    #[must_use]
    pub fn heartbeat_interval(&self) -> Duration {
        Duration::from_secs(self.heartbeat_interval_secs)
    }
    #[must_use]
    pub fn stale_timeout(&self) -> Duration {
        Duration::from_secs(self.stale_timeout_secs)
    }
    #[must_use]
    pub fn dead_timeout(&self) -> Duration {
        Duration::from_secs(self.dead_timeout_secs)
    }
}

impl Default for CoordinatorConfig {
    fn default() -> Self {
        Self {
            listen_addr: "[::1]:50000".into(),
            default_replication_factor: 3,
            heartbeat_interval_secs: 10,
            stale_timeout_secs: 30,
            dead_timeout_secs: 60,
            safe_mode_threshold: 0.9,
            wal_path: None,
            analysis_task_timeout_secs: 60,
            trace_sample_ratio: 1.0,
        }
    }
}

#[derive(Parser, Serialize)]
#[command(author, version, about, long_about = None)]
pub struct CliArgs {
    /// Path to the configuration file
    #[arg(long)]
    pub config: Option<String>,

    /// Address to listen on
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listen_addr: Option<String>,

    /// Default replication factor for new blocks
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_replication_factor: Option<u8>,

    /// Path to the Write-Ahead Log directory
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wal_path: Option<String>,

    /// Root span trace sampling probability in `0.0..=1.0`
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_sample_ratio: Option<f64>,
}

#[must_use]
pub fn load_config() -> CoordinatorConfig {
    let args = CliArgs::parse();

    let config: CoordinatorConfig =
        Figment::from(Serialized::defaults(CoordinatorConfig::default()))
            .merge(Toml::file(
                args.config.as_deref().unwrap_or("coordinator.toml"),
            ))
            .merge(Env::prefixed("QUARK_COORD_"))
            .merge(Serialized::globals(&args))
            .extract()
            .expect("Failed to load coordinator configuration");
    assert!(
        config.trace_sample_ratio.is_finite() && (0.0..=1.0).contains(&config.trace_sample_ratio),
        "trace_sample_ratio must be a finite number in 0.0..=1.0, got {}",
        config.trace_sample_ratio
    );
    config
}
