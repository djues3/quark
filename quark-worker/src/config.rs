use clap::Parser;
use figment::{
    Figment,
    providers::{Env, Format, Serialized, Toml},
};
use serde::{Deserialize, Serialize};
use std::num::NonZero;
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerConfig {
    pub listen_addr: String,
    pub advertise_addr: Option<String>,
    pub data_dir: String,
    pub coordinator_addr: String,
    pub log_name: String,
    pub gc_threshold_secs: Duration,
    pub gc_interval_secs: Duration,
    pub compute_threads: usize,
    /// Root span trace sampling probability in `0.0..=1.0`.
    pub trace_sample_ratio: f64,
}

/// The default bound on concurrent CPU-bound compute hops per worker: one per
/// available core.
#[must_use]
pub fn default_compute_threads() -> usize {
    std::thread::available_parallelism().map_or(1, NonZero::get)
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            listen_addr: "127.0.0.1:0".into(),
            advertise_addr: None,
            data_dir: "/tmp/quarkfs-worker/worker1/".into(),
            coordinator_addr: "http://[::1]:50000".into(),
            log_name: "quark_worker".into(),
            gc_threshold_secs: Duration::from_hours(24),
            gc_interval_secs: Duration::from_hours(1),
            compute_threads: default_compute_threads(),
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

    /// Address to advertise to the coordinator (if different from `listen_addr`)
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub advertise_addr: Option<String>,

    /// Directory to store block data
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_dir: Option<String>,

    /// Address of the coordinator
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coordinator_addr: Option<String>,

    /// Name for logging and registration
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_name: Option<String>,

    /// Maximum number of concurrent CPU-bound analysis compute hops
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compute_threads: Option<usize>,

    /// Root span trace sampling probability in `0.0..=1.0`
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_sample_ratio: Option<f64>,
}

#[must_use]
pub fn load_config() -> WorkerConfig {
    let args = CliArgs::parse();

    let config: WorkerConfig = Figment::from(Serialized::defaults(WorkerConfig::default()))
        .merge(Toml::file(args.config.as_deref().unwrap_or("worker.toml")))
        .merge(Env::prefixed("QUARK_WORKER_"))
        .merge(Serialized::globals(&args))
        .extract()
        .expect("Failed to load worker configuration");
    assert!(
        config.trace_sample_ratio.is_finite() && (0.0..=1.0).contains(&config.trace_sample_ratio),
        "trace_sample_ratio must be a finite number in 0.0..=1.0, got {}",
        config.trace_sample_ratio
    );
    config
}
