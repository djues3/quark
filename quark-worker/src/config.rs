use serde::{Serialize, Deserialize};
use clap::Parser;
use figment::{Figment, providers::{Format, Toml, Env, Serialized}};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerConfig {
    pub listen_addr: String,
    pub advertise_addr: Option<String>,
    pub data_dir: String,
    pub coordinator_addr: String,
    pub log_name: String,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            listen_addr: "127.0.0.1:0".into(),
            advertise_addr: None,
            data_dir: "/tmp/quarkfs-worker/worker1/".into(),
            coordinator_addr: "http://[::1]:50000".into(),
            log_name: "quark_worker".into(),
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

    /// Address to advertise to the coordinator (if different from listen_addr)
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
}

pub fn load_config() -> WorkerConfig {
    let args = CliArgs::parse();

    Figment::from(Serialized::defaults(WorkerConfig::default()))
        .merge(Toml::file(args.config.as_deref().unwrap_or("worker.toml")))
        .merge(Env::prefixed("QUARK_WORKER_"))
        .merge(Serialized::globals(&args))
        .extract()
        .expect("Failed to load worker configuration")
}
