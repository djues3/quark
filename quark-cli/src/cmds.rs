use quark_client::ClientIdentity;

pub mod fs;
use quark_cli::progress;
pub mod sql;
pub mod upload;

/// Connection settings shared by every subcommand, resolved from the global
/// `--coordinator` / `--client-id` args (and the `QUARK_COORDINATOR` env var).
#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub coordinator: String,
    pub identity: ClientIdentity,
}

impl ClientConfig {
    pub fn new(coordinator: String, client_id: Option<u64>) -> Self {
        let id = client_id.unwrap_or_else(|| u64::from(std::process::id()));
        Self {
            coordinator,
            identity: ClientIdentity::new_client(id),
        }
    }
}
