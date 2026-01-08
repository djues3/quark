use clap::Parser;
use cmds::{fs, upload};
use tonic::Status;
use tracing_subscriber::EnvFilter;

mod cmds;
#[derive(Debug, Parser)]
enum CliArgs {
    /// Filesystem commands
    #[command(subcommand)]
    Fs(fs::Fs),

    /// Download a file from the filesystem
    Get { local: String, remote: String },

    /// Upload a file to the filesystem
    Put { local: String, remote: String },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let args = CliArgs::parse();
    let result = match args {
        CliArgs::Fs(fs) => fs.handle().await,
        CliArgs::Get { local, remote } => upload::get(local, remote).await,
        CliArgs::Put { local, remote } => upload::put(local, remote).await,
    };

    if let Err(e) = result {
        if let Some(e) = e.downcast_ref::<Status>() {
            anyhow::bail!("{}", e.message());
        }
        anyhow::bail!("{e}");
    }

    Ok(())
}
