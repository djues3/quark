use clap::Parser;
use cmds::{fs, upload};
use tonic::Status;

mod cmds;
#[derive(Debug, Parser)]
enum CliArgs {
    /// Filesystem commands
    #[command(subcommand)]
    Fs(fs::Fs),

    /// Download a file from the filesystem
    Get { remote: String, local: String },

    /// Upload a file to the filesystem
    Put { remote: String, local: String },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .pretty()
        .with_thread_names(true)
        .with_max_level(tracing::Level::INFO)
        .init();
    
    let args = CliArgs::parse();
    let result = match args {
        CliArgs::Fs(fs) => fs.handle().await,
        CliArgs::Get { remote, local } => upload::get(local, remote).await,
        CliArgs::Put { remote, local } => upload::put(local, remote).await,
    };

    if let Err(e) = result {
        if let Some(e) = e.downcast_ref::<Status>() {
            anyhow::bail!("{}", e.message());
        }
        anyhow::bail!("{e}");
    }

    Ok(())
}
