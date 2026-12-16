use clap::{CommandFactory, Parser, Subcommand};
use clap_complete::Shell;
use cmds::{ClientConfig, fs, sql, upload};
use tonic::Status;
use tracing_subscriber::EnvFilter;

mod cmds;

#[derive(Debug, Parser)]
struct CliArgs {
    /// Coordinator address.
    #[arg(
        long,
        global = true,
        env = "QUARK_COORDINATOR",
        default_value = "http://[::1]:50000"
    )]
    coordinator: String,

    /// Client identity override; defaults to the process id.
    // TODO: replace with proper session management / authn
    #[arg(long, global = true)]
    client_id: Option<u64>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Filesystem commands
    #[command(subcommand)]
    Fs(fs::Fs),

    /// Download a file from the filesystem
    Get { local: String, remote: String },

    /// Upload a file to the filesystem
    Put { local: String, remote: String },

    /// Print a remote file to stdout
    Cat { remote: String },

    /// Run SQL queries or launch an interactive SQL REPL when no query/--file is given
    Sql {
        /// Register table mappings as NAME=REMOTE_PATH (repeatable)
        #[arg(short = 't', long = "table", value_name = "NAME=PATH")]
        tables: Vec<String>,

        /// Read SQL queries from a file instead of a positional argument
        #[arg(short = 'f', long = "file", value_name = "PATH")]
        file: Option<std::path::PathBuf>,

        /// Output format (default: table on a terminal, jsonl when piped or redirected)
        #[arg(long, value_enum)]
        format: Option<sql::Format>,

        /// Include the job ID in each query summary
        #[arg(short, long)]
        verbose: bool,

        /// Print query execution metrics to stderr after each SELECT
        #[arg(short = 'm', long)]
        metrics: bool,

        /// SELECT or EXPLAIN SELECT statements, separated by semicolons
        query: Option<String>,
    },

    /// Generate shell completions
    Completions { shell: Shell },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let args = CliArgs::parse();
    let config = ClientConfig::new(args.coordinator, args.client_id);
    let result = match args.command {
        Command::Fs(fs) => fs.handle(&config).await,
        Command::Get { local, remote } => upload::get(&config, local, remote).await,
        Command::Put { local, remote } => upload::put(&config, local, remote).await,
        Command::Cat { remote } => upload::cat(&config, remote).await,
        Command::Sql {
            tables,
            file,
            query,
            format,
            verbose,
            metrics,
        } => sql::run(&config, tables, file, query, format, verbose, metrics).await,
        Command::Completions { shell } => {
            let mut cmd = CliArgs::command();
            let bin_name = cmd.get_name().to_string();
            clap_complete::generate(shell, &mut cmd, bin_name, &mut std::io::stdout());
            Ok(())
        }
    };

    if let Err(e) = result {
        if let Some(e) = e.downcast_ref::<Status>() {
            anyhow::bail!("{}", e.message());
        }
        if let Some(quark_client::ClientError::Rpc(status)) =
            e.downcast_ref::<quark_client::ClientError>()
        {
            anyhow::bail!("{}", status.message());
        }
        anyhow::bail!("{e}");
    }

    Ok(())
}
