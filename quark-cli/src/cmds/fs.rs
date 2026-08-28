use clap::Subcommand;
use colored::Colorize;
use indicatif::HumanBytes;
use quark_client::CoordinatorClient;
use quark_core::proto::i_node::Info;
use uuid::Uuid;

use super::ClientConfig;

#[derive(Debug, Subcommand)]
pub(crate) enum Fs {
    #[clap(visible_alias = "touch")]
    /// Create a new file, meant for debugging only.
    CreateFile { path: String },

    /// Create a new directory
    Mkdir { path: String },

    #[clap(visible_alias = "rm")]
    /// Delete a file.
    Delete {
        path: String,
        #[clap(
            short,
            long,
            help = "Recursively delete directory contents",
            default_value = "false"
        )]
        recursive: bool,
    },

    #[clap(visible_alias = "mv", visible_alias = "rename")]
    /// Move a file
    Move { from: String, to: String },

    /// Get file/directory metadata
    Stat { path: String },

    #[clap(visible_alias = "ls")]
    /// List files in a directory.
    List {
        path: String,
        #[clap(short, long, help = "Use a long listing format")]
        long: bool,
    },
}

impl Fs {
    pub async fn handle(self, config: &ClientConfig) -> anyhow::Result<()> {
        let mut client =
            CoordinatorClient::connect(config.coordinator.clone(), config.identity).await?;

        match self {
            Fs::CreateFile { path } => {
                client.create_file(&path).await?;
                println!("File created at path: {path}");
            }
            Fs::Mkdir { path } => {
                client.create_directory(&path).await?;
                println!("Directory created at path: {path}");
            }
            Fs::Delete { path, recursive } => {
                client.delete(&path, recursive).await?;
                println!("Deleted: {path}");
            }
            Fs::Move { from, to } => {
                client.rename(&from, &to).await?;
                println!("File moved from {from} to {to}");
            }
            Fs::Stat { path } => {
                let inode = client.stat(&path).await?;
                let Some(info) = inode.info else {
                    anyhow::bail!("malformed stat response for {path}: missing inode info");
                };
                let id = Uuid::from_u64_pair(inode.id_high, inode.id_low);
                println!("{path}");
                println!("  id:        {id}");
                match info {
                    Info::FileInfo(info) => {
                        println!("  kind:      file");
                        println!(
                            "  size:      {} ({} bytes)",
                            HumanBytes(info.size_bytes),
                            info.size_bytes
                        );
                        println!("  blocks:    {}", info.block_count);
                        println!("  created:   {}", format_ms(info.created_at_ms));
                        println!("  modified:  {}", format_ms(info.modified_at_ms));
                    }
                    Info::DirectoryInfo(info) => {
                        println!("  kind:      directory");
                        println!("  children:  {}", info.child_count);
                        println!("  created:   {}", format_ms(info.created_at_ms));
                        println!("  modified:  {}", format_ms(info.modified_at_ms));
                    }
                }
            }
            Fs::List { path, long } => {
                let mut inodes = client.list_directory(&path).await?;
                // since `ls` doesn't sort the files, we sort them here
                inodes.sort_by(|a, b| {
                    match (a.is_directory, b.is_directory) {
                        (true, false) => return std::cmp::Ordering::Less,
                        (false, true) => return std::cmp::Ordering::Greater,
                        _ => {}
                    }
                    a.name.cmp(&b.name)
                });
                for inode in inodes {
                    let name = if inode.is_directory {
                        format!("{}/", inode.name).blue().bold().to_string()
                    } else {
                        inode.name
                    };
                    if long {
                        let (kind, size, modified) = match inode.info {
                            Some(Info::FileInfo(info)) => (
                                '-',
                                HumanBytes(info.size_bytes).to_string(),
                                format_ms(info.modified_at_ms),
                            ),
                            Some(Info::DirectoryInfo(info)) => (
                                'd',
                                info.child_count.to_string(),
                                format_ms(info.modified_at_ms),
                            ),
                            None => ('?', "-".to_string(), "-".to_string()),
                        };
                        println!("{kind} {size:>10} {modified:19} {name}");
                    } else {
                        println!("{name}");
                    }
                }
            }
        }

        Ok(())
    }
}

/// Renders a unix-epoch millisecond timestamp in local time; `-` when unset.
fn format_ms(ms: u64) -> String {
    let Ok(ms) = i64::try_from(ms) else {
        return "-".to_string();
    };
    if ms == 0 {
        return "-".to_string();
    }
    match jiff::Timestamp::from_millisecond(ms) {
        Ok(ts) => ts
            .to_zoned(jiff::tz::TimeZone::system())
            .strftime("%Y-%m-%d %H:%M:%S")
            .to_string(),
        Err(_) => "-".to_string(),
    }
}
