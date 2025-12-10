use clap::Subcommand;
use quark_client::{ClientIdentity, CoordinatorClient};
use quark_core::proto::i_node::Info;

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
    List { path: String },
}

impl Fs {
    pub async fn handle(self) -> anyhow::Result<()> {
        // TODO: allow specifying addresses and identity
        let identity = ClientIdentity::new_client(std::process::id() as u64);
        let mut client =
            CoordinatorClient::connect("http://[::1]:50000", identity).await?;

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
                match inode.info.unwrap() {
                    Info::FileInfo(info) => {
                        let blocks = info.block_count;
                        println!("{path}: takes up {blocks} blocks");
                    }
                    Info::DirectoryInfo(info) => {
                        let child_count = info.child_count;
                        println!("{path}: contains {child_count} children");
                    }
                }
            }
            Fs::List { path } => {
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
                    let name = inode.name;
                    let is_dir = inode.is_directory;
                    println!("{}{}", name, if is_dir { "/" } else { "" });
                }
            }
        }

        Ok(())
    }
}
