use clap::Subcommand;
use quark_core::proto::coordinator_service_client::CoordinatorServiceClient;
use quark_core::proto::i_node::Info;
use quark_core::proto::{
    CreateDirectoryRequest, CreateFileRequest, DeleteRequest, ListDirectoryRequest, RenameRequest,
    StatRequest,
};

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
        // TODO: allow specifying addresses
        let endpoint = quark_core::net::connect_grpc("http://[::1]:50000".into()).await?;
        let mut rpc = CoordinatorServiceClient::new(endpoint);
        match self {
            Fs::CreateFile { path } => {
                rpc.create_file(CreateFileRequest { path: path.clone() })
                    .await?;
                println!("File created at path: {path}");
            }
            Fs::Mkdir { path } => {
                rpc.create_directory(CreateDirectoryRequest { path: path.clone() })
                    .await?;
                println!("Directory created at path: {path}");
            }
            Fs::Delete { path, recursive } => {
                let p = path.clone();
                rpc.delete(DeleteRequest {
                    path: path.clone(),
                    recursive,
                })
                .await?;
                println!("Deleted: {p}");
            }
            Fs::Move { from, to } => {
                let f = from.clone();
                let t = to.clone();
                rpc.rename(RenameRequest {
                    from_path: from,
                    to_path: to,
                })
                .await?;
                println!("File moved from {f} to {t}");
            }
            Fs::Stat { path } => {
                let res = rpc
                    .stat(StatRequest { path: path.clone() })
                    .await?
                    .into_inner();
                let inode = res.inode.unwrap();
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
                let res = rpc
                    .list_directory(ListDirectoryRequest { path })
                    .await?
                    .into_inner();
                // since `ls` doesn't sort the files, we sort them here
                let mut inodes = res.inode.into_iter().collect::<Vec<_>>();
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
