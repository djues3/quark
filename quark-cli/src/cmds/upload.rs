use anyhow::Context;
use indicatif::HumanBytes;
use quark_client::{BlockReader, BlockWriter, BlockWriterConfig};
use quark_core::proto::i_node::Info;

use super::ClientConfig;
use super::progress::{ProgressReader, ProgressWriter, transfer_bar};

pub async fn put(config: &ClientConfig, local: String, remote: String) -> anyhow::Result<()> {
    let writer_config = BlockWriterConfig::default().with_coordinator(config.coordinator.clone());
    let mut writer = BlockWriter::new(writer_config, config.identity).await?;

    let file = tokio::fs::File::open(&local)
        .await
        .with_context(|| format!("failed to open {local}"))?;
    let size = file.metadata().await?.len();

    let bar = transfer_bar(size, "uploading");
    let reader = ProgressReader::new(file, bar.clone());
    writer
        .upload_from_reader(reader, size as usize, &*remote)
        .await?;
    bar.finish_and_clear();

    println!("Uploaded {local} to {remote} ({})", HumanBytes(size));

    Ok(())
}

pub async fn get(config: &ClientConfig, local: String, remote: String) -> anyhow::Result<()> {
    let mut reader = BlockReader::new(config.coordinator.clone(), config.identity).await?;

    // Stat first so the progress bar knows the total size. The size may still
    // read 0 right after an upload, before the workers have reported their
    // blocks; the bar simply saturates in that case.
    let size = remote_file_size(&mut reader, &remote).await?;

    let file = tokio::fs::File::create(&local)
        .await
        .with_context(|| format!("failed to create {local}"))?;

    let bar = transfer_bar(size, "downloading");
    let writer = ProgressWriter::new(file, bar.clone());
    let bytes = reader.download_file(&remote, writer).await?;
    bar.finish_and_clear();

    println!("Downloaded {remote} to {local} ({})", HumanBytes(bytes));

    Ok(())
}

pub async fn cat(config: &ClientConfig, remote: String) -> anyhow::Result<()> {
    let mut reader = BlockReader::new(config.coordinator.clone(), config.identity).await?;
    reader.download_file(&remote, tokio::io::stdout()).await?;

    Ok(())
}

async fn remote_file_size(reader: &mut BlockReader, remote: &str) -> anyhow::Result<u64> {
    let inode = reader.coordinator().clone().stat(remote).await?;
    match inode.info {
        Some(Info::FileInfo(info)) => Ok(info.size_bytes),
        Some(Info::DirectoryInfo(_)) => anyhow::bail!("{remote} is a directory"),
        None => Ok(0),
    }
}
