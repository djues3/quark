use quark_client::{BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity};

pub async fn put(local: String, remote: String) -> anyhow::Result<()> {
    // Create a client identity based on process ID for now
    // TODO: implement proper session management
    let identity = ClientIdentity::new_client(u64::from(std::process::id()));

    let config = BlockWriterConfig::default();
    let mut writer = BlockWriter::new(config, identity).await?;

    let file_id = writer.upload_file(&local, &remote).await?;
    println!("Uploaded {local} to {remote} (file_id: {file_id:?})");

    Ok(())
}

pub async fn get(local: String, remote: String) -> anyhow::Result<()> {
    let identity = ClientIdentity::new_client(u64::from(std::process::id()));

    let config = BlockWriterConfig::default();
    let mut reader = BlockReader::new(config.coordinator_addr, identity).await?;

    let file = tokio::fs::File::create(&local).await?;
    let bytes = reader.download_file(&remote, file).await?;

    println!("Downloaded {remote} to {local} ({bytes} bytes)");

    Ok(())
}
