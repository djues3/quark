use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity};

pub async fn put(local: String, remote: String) -> anyhow::Result<()> {
    // Create a client identity based on process ID for now
    // TODO: implement proper session management
    let identity = ClientIdentity::new_client(std::process::id() as u64);

    let config = BlockWriterConfig::default();
    let mut writer = BlockWriter::new(config, identity).await?;

    let file_id = writer.upload_file(&local, &remote).await?;
    println!("Uploaded {} to {} (file_id: {:?})", local, remote, file_id);

    Ok(())
}

pub async fn get(_local: String, _remote: String) -> anyhow::Result<()> {
    // TODO: implement using BlockReader once download is supported
    println!("Get is not implemented yet");
    Ok(())
}
