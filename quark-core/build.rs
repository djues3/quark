fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_prost_build::configure()
        .bytes(".worker.DataChunk.data")
        .bytes(".worker.DownloadBlockResponse.data")
        .compile_protos(
            &["src/proto/coordinator.proto", "src/proto/worker.proto"],
            &["src/proto"],
        )?;
    Ok(())
}
