fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_prost_build::compile_protos("src/proto/coordinator.proto")?;
    tonic_prost_build::compile_protos("src/proto/worker.proto")?;
    tonic_prost_build::compile_protos("src/proto/compute.proto")?;
    Ok(())
}
