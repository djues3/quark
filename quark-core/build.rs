fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_prost_build::configure()
        .type_attribute(
            ".coordinator.AnalysisTaskSummary",
            "#[derive(serde::Serialize)]",
        )
        .type_attribute(".coordinator.TaskMetrics", "#[derive(serde::Serialize)]")
        .type_attribute(".coordinator.WorkerMetrics", "#[derive(serde::Serialize)]")
        .type_attribute(".coordinator.QueryMetrics", "#[derive(serde::Serialize)]")
        .bytes(".worker.DataChunk.data")
        .bytes(".worker.DownloadBlockResponse.data")
        .compile_protos(
            &["src/proto/coordinator.proto", "src/proto/worker.proto"],
            &["src/proto"],
        )?;
    Ok(())
}
