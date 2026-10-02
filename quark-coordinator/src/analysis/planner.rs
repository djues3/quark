use quark_core::proto;
use quark_plan::{
    JobPlan, LogicalPlan, PhysicalTaskKind, PhysicalTaskPlan, ShuffleSpec, SourcePartition,
    encode_physical_task_plan,
};

use crate::cluster::{Registry, WorkerStatus};
use crate::storage::blocks::Manager as BlockManager;
use crate::storage::inode::INodeKind;
use crate::storage::manager::FsManager;
use crate::{BlockId, WorkerId};

use super::validation::{source_path, validate_supported_plan};
use super::{
    AnalysisError, AnalysisJobManager, DEFAULT_SHUFFLE_PARTITIONS, PreparedJob, StageState,
    TaskKind, TaskState, stage_task_id,
};

impl AnalysisJobManager {
    pub(super) async fn prepare_physical_job(
        job_id: &str,
        plan: &JobPlan,
        fs: &FsManager,
        blocks: &BlockManager,
        cluster: &Registry,
    ) -> Result<PreparedJob, AnalysisError> {
        validate_supported_plan(plan)?;
        let source_path = source_path(&plan.input)?;
        let entry = fs
            .stat(source_path)
            .await
            .map_err(|_| AnalysisError::SourceNotFound(source_path.to_string()))?;
        let inode = fs.get_inode_by_id(entry.id).await?;
        let INodeKind::File {
            blocks: source_blocks,
        } = inode.kind
        else {
            return Err(AnalysisError::UnsupportedSource(format!(
                "{source_path} is a directory"
            )));
        };

        if source_blocks.len() > 1 {
            ensure_job_directories(fs, job_id, &["tails"]).await?;
        }
        if matches!(plan.input, LogicalPlan::Aggregate { .. }) {
            ensure_shuffle_directories(fs, job_id, DEFAULT_SHUFFLE_PARTITIONS).await?;
        }

        plan_physical_tasks(job_id, plan, source_path, source_blocks, blocks, cluster)
    }
}

fn select_worker(
    block_id: BlockId,
    blocks: &BlockManager,
    cluster: &Registry,
) -> Result<WorkerId, AnalysisError> {
    let info = blocks
        .blocks
        .get(&block_id)
        .ok_or(AnalysisError::NoAvailableWorker(block_id))?;

    info.locations
        .iter()
        .copied()
        .find(|worker_id| {
            cluster
                .workers
                .get(worker_id)
                .map(|worker| worker.status == WorkerStatus::Live)
                .unwrap_or(false)
        })
        .ok_or(AnalysisError::NoAvailableWorker(block_id))
}

fn select_reduce_workers(cluster: &Registry) -> Result<Vec<WorkerId>, AnalysisError> {
    let workers = cluster
        .workers
        .iter()
        .filter(|entry| entry.status == WorkerStatus::Live)
        .map(|entry| *entry.key())
        .collect::<Vec<_>>();
    if workers.is_empty() {
        return Err(AnalysisError::NoAvailableStageWorker);
    }
    Ok(workers)
}

fn plan_physical_tasks(
    job_id: &str,
    plan: &JobPlan,
    source_path: &str,
    source_blocks: Vec<BlockId>,
    blocks: &BlockManager,
    cluster: &Registry,
) -> Result<PreparedJob, AnalysisError> {
    match &plan.input {
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
        } => plan_aggregate_tasks(
            job_id,
            plan,
            input,
            group_exprs,
            aggr_exprs,
            source_path,
            source_blocks,
            blocks,
            cluster,
        ),
        _ => plan_scan_write_tasks(job_id, plan, source_path, source_blocks, blocks, cluster),
    }
}

fn plan_scan_write_tasks(
    job_id: &str,
    plan: &JobPlan,
    source_path: &str,
    source_blocks: Vec<BlockId>,
    blocks: &BlockManager,
    cluster: &Registry,
) -> Result<PreparedJob, AnalysisError> {
    let mut tasks = Vec::with_capacity(source_blocks.len());
    let mut stage_task_ids = Vec::with_capacity(source_blocks.len());
    let block_count = source_blocks.len();

    for (partition_index, block_id) in source_blocks.into_iter().enumerate() {
        let worker_id = select_worker(block_id, blocks, cluster)?;
        let task_id = stage_task_id(job_id, 0, partition_index as u32);
        let source = SourcePartition {
            partition_index: partition_index as u32,
            source_path: source_path.to_string(),
            block_id: block_id.to_string(),
            is_last_block: partition_index + 1 == block_count,
        };
        let physical_plan = PhysicalTaskPlan {
            job_id: job_id.to_string(),
            stage_id: 0,
            task_id: task_id.clone(),
            kind: PhysicalTaskKind::ScanWrite {
                input: plan.input.clone(),
                sink: plan.sink.clone(),
                source,
            },
        };
        let command = task_command(
            job_id,
            &task_id,
            partition_index as u32,
            block_id.to_string(),
            &physical_plan,
        )?;

        stage_task_ids.push(task_id.clone());
        tasks.push(TaskState {
            job_id: job_id.to_string(),
            task_id,
            stage_id: 0,
            kind: TaskKind::ScanWrite,
            partition_index: partition_index as u32,
            partition_path: block_id.to_string(),
            status: proto::AnalysisTaskStatus::Pending,
            assigned_worker: Some(worker_id),
            queued: false,
            command,
            shuffle_artifacts: Vec::new(),
            tail_artifact: None,
            csv_column_map: std::collections::HashMap::new(),
            csv_header_width: 0,
            head_context: None,
            head_context_delivered: false,
            started_at: None,
            error: None,
            result_size_bytes: 0,
        });
    }

    Ok(PreparedJob {
        tasks,
        stages: vec![StageState {
            stage_id: 0,
            task_ids: stage_task_ids,
            depends_on: Vec::new(),
            queued: false,
        }],
    })
}

#[allow(clippy::too_many_arguments)]
fn plan_aggregate_tasks(
    job_id: &str,
    plan: &JobPlan,
    input: &LogicalPlan,
    group_exprs: &[quark_plan::Expr],
    aggr_exprs: &[quark_plan::AggregateExpr],
    source_path: &str,
    source_blocks: Vec<BlockId>,
    blocks: &BlockManager,
    cluster: &Registry,
) -> Result<PreparedJob, AnalysisError> {
    let mut tasks = Vec::with_capacity(source_blocks.len() + DEFAULT_SHUFFLE_PARTITIONS as usize);
    let aggregate_input_schema = quark_plan::scan_schema(input)
        .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
    let mut partial_task_ids = Vec::with_capacity(source_blocks.len());
    let block_count = source_blocks.len();
    let shuffle = ShuffleSpec {
        partition_count: DEFAULT_SHUFFLE_PARTITIONS,
        base_path: format!("/_quark/analysis/{job_id}/shuffle/stage-0"),
    };

    for (partition_index, block_id) in source_blocks.into_iter().enumerate() {
        let worker_id = select_worker(block_id, blocks, cluster)?;
        let task_id = stage_task_id(job_id, 0, partition_index as u32);
        let source = SourcePartition {
            partition_index: partition_index as u32,
            source_path: source_path.to_string(),
            block_id: block_id.to_string(),
            is_last_block: partition_index + 1 == block_count,
        };
        let physical_plan = PhysicalTaskPlan {
            job_id: job_id.to_string(),
            stage_id: 0,
            task_id: task_id.clone(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: input.clone(),
                group_exprs: group_exprs.to_vec(),
                aggr_exprs: aggr_exprs.to_vec(),
                source,
                shuffle: shuffle.clone(),
            },
        };
        let command = task_command(
            job_id,
            &task_id,
            partition_index as u32,
            block_id.to_string(),
            &physical_plan,
        )?;

        partial_task_ids.push(task_id.clone());
        tasks.push(TaskState {
            job_id: job_id.to_string(),
            task_id,
            stage_id: 0,
            kind: TaskKind::PartialAggregate,
            partition_index: partition_index as u32,
            partition_path: block_id.to_string(),
            status: proto::AnalysisTaskStatus::Pending,
            assigned_worker: Some(worker_id),
            queued: false,
            command,
            shuffle_artifacts: Vec::new(),
            tail_artifact: None,
            csv_column_map: std::collections::HashMap::new(),
            csv_header_width: 0,
            head_context: None,
            head_context_delivered: false,
            started_at: None,
            error: None,
            result_size_bytes: 0,
        });
    }

    let reduce_workers = select_reduce_workers(cluster)?;
    let mut final_task_ids = Vec::with_capacity(DEFAULT_SHUFFLE_PARTITIONS as usize);
    for partition_index in 0..DEFAULT_SHUFFLE_PARTITIONS {
        let reduce_worker = reduce_workers[partition_index as usize % reduce_workers.len()];
        let task_id = stage_task_id(job_id, 1, partition_index);
        let physical_plan = PhysicalTaskPlan {
            job_id: job_id.to_string(),
            stage_id: 1,
            task_id: task_id.clone(),
            kind: PhysicalTaskKind::FinalAggregate {
                aggregate_input_schema: aggregate_input_schema.clone(),
                group_exprs: group_exprs.to_vec(),
                aggr_exprs: aggr_exprs.to_vec(),
                inputs: Vec::new(),
                sink: plan.sink.clone(),
            },
        };
        let partition_path = format!("{}/partition-{partition_index}", shuffle.base_path);
        let command = task_command(
            job_id,
            &task_id,
            partition_index,
            partition_path.clone(),
            &physical_plan,
        )?;

        final_task_ids.push(task_id.clone());
        tasks.push(TaskState {
            job_id: job_id.to_string(),
            task_id,
            stage_id: 1,
            kind: TaskKind::FinalAggregate,
            partition_index,
            partition_path,
            status: proto::AnalysisTaskStatus::Pending,
            assigned_worker: Some(reduce_worker),
            queued: false,
            command,
            shuffle_artifacts: Vec::new(),
            tail_artifact: None,
            csv_column_map: std::collections::HashMap::new(),
            csv_header_width: 0,
            head_context: None,
            head_context_delivered: false,
            started_at: None,
            error: None,
            result_size_bytes: 0,
        });
    }

    Ok(PreparedJob {
        tasks,
        stages: vec![
            StageState {
                stage_id: 0,
                task_ids: partial_task_ids.clone(),
                depends_on: Vec::new(),
                queued: false,
            },
            StageState {
                stage_id: 1,
                task_ids: final_task_ids,
                depends_on: if partial_task_ids.is_empty() {
                    Vec::new()
                } else {
                    vec![0]
                },
                queued: false,
            },
        ],
    })
}

fn task_command(
    job_id: &str,
    task_id: &str,
    partition_index: u32,
    partition_path: String,
    physical_plan: &PhysicalTaskPlan,
) -> Result<proto::ExecuteTaskCommand, AnalysisError> {
    let execution_plan = encode_physical_task_plan(physical_plan)
        .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;

    Ok(proto::ExecuteTaskCommand {
        task_id: task_id.to_string(),
        job_id: job_id.to_string(),
        execution_plan,
        partition_index,
        partition_path,
    })
}

async fn ensure_shuffle_directories(
    fs: &FsManager,
    job_id: &str,
    partition_count: u32,
) -> Result<(), AnalysisError> {
    ensure_job_directories(fs, job_id, &["shuffle", "shuffle/stage-0"]).await?;
    for partition_index in 0..partition_count {
        ensure_directory(
            fs,
            &format!("/_quark/analysis/{job_id}/shuffle/stage-0/partition-{partition_index}"),
        )
        .await?;
    }

    Ok(())
}

async fn ensure_job_directories(
    fs: &FsManager,
    job_id: &str,
    subdirs: &[&str],
) -> Result<(), AnalysisError> {
    for path in [
        "/_quark".to_string(),
        "/_quark/analysis".to_string(),
        format!("/_quark/analysis/{job_id}"),
    ] {
        ensure_directory(fs, &path).await?;
    }
    for subdir in subdirs {
        ensure_directory(fs, &format!("/_quark/analysis/{job_id}/{subdir}")).await?;
    }
    Ok(())
}

async fn ensure_directory(fs: &FsManager, path: &str) -> Result<(), AnalysisError> {
    if fs.stat(path).await.is_ok() {
        return Ok(());
    }
    fs.create_directory(path).await?;
    Ok(())
}
