use std::collections::{BTreeMap, HashMap};

use quark_core::proto;
use quark_plan::{
    JobPlan, LogicalPlan, PhysicalTaskKind, PhysicalTaskPlan, ShuffleSpec, SourcePartition,
    encode_physical_task_plan,
};
use tracing::{debug, info, instrument};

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
    #[instrument(name = "analysis_planning", skip_all, fields(job_id))]
    pub(super) async fn prepare_physical_job(
        &self,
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
            ..
        } = inode.kind
        else {
            return Err(AnalysisError::UnsupportedSource(format!(
                "{source_path} is a directory"
            )));
        };

        match &plan.input {
            LogicalPlan::Aggregate { group_exprs, .. } => {
                ensure_shuffle_directories(fs, job_id, 0, aggregate_partition_count(group_exprs))
                    .await?;
            }
            LogicalPlan::Limit { input, .. } => {
                let inner = match input.as_ref() {
                    LogicalPlan::Sort { input, .. } => input.as_ref(),
                    other => other,
                };
                match inner {
                    LogicalPlan::Aggregate { group_exprs, .. } => {
                        ensure_shuffle_directories(
                            fs,
                            job_id,
                            0,
                            aggregate_partition_count(group_exprs),
                        )
                        .await?;
                        ensure_shuffle_directories(fs, job_id, 1, 1).await?;
                    }
                    _ => {
                        ensure_shuffle_directories(fs, job_id, 0, 1).await?;
                    }
                }
            }
            _ => {}
        }

        // Filesystem preparation is async; placement is synchronous. Serialize
        // placement against other submissions and task completions, and commit
        // reservations only if the entire physical plan succeeds.
        let mut loads = self.worker_loads.lock().expect("worker load lock poisoned");
        let mut planned_loads = loads.clone();
        let prepared = plan_physical_tasks(
            job_id,
            plan,
            source_path,
            source_blocks,
            blocks,
            cluster,
            &mut planned_loads,
        )?;
        *loads = planned_loads;
        // Do not keep the placement lock while emitting assignment logs.
        drop(loads);
        let mut assignments = BTreeMap::<(u32, WorkerId), usize>::new();
        for task in &prepared.tasks {
            if let Some(worker_id) = task.assigned_worker {
                *assignments.entry((task.stage_id, worker_id)).or_default() += 1;
                debug!(task_id = %task.task_id, stage_id = task.stage_id,
                    task_kind = ?task.kind, worker_id = worker_id.0,
                    partition_index = task.partition_index, "Analysis task assigned");
            }
        }
        for ((stage_id, worker_id), tasks) in assignments {
            info!(
                stage_id,
                worker_id = worker_id.0,
                tasks,
                "Analysis stage worker assignments"
            );
        }
        Ok(prepared)
    }
}

fn select_worker(
    block_id: BlockId,
    blocks: &BlockManager,
    cluster: &Registry,
    loads: &mut HashMap<WorkerId, usize>,
) -> Result<WorkerId, AnalysisError> {
    let info = blocks
        .blocks
        .get(&block_id)
        .ok_or(AnalysisError::NoAvailableWorker(block_id))?;

    reserve_least_loaded(
        info.locations.iter().copied().filter(|worker_id| {
            cluster
                .workers
                .get(worker_id)
                .map(|worker| worker.status == WorkerStatus::Live)
                .unwrap_or(false)
        }),
        loads,
    )
    .ok_or(AnalysisError::NoAvailableWorker(block_id))
}

fn reserve_least_loaded(
    candidates: impl Iterator<Item = WorkerId>,
    loads: &mut HashMap<WorkerId, usize>,
) -> Option<WorkerId> {
    // Worker ID breaks ties independently of replica/DashMap iteration order.
    let worker = candidates.min_by_key(|id| (loads.get(id).copied().unwrap_or(0), *id))?;
    *loads.entry(worker).or_default() += 1;
    Some(worker)
}

fn aggregate_partition_count(group_exprs: &[quark_plan::Expr]) -> u32 {
    if group_exprs.is_empty() {
        1
    } else {
        DEFAULT_SHUFFLE_PARTITIONS
    }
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
    loads: &mut HashMap<WorkerId, usize>,
) -> Result<PreparedJob, AnalysisError> {
    match &plan.input {
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => {
            let (inner, order_by) = match input.as_ref() {
                LogicalPlan::Sort { input, exprs } => (input.as_ref(), exprs.as_slice()),
                other => (other, &[][..]),
            };
            match inner {
                LogicalPlan::Aggregate {
                    input: scan_input,
                    group_exprs,
                    aggr_exprs,
                } => plan_aggregate_limit_tasks(
                    job_id,
                    plan,
                    scan_input,
                    group_exprs,
                    aggr_exprs,
                    order_by,
                    *limit,
                    *offset,
                    source_path,
                    source_blocks,
                    blocks,
                    cluster,
                    loads,
                ),
                scan_input => plan_scan_limit_tasks(
                    job_id,
                    plan,
                    scan_input,
                    order_by,
                    *limit,
                    *offset,
                    source_path,
                    source_blocks,
                    blocks,
                    cluster,
                    loads,
                ),
            }
        }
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
            loads,
        ),
        _ => plan_scan_write_tasks(
            job_id,
            plan,
            source_path,
            source_blocks,
            blocks,
            cluster,
            loads,
        ),
    }
}

fn plan_scan_write_tasks(
    job_id: &str,
    plan: &JobPlan,
    source_path: &str,
    source_blocks: Vec<BlockId>,
    blocks: &BlockManager,
    cluster: &Registry,
    loads: &mut HashMap<WorkerId, usize>,
) -> Result<PreparedJob, AnalysisError> {
    let mut tasks = Vec::with_capacity(source_blocks.len());
    let mut stage_task_ids = Vec::with_capacity(source_blocks.len());
    let block_count = source_blocks.len();

    for (partition_index, block_id) in source_blocks.into_iter().enumerate() {
        let worker_id = select_worker(block_id, blocks, cluster, loads)?;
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
    loads: &mut HashMap<WorkerId, usize>,
) -> Result<PreparedJob, AnalysisError> {
    let mut tasks = Vec::with_capacity(source_blocks.len() + DEFAULT_SHUFFLE_PARTITIONS as usize);
    let aggregate_input_schema = quark_plan::scan_schema(input)
        .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
    let mut partial_task_ids = Vec::with_capacity(source_blocks.len());
    let block_count = source_blocks.len();
    let shuffle = ShuffleSpec {
        partition_count: aggregate_partition_count(group_exprs),
        base_path: format!("/_quark/analysis/{job_id}/shuffle/stage-0"),
    };

    for (partition_index, block_id) in source_blocks.into_iter().enumerate() {
        let worker_id = select_worker(block_id, blocks, cluster, loads)?;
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
            started_at: None,
            error: None,
            result_size_bytes: 0,
        });
    }

    let reduce_workers = select_reduce_workers(cluster)?;
    // Global aggregation has exactly one owning reducer, including empty input.
    let final_partition_count = shuffle.partition_count;
    let mut final_task_ids = Vec::with_capacity(final_partition_count as usize);
    for partition_index in 0..final_partition_count {
        let reduce_worker = reserve_least_loaded(reduce_workers.iter().copied(), loads)
            .ok_or(AnalysisError::NoAvailableStageWorker)?;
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

#[allow(clippy::too_many_arguments)]
fn plan_scan_limit_tasks(
    job_id: &str,
    plan: &JobPlan,
    scan_input: &LogicalPlan,
    order_by: &[quark_plan::SortExpr],
    limit: usize,
    offset: usize,
    source_path: &str,
    source_blocks: Vec<BlockId>,
    blocks: &BlockManager,
    cluster: &Registry,
    loads: &mut HashMap<WorkerId, usize>,
) -> Result<PreparedJob, AnalysisError> {
    let fetch = limit
        .checked_add(offset)
        .ok_or_else(|| AnalysisError::InvalidPlan("Limit + offset overflow".into()))?;
    let fetch = if limit == 0 { 0 } else { fetch };
    let input_schema = quark_plan::scan_schema(scan_input)
        .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
    let block_count = source_blocks.len();
    let mut tasks = Vec::with_capacity(block_count + 1);
    let mut partial_task_ids = Vec::with_capacity(block_count);
    let shuffle = ShuffleSpec {
        partition_count: 1,
        base_path: format!("/_quark/analysis/{job_id}/shuffle/stage-0"),
    };

    for (partition_index, block_id) in source_blocks.into_iter().enumerate() {
        let worker_id = select_worker(block_id, blocks, cluster, loads)?;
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
            kind: PhysicalTaskKind::PartialLimit {
                input: scan_input.clone(),
                order_by: order_by.to_vec(),
                limit: fetch,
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
            kind: TaskKind::PartialLimit,
            partition_index: partition_index as u32,
            partition_path: block_id.to_string(),
            status: proto::AnalysisTaskStatus::Pending,
            assigned_worker: Some(worker_id),
            queued: false,
            command,
            shuffle_artifacts: Vec::new(),
            started_at: None,
            error: None,
            result_size_bytes: 0,
        });
    }

    let reduce_workers = select_reduce_workers(cluster)?;
    let merge_worker = reserve_least_loaded(reduce_workers.iter().copied(), loads)
        .ok_or(AnalysisError::NoAvailableStageWorker)?;
    let merge_task_id = stage_task_id(job_id, 1, 0);
    let merge_partition_path = format!("{}/partition-0", shuffle.base_path);
    let merge_plan = PhysicalTaskPlan {
        job_id: job_id.to_string(),
        stage_id: 1,
        task_id: merge_task_id.clone(),
        kind: PhysicalTaskKind::MergeLimit {
            input_schema,
            order_by: order_by.to_vec(),
            limit,
            offset,
            inputs: Vec::new(),
            sink: plan.sink.clone(),
        },
    };
    let merge_command = task_command(
        job_id,
        &merge_task_id,
        0,
        merge_partition_path.clone(),
        &merge_plan,
    )?;
    tasks.push(TaskState {
        job_id: job_id.to_string(),
        task_id: merge_task_id.clone(),
        stage_id: 1,
        kind: TaskKind::MergeLimit,
        partition_index: 0,
        partition_path: merge_partition_path,
        status: proto::AnalysisTaskStatus::Pending,
        assigned_worker: Some(merge_worker),
        queued: false,
        command: merge_command,
        shuffle_artifacts: Vec::new(),
        started_at: None,
        error: None,
        result_size_bytes: 0,
    });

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
                task_ids: vec![merge_task_id],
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

#[allow(clippy::too_many_arguments)]
fn plan_aggregate_limit_tasks(
    job_id: &str,
    plan: &JobPlan,
    input: &LogicalPlan,
    group_exprs: &[quark_plan::Expr],
    aggr_exprs: &[quark_plan::AggregateExpr],
    order_by: &[quark_plan::SortExpr],
    limit: usize,
    offset: usize,
    source_path: &str,
    source_blocks: Vec<BlockId>,
    blocks: &BlockManager,
    cluster: &Registry,
    loads: &mut HashMap<WorkerId, usize>,
) -> Result<PreparedJob, AnalysisError> {
    let fetch = limit
        .checked_add(offset)
        .ok_or_else(|| AnalysisError::InvalidPlan("Limit + offset overflow".into()))?;
    let fetch = if limit == 0 { 0 } else { fetch };
    let aggregate_input_schema = quark_plan::scan_schema(input)
        .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
    let aggregate_output_schema =
        quark_plan::aggregate_schema(&aggregate_input_schema, group_exprs, aggr_exprs)
            .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
    let stage0_shuffle = ShuffleSpec {
        partition_count: aggregate_partition_count(group_exprs),
        base_path: format!("/_quark/analysis/{job_id}/shuffle/stage-0"),
    };
    let stage1_shuffle = ShuffleSpec {
        partition_count: 1,
        base_path: format!("/_quark/analysis/{job_id}/shuffle/stage-1"),
    };
    let block_count = source_blocks.len();
    let mut tasks = Vec::with_capacity(block_count + stage0_shuffle.partition_count as usize + 1);
    let mut partial_task_ids = Vec::with_capacity(block_count);

    for (partition_index, block_id) in source_blocks.into_iter().enumerate() {
        let worker_id = select_worker(block_id, blocks, cluster, loads)?;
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
                shuffle: stage0_shuffle.clone(),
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
            started_at: None,
            error: None,
            result_size_bytes: 0,
        });
    }

    let reduce_workers = select_reduce_workers(cluster)?;
    let final_partition_count = stage0_shuffle.partition_count;
    let mut final_task_ids = Vec::with_capacity(final_partition_count as usize);
    for partition_index in 0..final_partition_count {
        let reduce_worker = reserve_least_loaded(reduce_workers.iter().copied(), loads)
            .ok_or(AnalysisError::NoAvailableStageWorker)?;
        let task_id = stage_task_id(job_id, 1, partition_index);
        let physical_plan = PhysicalTaskPlan {
            job_id: job_id.to_string(),
            stage_id: 1,
            task_id: task_id.clone(),
            kind: PhysicalTaskKind::FinalAggregateLimit {
                aggregate_input_schema: aggregate_input_schema.clone(),
                group_exprs: group_exprs.to_vec(),
                aggr_exprs: aggr_exprs.to_vec(),
                order_by: order_by.to_vec(),
                limit: fetch,
                inputs: Vec::new(),
                shuffle: stage1_shuffle.clone(),
            },
        };
        let partition_path = format!("{}/partition-{partition_index}", stage0_shuffle.base_path);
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
            kind: TaskKind::FinalAggregateLimit,
            partition_index,
            partition_path,
            status: proto::AnalysisTaskStatus::Pending,
            assigned_worker: Some(reduce_worker),
            queued: false,
            command,
            shuffle_artifacts: Vec::new(),
            started_at: None,
            error: None,
            result_size_bytes: 0,
        });
    }

    let merge_worker = reserve_least_loaded(reduce_workers.iter().copied(), loads)
        .ok_or(AnalysisError::NoAvailableStageWorker)?;
    let merge_task_id = stage_task_id(job_id, 2, 0);
    let merge_partition_path = format!("{}/partition-0", stage1_shuffle.base_path);
    let merge_plan = PhysicalTaskPlan {
        job_id: job_id.to_string(),
        stage_id: 2,
        task_id: merge_task_id.clone(),
        kind: PhysicalTaskKind::MergeLimit {
            input_schema: aggregate_output_schema,
            order_by: order_by.to_vec(),
            limit,
            offset,
            inputs: Vec::new(),
            sink: plan.sink.clone(),
        },
    };
    let merge_command = task_command(
        job_id,
        &merge_task_id,
        0,
        merge_partition_path.clone(),
        &merge_plan,
    )?;
    tasks.push(TaskState {
        job_id: job_id.to_string(),
        task_id: merge_task_id.clone(),
        stage_id: 2,
        kind: TaskKind::MergeLimit,
        partition_index: 0,
        partition_path: merge_partition_path,
        status: proto::AnalysisTaskStatus::Pending,
        assigned_worker: Some(merge_worker),
        queued: false,
        command: merge_command,
        shuffle_artifacts: Vec::new(),
        started_at: None,
        error: None,
        result_size_bytes: 0,
    });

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
            StageState {
                stage_id: 2,
                task_ids: vec![merge_task_id],
                depends_on: vec![1],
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
        trace_context: HashMap::new(),
    })
}

async fn ensure_shuffle_directories(
    fs: &FsManager,
    job_id: &str,
    stage_id: u32,
    partition_count: u32,
) -> Result<(), AnalysisError> {
    let stage_dir = format!("shuffle/stage-{stage_id}");
    ensure_job_directories(fs, job_id, &["shuffle", &stage_dir]).await?;
    for partition_index in 0..partition_count {
        ensure_directory(
            fs,
            &format!(
                "/_quark/analysis/{job_id}/shuffle/stage-{stage_id}/partition-{partition_index}"
            ),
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
