use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::time::Duration;

use parquet::file::metadata::{FooterTail, ParquetMetaData, ParquetMetaDataReader};
use quark_core::block_offset::BlockOffsetIndex;
use quark_core::proto;
use quark_plan::{
    JobPlan, LogicalPlan, PhysicalTaskKind, PhysicalTaskPlan, ShuffleSpec, SourcePartition,
    encode_physical_task_plan,
};
use tokio_stream::StreamExt;
use tracing::{debug, info, instrument, warn};

use crate::cluster::{Registry, WorkerStatus, worker_advertise_endpoint};
use crate::storage::blocks::Manager as BlockManager;
use crate::storage::inode::INodeKind;
use crate::storage::manager::FsManager;
use crate::{BlockId, WorkerId};

use super::validation::{
    CorePlan, decompose_plan, is_parquet_source, source_path, validate_supported_plan,
};
use super::zone_map;
use super::{
    AnalysisError, AnalysisJobManager, DEFAULT_SHUFFLE_PARTITIONS, PreparedJob, StageState,
    TaskKind, TaskState, stage_task_id,
};

const PARQUET_FOOTER_PREFETCH_BYTES: u64 = 64 * 1024;
const PARQUET_FOOTER_SIZE: u64 = 8;
const BLOCK_SIZE_WAIT_ATTEMPTS: usize = 50;
const BLOCK_SIZE_WAIT_INTERVAL: Duration = Duration::from_millis(100);

struct PlannedSourcePartition {
    partition_index: u32,
    block_id: BlockId,
    is_last_block: bool,
    row_group_index: Option<usize>,
}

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

        let decomposed = decompose_plan(&plan.input)?;
        match (&decomposed.core, &decomposed.limit) {
            (CorePlan::Aggregate { group_exprs, .. }, None) => {
                ensure_shuffle_directories(fs, job_id, 0, aggregate_partition_count(group_exprs))
                    .await?;
            }
            (CorePlan::Aggregate { group_exprs, .. }, Some(_)) => {
                ensure_shuffle_directories(fs, job_id, 0, aggregate_partition_count(group_exprs))
                    .await?;
                ensure_shuffle_directories(fs, job_id, 1, 1).await?;
            }
            (CorePlan::Scan(_), Some(_)) => {
                ensure_shuffle_directories(fs, job_id, 0, 1).await?;
            }
            (CorePlan::Scan(_), None) => {}
        }

        let (source_partitions, total_row_groups, pruned_row_groups) =
            if is_parquet_source(&plan.input) {
                self.plan_parquet_partitions(
                    source_path,
                    &plan.input,
                    &source_blocks,
                    blocks,
                    cluster,
                )
                .await?
            } else {
                let block_count = source_blocks.len();
                let partitions = source_blocks
                    .into_iter()
                    .enumerate()
                    .map(|(partition_index, block_id)| PlannedSourcePartition {
                        partition_index: partition_index as u32,
                        block_id,
                        is_last_block: partition_index + 1 == block_count,
                        row_group_index: None,
                    })
                    .collect();
                (partitions, 0, 0)
            };

        // Filesystem preparation and Parquet footer reads are async; placement is
        // synchronous. Serialize placement against other submissions and task
        // completions, and commit reservations only if the entire physical plan
        // succeeds.
        let mut loads = self.worker_loads.lock().expect("worker load lock poisoned");
        let mut planned_loads = loads.clone();
        let mut prepared = plan_physical_tasks(
            job_id,
            plan,
            source_path,
            source_partitions,
            blocks,
            cluster,
            &mut planned_loads,
        )?;
        prepared.total_row_groups = total_row_groups;
        prepared.pruned_row_groups = pruned_row_groups;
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

    async fn plan_parquet_partitions(
        &self,
        source_path: &str,
        logical_plan: &LogicalPlan,
        source_blocks: &[BlockId],
        blocks: &BlockManager,
        cluster: &Registry,
    ) -> Result<(Vec<PlannedSourcePartition>, u64, u64), AnalysisError> {
        if source_blocks.is_empty() {
            return Err(AnalysisError::UnsupportedSource(format!(
                "Parquet source {source_path} is empty"
            )));
        }

        let block_sizes = resolve_block_sizes(source_path, source_blocks, blocks).await?;
        let offsets = BlockOffsetIndex::try_new(block_sizes).ok_or_else(|| {
            AnalysisError::UnsupportedSource(format!(
                "Invalid block sizes for Parquet source {source_path}"
            ))
        })?;
        let file_size = offsets.file_end();
        if file_size < PARQUET_FOOTER_SIZE {
            return Err(AnalysisError::UnsupportedSource(format!(
                "Parquet source {source_path} is too small ({file_size} bytes)"
            )));
        }

        let metadata = self
            .read_parquet_metadata(source_path, source_blocks, &offsets, blocks, cluster)
            .await?;

        let num_row_groups = metadata.num_row_groups();
        let filters = zone_map::extract_scan_filters(logical_plan);
        let schema_descr = metadata.file_metadata().schema_descr();
        let surviving_row_groups: Vec<usize> = if filters.is_empty() {
            (0..num_row_groups).collect()
        } else {
            (0..num_row_groups)
                .filter(|&rg_idx| {
                    zone_map::row_group_may_match(
                        metadata.row_group(rg_idx),
                        schema_descr,
                        &filters,
                    )
                })
                .collect()
        };

        let surviving_count = surviving_row_groups.len();
        let pruned_row_groups = num_row_groups - surviving_count;
        if pruned_row_groups > 0 {
            info!(
                source_path,
                total_row_groups = num_row_groups,
                surviving_row_groups = surviving_count,
                pruned_row_groups,
                "Pruned Parquet row groups via zone maps"
            );
        }

        let mut partitions = Vec::with_capacity(surviving_count);
        for (partition_idx, rg_idx) in surviving_row_groups.into_iter().enumerate() {
            let primary_block_idx =
                select_row_group_primary_block(&metadata, rg_idx, &offsets, file_size);
            partitions.push(PlannedSourcePartition {
                partition_index: partition_idx as u32,
                block_id: source_blocks[primary_block_idx],
                is_last_block: partition_idx + 1 == surviving_count,
                row_group_index: Some(rg_idx),
            });
        }

        info!(
            source_path,
            file_size,
            blocks = source_blocks.len(),
            total_row_groups = num_row_groups,
            surviving_row_groups = surviving_count,
            pruned_row_groups,
            "Planned Parquet row-group partitions"
        );
        Ok((partitions, num_row_groups as u64, pruned_row_groups as u64))
    }

    async fn read_parquet_metadata(
        &self,
        source_path: &str,
        source_blocks: &[BlockId],
        offsets: &BlockOffsetIndex,
        blocks: &BlockManager,
        cluster: &Registry,
    ) -> Result<ParquetMetaData, AnalysisError> {
        let file_size = offsets.file_end();
        let tail_len = file_size.min(PARQUET_FOOTER_PREFETCH_BYTES);
        let tail_start = file_size - tail_len;
        let tail_bytes = self
            .fetch_file_range(
                source_path,
                source_blocks,
                offsets,
                tail_start..file_size,
                blocks,
                cluster,
            )
            .await?;

        let footer_tail =
            FooterTail::try_from(&tail_bytes[tail_bytes.len() - 8..]).map_err(|error| {
                AnalysisError::UnsupportedSource(format!(
                    "Invalid Parquet footer for {source_path}: {error}"
                ))
            })?;
        if footer_tail.is_encrypted_footer() {
            return Err(AnalysisError::UnsupportedSource(format!(
                "Encrypted Parquet footer for {source_path} is not supported"
            )));
        }

        let metadata_len = footer_tail.metadata_length() as u64;
        let total_footer_len = metadata_len
            .checked_add(PARQUET_FOOTER_SIZE)
            .ok_or_else(|| {
                AnalysisError::UnsupportedSource(format!(
                    "Parquet footer length overflow for {source_path}"
                ))
            })?;
        if total_footer_len > file_size {
            return Err(AnalysisError::UnsupportedSource(format!(
                "Parquet footer length ({total_footer_len}) exceeds file size ({file_size}) for {source_path}"
            )));
        }

        let metadata_start = file_size - total_footer_len;
        let metadata_end = file_size - PARQUET_FOOTER_SIZE;

        if metadata_start >= tail_start {
            let rel_start = (metadata_start - tail_start) as usize;
            let rel_end = (metadata_end - tail_start) as usize;
            ParquetMetaDataReader::decode_metadata(&tail_bytes[rel_start..rel_end]).map_err(
                |error| {
                    AnalysisError::UnsupportedSource(format!(
                        "Failed to decode Parquet metadata for {source_path}: {error}"
                    ))
                },
            )
        } else {
            let mut full_metadata = self
                .fetch_file_range(
                    source_path,
                    source_blocks,
                    offsets,
                    metadata_start..tail_start,
                    blocks,
                    cluster,
                )
                .await?;
            full_metadata.extend_from_slice(&tail_bytes[..tail_bytes.len() - 8]);
            ParquetMetaDataReader::decode_metadata(&full_metadata).map_err(|error| {
                AnalysisError::UnsupportedSource(format!(
                    "Failed to decode Parquet metadata for {source_path}: {error}"
                ))
            })
        }
    }

    async fn fetch_file_range(
        &self,
        source_path: &str,
        source_blocks: &[BlockId],
        offsets: &BlockOffsetIndex,
        range: Range<u64>,
        blocks: &BlockManager,
        cluster: &Registry,
    ) -> Result<Vec<u8>, AnalysisError> {
        let expected_total = usize::try_from(range.end - range.start).map_err(|_| {
            AnalysisError::UnsupportedSource(format!(
                "Parquet footer range overflow for {source_path}"
            ))
        })?;
        let covered: Vec<(usize, Range<u64>)> = offsets
            .cover(range.clone())
            .ok_or_else(|| {
                AnalysisError::UnsupportedSource(format!(
                    "Parquet footer range {range:?} out of bounds for {source_path}"
                ))
            })?
            .collect();

        let mut output = Vec::with_capacity(expected_total);
        for (block_idx, local_range) in covered {
            let block_id = source_blocks[block_idx];
            let replica_addrs: Vec<String> = {
                let info = blocks
                    .blocks
                    .get(&block_id)
                    .ok_or(AnalysisError::NoAvailableWorker(block_id))?;
                info.locations
                    .iter()
                    .filter_map(|worker_id| {
                        cluster.workers.get(worker_id).and_then(|worker| {
                            (worker.status == WorkerStatus::Live)
                                .then(|| worker_advertise_endpoint(&worker.advertise_addr))
                        })
                    })
                    .collect()
            };
            if replica_addrs.is_empty() {
                return Err(AnalysisError::NoAvailableWorker(block_id));
            }

            let expected_len = local_range.end - local_range.start;
            let mut last_error = None;
            let mut downloaded = None;
            for addr in &replica_addrs {
                match self
                    .download_block_range_from_worker(
                        block_id,
                        addr,
                        local_range.start,
                        expected_len,
                    )
                    .await
                {
                    Ok(bytes) => {
                        downloaded = Some(bytes);
                        break;
                    }
                    Err(error) => {
                        warn!(
                            %block_id,
                            worker = %addr,
                            ?local_range,
                            %error,
                            "Failed to read Parquet footer block range from worker, trying next replica"
                        );
                        last_error = Some(error);
                    }
                }
            }

            let bytes = downloaded.ok_or_else(|| {
                AnalysisError::UnsupportedSource(format!(
                    "Failed to read Parquet footer from block {block_id} for {source_path}: {}",
                    last_error.unwrap_or_else(|| "no live replicas succeeded".to_string())
                ))
            })?;
            output.extend_from_slice(&bytes);
        }

        if output.len() != expected_total {
            return Err(AnalysisError::UnsupportedSource(format!(
                "Parquet footer read for {source_path} returned {} bytes, expected {expected_total}",
                output.len()
            )));
        }
        Ok(output)
    }

    async fn download_block_range_from_worker(
        &self,
        block_id: BlockId,
        worker_addr: &str,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String> {
        let mut client = self
            .worker_pool
            .get_or_connect(worker_addr)
            .await
            .map_err(|error| error.to_string())?;
        let mut stream = client
            .download_block_range(block_id.into(), Some(offset), Some(length))
            .await
            .map_err(|error| error.to_string())?;
        let mut bytes = Vec::with_capacity(usize::try_from(length).unwrap_or(0));
        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res.map_err(|error| error.to_string())?;
            if !quark_core::verify_chunk_checksum(&chunk.data, &chunk.checksum) {
                return Err("checksum mismatch while reading Parquet footer".into());
            }
            bytes.extend_from_slice(&chunk.data);
        }
        if bytes.len() as u64 != length {
            return Err(format!(
                "block range returned {} bytes, expected {length}",
                bytes.len()
            ));
        }
        Ok(bytes)
    }
}

async fn resolve_block_sizes(
    source_path: &str,
    source_blocks: &[BlockId],
    blocks: &BlockManager,
) -> Result<Vec<u64>, AnalysisError> {
    for attempt in 0..=BLOCK_SIZE_WAIT_ATTEMPTS {
        let mut sizes = Vec::with_capacity(source_blocks.len());
        let mut waiting = false;
        for &block_id in source_blocks {
            let info = blocks
                .blocks
                .get(&block_id)
                .ok_or(AnalysisError::NoAvailableWorker(block_id))?;
            if info.size == 0 {
                waiting = true;
                break;
            }
            sizes.push(info.size);
        }
        if !waiting {
            return Ok(sizes);
        }
        if attempt < BLOCK_SIZE_WAIT_ATTEMPTS {
            tokio::time::sleep(BLOCK_SIZE_WAIT_INTERVAL).await;
        }
    }
    Err(AnalysisError::UnsupportedSource(format!(
        "Finalized block sizes for Parquet source {source_path} were not published"
    )))
}

fn select_row_group_primary_block(
    metadata: &ParquetMetaData,
    rg_idx: usize,
    offsets: &BlockOffsetIndex,
    file_size: u64,
) -> usize {
    let row_group = metadata.row_group(rg_idx);
    let mut min_start = u64::MAX;
    let mut max_end = 0u64;
    for col in row_group.columns() {
        let (start, len) = col.byte_range();
        if let Some(end) = start.checked_add(len) {
            min_start = min_start.min(start);
            max_end = max_end.max(end);
        }
    }
    if min_start >= max_end {
        return 0;
    }
    let clamped_end = max_end.min(file_size);
    if min_start >= clamped_end {
        return 0;
    }
    offsets
        .cover(min_start..clamped_end)
        .and_then(|iter| {
            iter.max_by(|(idx_a, range_a), (idx_b, range_b)| {
                let len_a = range_a.end - range_a.start;
                let len_b = range_b.end - range_b.start;
                len_a.cmp(&len_b).then_with(|| idx_b.cmp(idx_a))
            })
        })
        .map(|(idx, _)| idx)
        .unwrap_or(0)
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
    source_partitions: Vec<PlannedSourcePartition>,
    blocks: &BlockManager,
    cluster: &Registry,
    loads: &mut HashMap<WorkerId, usize>,
) -> Result<PreparedJob, AnalysisError> {
    let decomposed = decompose_plan(&plan.input)?;
    match (decomposed.core, decomposed.limit) {
        (
            CorePlan::Aggregate {
                input: scan_input,
                group_exprs,
                aggr_exprs,
                having,
            },
            Some(limit),
        ) => plan_aggregate_limit_tasks(
            job_id,
            plan,
            scan_input,
            group_exprs,
            aggr_exprs,
            having,
            limit.order_by,
            limit.limit,
            limit.offset,
            decomposed.post_project,
            source_path,
            source_partitions,
            blocks,
            cluster,
            loads,
        ),
        (CorePlan::Scan(scan_input), Some(limit)) => plan_scan_limit_tasks(
            job_id,
            plan,
            scan_input,
            limit.order_by,
            limit.limit,
            limit.offset,
            decomposed.post_project,
            source_path,
            source_partitions,
            blocks,
            cluster,
            loads,
        ),
        (
            CorePlan::Aggregate {
                input,
                group_exprs,
                aggr_exprs,
                having,
            },
            None,
        ) => plan_aggregate_tasks(
            job_id,
            plan,
            input,
            group_exprs,
            aggr_exprs,
            having,
            source_path,
            source_partitions,
            blocks,
            cluster,
            loads,
        ),
        (CorePlan::Scan(_), None) => plan_scan_write_tasks(
            job_id,
            plan,
            source_path,
            source_partitions,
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
    source_partitions: Vec<PlannedSourcePartition>,
    blocks: &BlockManager,
    cluster: &Registry,
    loads: &mut HashMap<WorkerId, usize>,
) -> Result<PreparedJob, AnalysisError> {
    let mut tasks = Vec::with_capacity(source_partitions.len());
    let mut stage_task_ids = Vec::with_capacity(source_partitions.len());

    for partition in source_partitions {
        let worker_id = select_worker(partition.block_id, blocks, cluster, loads)?;
        let task_id = stage_task_id(job_id, 0, partition.partition_index);
        let block_id_str = partition.block_id.to_string();
        let source = SourcePartition {
            partition_index: partition.partition_index,
            source_path: source_path.to_string(),
            block_id: block_id_str.clone(),
            is_last_block: partition.is_last_block,
            row_group_index: partition.row_group_index,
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
            partition.partition_index,
            block_id_str.clone(),
            &physical_plan,
        )?;

        stage_task_ids.push(task_id.clone());
        tasks.push(TaskState {
            job_id: job_id.to_string(),
            task_id,
            stage_id: 0,
            kind: TaskKind::ScanWrite,
            partition_index: partition.partition_index,
            partition_path: block_id_str,
            status: proto::AnalysisTaskStatus::Pending,
            assigned_worker: Some(worker_id),
            queued: false,
            command,
            shuffle_artifacts: Vec::new(),
            started_at: None,
            error: None,
            result_size_bytes: 0,
            metrics: None,
            attempts: 0,
        });
    }

    Ok(PreparedJob {
        total_row_groups: 0,
        pruned_row_groups: 0,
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
    having: Option<quark_plan::Expr>,
    source_path: &str,
    source_partitions: Vec<PlannedSourcePartition>,
    blocks: &BlockManager,
    cluster: &Registry,
    loads: &mut HashMap<WorkerId, usize>,
) -> Result<PreparedJob, AnalysisError> {
    let mut tasks =
        Vec::with_capacity(source_partitions.len() + DEFAULT_SHUFFLE_PARTITIONS as usize);
    let aggregate_input_schema = quark_plan::scan_schema(input)
        .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
    let mut partial_task_ids = Vec::with_capacity(source_partitions.len());
    let shuffle = ShuffleSpec {
        partition_count: aggregate_partition_count(group_exprs),
        base_path: format!("/_quark/analysis/{job_id}/shuffle/stage-0"),
    };

    for partition in source_partitions {
        let worker_id = select_worker(partition.block_id, blocks, cluster, loads)?;
        let task_id = stage_task_id(job_id, 0, partition.partition_index);
        let block_id_str = partition.block_id.to_string();
        let source = SourcePartition {
            partition_index: partition.partition_index,
            source_path: source_path.to_string(),
            block_id: block_id_str.clone(),
            is_last_block: partition.is_last_block,
            row_group_index: partition.row_group_index,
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
            partition.partition_index,
            block_id_str.clone(),
            &physical_plan,
        )?;

        partial_task_ids.push(task_id.clone());
        tasks.push(TaskState {
            job_id: job_id.to_string(),
            task_id,
            stage_id: 0,
            kind: TaskKind::PartialAggregate,
            partition_index: partition.partition_index,
            partition_path: block_id_str,
            status: proto::AnalysisTaskStatus::Pending,
            assigned_worker: Some(worker_id),
            queued: false,
            command,
            shuffle_artifacts: Vec::new(),
            started_at: None,
            error: None,
            result_size_bytes: 0,
            metrics: None,
            attempts: 0,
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
                having: having.clone(),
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
            metrics: None,
            attempts: 0,
        });
    }

    Ok(PreparedJob {
        total_row_groups: 0,
        pruned_row_groups: 0,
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
    post_project: Option<&[quark_plan::Expr]>,
    source_path: &str,
    source_partitions: Vec<PlannedSourcePartition>,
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
    let partition_count = source_partitions.len();
    let mut tasks = Vec::with_capacity(partition_count + 1);
    let mut partial_task_ids = Vec::with_capacity(partition_count);
    let shuffle = ShuffleSpec {
        partition_count: 1,
        base_path: format!("/_quark/analysis/{job_id}/shuffle/stage-0"),
    };

    for partition in source_partitions {
        let worker_id = select_worker(partition.block_id, blocks, cluster, loads)?;
        let task_id = stage_task_id(job_id, 0, partition.partition_index);
        let block_id_str = partition.block_id.to_string();
        let source = SourcePartition {
            partition_index: partition.partition_index,
            source_path: source_path.to_string(),
            block_id: block_id_str.clone(),
            is_last_block: partition.is_last_block,
            row_group_index: partition.row_group_index,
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
            partition.partition_index,
            block_id_str.clone(),
            &physical_plan,
        )?;

        partial_task_ids.push(task_id.clone());
        tasks.push(TaskState {
            job_id: job_id.to_string(),
            task_id,
            stage_id: 0,
            kind: TaskKind::PartialLimit,
            partition_index: partition.partition_index,
            partition_path: block_id_str,
            status: proto::AnalysisTaskStatus::Pending,
            assigned_worker: Some(worker_id),
            queued: false,
            command,
            shuffle_artifacts: Vec::new(),
            started_at: None,
            error: None,
            result_size_bytes: 0,
            metrics: None,
            attempts: 0,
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
            project: post_project.map(|exprs| exprs.to_vec()),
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
        metrics: None,
        attempts: 0,
    });

    Ok(PreparedJob {
        total_row_groups: 0,
        pruned_row_groups: 0,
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
    having: Option<quark_plan::Expr>,
    order_by: &[quark_plan::SortExpr],
    limit: usize,
    offset: usize,
    post_project: Option<&[quark_plan::Expr]>,
    source_path: &str,
    source_partitions: Vec<PlannedSourcePartition>,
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
    let partition_count = source_partitions.len();
    let mut tasks =
        Vec::with_capacity(partition_count + stage0_shuffle.partition_count as usize + 1);
    let mut partial_task_ids = Vec::with_capacity(partition_count);

    for partition in source_partitions {
        let worker_id = select_worker(partition.block_id, blocks, cluster, loads)?;
        let task_id = stage_task_id(job_id, 0, partition.partition_index);
        let block_id_str = partition.block_id.to_string();
        let source = SourcePartition {
            partition_index: partition.partition_index,
            source_path: source_path.to_string(),
            block_id: block_id_str.clone(),
            is_last_block: partition.is_last_block,
            row_group_index: partition.row_group_index,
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
            partition.partition_index,
            block_id_str.clone(),
            &physical_plan,
        )?;

        partial_task_ids.push(task_id.clone());
        tasks.push(TaskState {
            job_id: job_id.to_string(),
            task_id,
            stage_id: 0,
            kind: TaskKind::PartialAggregate,
            partition_index: partition.partition_index,
            partition_path: block_id_str,
            status: proto::AnalysisTaskStatus::Pending,
            assigned_worker: Some(worker_id),
            queued: false,
            command,
            shuffle_artifacts: Vec::new(),
            started_at: None,
            error: None,
            result_size_bytes: 0,
            metrics: None,
            attempts: 0,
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
                having: having.clone(),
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
            metrics: None,
            attempts: 0,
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
            project: post_project.map(|exprs| exprs.to_vec()),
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
        metrics: None,
        attempts: 0,
    });

    Ok(PreparedJob {
        total_row_groups: 0,
        pruned_row_groups: 0,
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
