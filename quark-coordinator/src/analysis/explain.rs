//! Explain the actual stage graph without publishing a job, reserving worker
//! load, or dispatching tasks. Worker-local physical trees are formatted by a
//! live worker via `WorkerService::ExplainTasks` so the coordinator does not
//! depend on `quark-compute`.
use quark_client::ClientError;
use quark_plan::{
    JobPlan, LogicalPlan, PhysicalTaskKind, PhysicalTaskPlan, encode_physical_task_plan, explain,
};
use tracing::{instrument, warn};

use super::{
    AnalysisError, AnalysisJobManager, TaskKind,
    planner::{StageTemplate, build_stage_specs, source_partition},
    stage_task_id,
    validation::{is_parquet_source, validate_supported_plan},
};
use crate::{
    cluster::{Registry, WorkerStatus, worker_advertise_endpoint},
    storage::{blocks::Manager as BlockManager, manager::FsManager},
};

const EXPLAIN_JOB_ID: &str = "explain";

struct ExplainedStage {
    stage_id: u32,
    kind: TaskKind,
    partition_count: usize,
    depends_on: Vec<u32>,
    representative: Option<PhysicalTaskPlan>,
}

struct ExplainedJob {
    total_row_groups: u64,
    pruned_row_groups: u64,
    stages: Vec<ExplainedStage>,
}

impl AnalysisJobManager {
    #[instrument(name = "analysis_explain", skip_all)]
    pub(crate) async fn explain_job(
        &self,
        plan: &JobPlan,
        fs: &FsManager,
        blocks: &BlockManager,
        cluster: &Registry,
    ) -> Result<String, AnalysisError> {
        validate_supported_plan(plan)?;
        let worker_addrs = live_worker_endpoints(cluster);
        if worker_addrs.is_empty() {
            return Err(AnalysisError::NoAvailableStageWorker);
        }

        let explained = self.plan_explain_stages(plan, fs, blocks, cluster).await?;

        let mut encoded_tasks = Vec::with_capacity(explained.stages.len());
        for stage in &explained.stages {
            if let Some(task) = &stage.representative {
                let encoded = encode_physical_task_plan(task)
                    .map_err(|e| AnalysisError::InvalidPlan(e.to_string()))?;
                encoded_tasks.push(encoded);
            }
        }

        let physical_trees = if encoded_tasks.is_empty() {
            Vec::new()
        } else {
            self.explain_tasks_on_workers(&worker_addrs, encoded_tasks)
                .await?
        };

        format_plan(&plan.input, &explained, &physical_trees)
    }

    async fn plan_explain_stages(
        &self,
        plan: &JobPlan,
        fs: &FsManager,
        blocks: &BlockManager,
        cluster: &Registry,
    ) -> Result<ExplainedJob, AnalysisError> {
        validate_supported_plan(plan)?;
        let resolved = self
            .resolve_source_partitions(&plan.input, fs, blocks, cluster)
            .await?;

        let specs = build_stage_specs(
            EXPLAIN_JOB_ID,
            &plan.input,
            &plan.sink,
            !resolved.partitions.is_empty(),
        )?;

        let first_source = resolved
            .partitions
            .first()
            .map(|partition| source_partition(&resolved.source_path, partition));

        let stages = specs
            .into_iter()
            .map(|spec| match spec.template {
                StageTemplate::Scan(scan) => ExplainedStage {
                    stage_id: spec.stage_id,
                    kind: scan.task_kind(),
                    partition_count: resolved.partitions.len(),
                    depends_on: spec.depends_on,
                    representative: first_source.clone().map(|source| {
                        representative_task(spec.stage_id, scan.to_physical_kind(source))
                    }),
                },
                StageTemplate::Reduce {
                    kind,
                    partition_count,
                    task_kind,
                    ..
                } => ExplainedStage {
                    stage_id: spec.stage_id,
                    kind,
                    partition_count: partition_count as usize,
                    depends_on: spec.depends_on,
                    representative: Some(representative_task(spec.stage_id, task_kind)),
                },
            })
            .collect();

        Ok(ExplainedJob {
            total_row_groups: resolved.total_row_groups,
            pruned_row_groups: resolved.pruned_row_groups,
            stages,
        })
    }

    async fn explain_tasks_on_workers(
        &self,
        worker_addrs: &[String],
        encoded_tasks: Vec<Vec<u8>>,
    ) -> Result<Vec<String>, AnalysisError> {
        let expected = encoded_tasks.len();
        let mut last_error = None;
        for addr in worker_addrs {
            let mut client = match self.worker_pool.get_or_connect(addr).await {
                Ok(client) => client,
                Err(err) => {
                    warn!(worker = %addr, error = %err, "Failed to connect to worker for EXPLAIN, trying next");
                    last_error = Some(err.to_string());
                    continue;
                }
            };
            match client.explain_tasks(encoded_tasks.clone()).await {
                Ok(plans) if plans.len() == expected => return Ok(plans),
                Ok(plans) => {
                    warn!(
                        worker = %addr,
                        expected,
                        got = plans.len(),
                        "Worker returned mismatched EXPLAIN task count, trying next"
                    );
                    last_error = Some(format!(
                        "worker returned {} plans, expected {expected}",
                        plans.len()
                    ));
                }
                Err(ClientError::Rpc(status)) if status.code() == tonic::Code::InvalidArgument => {
                    return Err(AnalysisError::InvalidPlan(status.message().to_string()));
                }
                Err(err) => {
                    warn!(worker = %addr, error = %err, "Worker EXPLAIN RPC failed, trying next");
                    last_error = Some(err.to_string());
                }
            }
        }
        Err(AnalysisError::WorkerRpc(format!(
            "failed to format physical plan on live workers: {}",
            last_error.unwrap_or_else(|| "no live workers succeeded".into())
        )))
    }
}

fn live_worker_endpoints(cluster: &Registry) -> Vec<String> {
    let mut workers: Vec<_> = cluster
        .workers
        .iter()
        .filter(|entry| entry.status == WorkerStatus::Live)
        .map(|entry| {
            (
                *entry.key(),
                worker_advertise_endpoint(&entry.advertise_addr),
            )
        })
        .collect();
    workers.sort_by_key(|(id, _)| *id);
    workers.into_iter().map(|(_, addr)| addr).collect()
}

fn representative_task(stage_id: u32, kind: PhysicalTaskKind) -> PhysicalTaskPlan {
    PhysicalTaskPlan {
        job_id: EXPLAIN_JOB_ID.to_string(),
        stage_id,
        task_id: stage_task_id(EXPLAIN_JOB_ID, stage_id, 0),
        kind,
    }
}

fn format_plan(
    plan: &LogicalPlan,
    explained: &ExplainedJob,
    physical_trees: &[String],
) -> Result<String, AnalysisError> {
    let mut lines = vec![
        "Logical plan".to_string(),
        plan.to_string(),
        String::new(),
        "Distributed plan".to_string(),
    ];
    if is_parquet_source(plan) {
        lines.push(format!(
            "Parquet row groups: total={}, pruned={}, selected={}",
            explained.total_row_groups,
            explained.pruned_row_groups,
            explained
                .total_row_groups
                .saturating_sub(explained.pruned_row_groups)
        ));
    }
    let mut trees = physical_trees.iter();
    for stage in &explained.stages {
        let Some(physical) = &stage.representative else {
            lines.push(format!("Stage {} EmptyScan (partitions=0)", stage.stage_id));
            continue;
        };
        let tree = trees.next().ok_or_else(|| {
            AnalysisError::WorkerRpc("missing worker physical plan output".into())
        })?;
        lines.push(format!(
            "Stage {} {:?} (partitions={})",
            stage.stage_id, stage.kind, stage.partition_count
        ));
        for upstream in &stage.depends_on {
            lines.push(format!("  ShuffleRead from stage {upstream}"));
        }
        lines.extend(tree.lines().map(|line| format!("  {line}")));
        match &physical.kind {
            PhysicalTaskKind::PartialAggregate {
                group_exprs,
                shuffle,
                ..
            } if !group_exprs.is_empty() => {
                lines.push(format!(
                    "  ShuffleWrite hash({}), partitions={}",
                    explain::keys(group_exprs),
                    shuffle.partition_count
                ));
            }
            PhysicalTaskKind::PartialAggregate { shuffle, .. }
            | PhysicalTaskKind::PartialLimit { shuffle, .. }
            | PhysicalTaskKind::FinalAggregateLimit { shuffle, .. } => {
                lines.push(format!(
                    "  ShuffleWrite gather, partitions={}",
                    shuffle.partition_count
                ));
            }
            PhysicalTaskKind::ScanWrite { .. }
            | PhysicalTaskKind::FinalAggregate { .. }
            | PhysicalTaskKind::MergeLimit { .. } => {}
        }
    }
    Ok(lines.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analysis::tests::{fixture_with_file, job_plan};
    use quark_plan::{LogicalPlan, Sink, col, count};

    #[tokio::test]
    async fn explain_planning_never_publishes_or_reserves_a_job() {
        let (fs, blocks, cluster, path) = fixture_with_file(3).await;
        let manager = AnalysisJobManager::new();
        let plan = JobPlan {
            sink: Sink::Discard,
            ..job_plan(LogicalPlan::Aggregate {
                input: Box::new(LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile { path }),
                }),
                group_exprs: vec![col("line")],
                aggr_exprs: vec![count().alias("n")],
            })
        };
        let before = manager.worker_loads.lock().unwrap().clone();
        let explained = manager
            .plan_explain_stages(&plan, &fs, &blocks, &cluster)
            .await
            .unwrap();
        assert_eq!(explained.stages.len(), 2);
        assert_eq!(explained.stages[0].kind, TaskKind::PartialAggregate);
        assert_eq!(explained.stages[0].partition_count, 3);
        assert!(explained.stages[0].representative.is_some());
        assert_eq!(explained.stages[1].kind, TaskKind::FinalAggregate);
        assert_eq!(explained.stages[1].partition_count, 4);
        assert_eq!(explained.stages[1].depends_on, vec![0]);

        let text = format_plan(
            &plan.input,
            &explained,
            &["<partial>".into(), "<final>".into()],
        )
        .unwrap();
        assert!(
            text.contains("Stage 0 PartialAggregate (partitions=3)"),
            "{text}"
        );
        assert!(
            text.contains("Stage 1 FinalAggregate (partitions=4)"),
            "{text}"
        );
        assert!(text.contains("ShuffleWrite hash(line)"), "{text}");
        assert!(text.contains("ShuffleRead from stage 0"), "{text}");

        assert_eq!(*manager.worker_loads.lock().unwrap(), before);
        assert!(manager.jobs.is_empty());
        assert!(manager.tasks.is_empty());
        assert!(manager.pending_messages.is_empty());
        assert!(manager.active_job_spans.is_empty());
        assert!(fs.stat("/_quark").await.is_err());
        assert!(fs.stat("/out").await.is_err());
    }

    #[tokio::test]
    async fn explain_returns_unavailable_with_zero_live_workers() {
        let (fs, blocks, _cluster, path) = fixture_with_file(2).await;
        let empty_cluster = Registry::new();
        let manager = AnalysisJobManager::new();
        let plan = JobPlan {
            sink: Sink::Discard,
            ..job_plan(LogicalPlan::Lines {
                input: Box::new(LogicalPlan::TextFile { path }),
            })
        };
        let err = manager
            .explain_job(&plan, &fs, &blocks, &empty_cluster)
            .await
            .unwrap_err();
        assert!(
            matches!(err, AnalysisError::NoAvailableStageWorker),
            "unexpected error: {err:?}"
        );
    }
}
