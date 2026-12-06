use super::tests::{empty_task_result, fixture_with_file, job_plan, partial_result};
use super::*;
use crate::cluster::WorkerStatus;
use quark_plan::LogicalPlan;

fn add_worker(cluster: &Registry, status: WorkerStatus) -> WorkerId {
    let (id, _) = cluster.insert_worker("127.0.0.1:50052".into());
    let id = WorkerId(id);
    cluster.workers.get_mut(&id).unwrap().status = status;
    id
}

fn replicate_all(blocks: &BlockManager, workers: &[WorkerId]) {
    for mut block in blocks.blocks.iter_mut() {
        block.locations = workers.to_vec();
    }
}

fn scan_plan(path: &str) -> JobPlan {
    job_plan(LogicalPlan::Lines {
        input: Box::new(LogicalPlan::TextFile { path: path.into() }),
    })
}

fn aggregate_plan(path: &str) -> JobPlan {
    job_plan(LogicalPlan::Aggregate {
        input: Box::new(scan_plan(path).input),
        group_exprs: vec![],
        aggr_exprs: vec![quark_plan::count().alias("count")],
    })
}

fn loads(manager: &AnalysisJobManager) -> HashMap<WorkerId, usize> {
    let loads = manager.worker_loads.lock().unwrap().clone();
    let mut expected = HashMap::new();
    for task in manager.tasks.iter() {
        if !matches!(
            task.status,
            proto::AnalysisTaskStatus::Succeeded | proto::AnalysisTaskStatus::Failed
        ) && let Some(worker) = task.assigned_worker
        {
            *expected.entry(worker).or_default() += 1;
        }
    }
    assert_eq!(
        loads, expected,
        "reservations must match nonterminal assignments"
    );
    loads
}

#[tokio::test]
async fn replicated_scans_balance_across_jobs_and_release_on_completion() {
    let (fs, blocks, cluster, path) = fixture_with_file(7).await;
    let workers = [
        WorkerId(0),
        add_worker(&cluster, WorkerStatus::Live),
        add_worker(&cluster, WorkerStatus::Live),
    ];
    // Reverse the list to verify deterministic ties, not replica order.
    replicate_all(&blocks, &[workers[2], workers[1], workers[0]]);
    let manager = AnalysisJobManager::new();
    let first = manager
        .submit_job(vec![], scan_plan(&path), &fs, &blocks, &cluster)
        .await;
    assert_eq!(
        loads(&manager),
        HashMap::from([(workers[0], 3), (workers[1], 2), (workers[2], 2)])
    );
    let second = manager
        .submit_job(vec![], scan_plan(&path), &fs, &blocks, &cluster)
        .await;
    assert_eq!(
        manager
            .tasks
            .get(&second.task_ids[0])
            .unwrap()
            .assigned_worker,
        Some(workers[1])
    );
    assert_eq!(
        loads(&manager),
        HashMap::from([(workers[0], 5), (workers[1], 5), (workers[2], 4)])
    );

    // Free worker 0's first-job assignments. The next job should immediately
    // reuse that capacity, even while the other jobs still have pending tasks.
    for id in &first.task_ids {
        if manager.tasks.get(id).unwrap().assigned_worker == Some(workers[0]) {
            manager
                .handle_task_result(empty_task_result(id.clone()))
                .await;
        }
    }
    assert_eq!(loads(&manager).get(&workers[0]), Some(&2));
    let third = manager
        .submit_job(vec![], scan_plan(&path), &fs, &blocks, &cluster)
        .await;
    assert_eq!(
        manager
            .tasks
            .get(&third.task_ids[0])
            .unwrap()
            .assigned_worker,
        Some(workers[0])
    );
    for id in first
        .task_ids
        .iter()
        .chain(&second.task_ids)
        .chain(&third.task_ids)
    {
        // Duplicate success and late failure must not release another task's
        // reservation or underflow the count.
        for _ in 0..2 {
            manager
                .handle_task_result(empty_task_result(id.clone()))
                .await;
        }
        manager
            .handle_task_status(proto::TaskStatusUpdate {
                task_id: id.clone(),
                status: proto::task_status_update::Status::Failed as i32,
                error: Some("late failure".into()),
            })
            .await;
        loads(&manager);
    }
    assert!(loads(&manager).is_empty());
}

#[tokio::test]
async fn scans_preserve_locality_and_skip_nonlive_replicas() {
    let (fs, blocks, cluster, path) = fixture_with_file(5).await;
    let stale = add_worker(&cluster, WorkerStatus::Stale);
    let dead = add_worker(&cluster, WorkerStatus::Dead);
    let nonreplica = add_worker(&cluster, WorkerStatus::Live);
    replicate_all(&blocks, &[stale, dead, WorkerId(0), WorkerId(999)]);
    let manager = AnalysisJobManager::new();
    let state = manager
        .submit_job(vec![], scan_plan(&path), &fs, &blocks, &cluster)
        .await;
    assert_ne!(state.status, proto::AnalysisJobStatus::Failed);
    assert_eq!(loads(&manager), HashMap::from([(WorkerId(0), 5)]));
    assert!(!loads(&manager).contains_key(&nonreplica));
}

#[tokio::test]
async fn grouped_partials_and_reducers_balance_on_fully_replicated_workers() {
    let (fs, blocks, cluster, path) = fixture_with_file(9).await;
    let workers = [
        WorkerId(0),
        add_worker(&cluster, WorkerStatus::Live),
        add_worker(&cluster, WorkerStatus::Live),
    ];
    replicate_all(&blocks, &workers);
    let manager = AnalysisJobManager::new();
    let mut plan = aggregate_plan(&path);
    let LogicalPlan::Aggregate { group_exprs, .. } = &mut plan.input else {
        unreachable!()
    };
    *group_exprs = vec![quark_plan::col("line")];
    let state = manager
        .submit_job(vec![], plan, &fs, &blocks, &cluster)
        .await;
    let mut partials = HashMap::new();
    let mut finals = HashMap::new();
    for id in &state.task_ids {
        let task = manager.tasks.get(id).unwrap();
        let counts = if task.kind == TaskKind::PartialAggregate {
            &mut partials
        } else {
            &mut finals
        };
        *counts.entry(task.assigned_worker.unwrap()).or_default() += 1;
    }
    assert_eq!(
        partials,
        HashMap::from([(workers[0], 3), (workers[1], 3), (workers[2], 3)])
    );
    assert_eq!(
        finals,
        HashMap::from([(workers[0], 2), (workers[1], 1), (workers[2], 1)])
    );
    assert_eq!(
        loads(&manager),
        HashMap::from([(workers[0], 5), (workers[1], 4), (workers[2], 4)])
    );
}

#[tokio::test]
async fn more_than_256_outstanding_tasks_do_not_overflow() {
    let (fs, blocks, cluster, path) = fixture_with_file(300).await;
    let manager = AnalysisJobManager::new();
    let state = manager
        .submit_job(vec![], scan_plan(&path), &fs, &blocks, &cluster)
        .await;
    assert_eq!(loads(&manager), HashMap::from([(WorkerId(0), 300)]));
    manager
        .handle_task_status(proto::TaskStatusUpdate {
            task_id: state.task_ids[0].clone(),
            status: proto::task_status_update::Status::Failed as i32,
            error: None,
        })
        .await;
    assert!(loads(&manager).is_empty());
}

#[tokio::test]
async fn failed_planning_rolls_back_only_its_own_reservations() {
    let (fs, blocks, cluster, path) = fixture_with_file(3).await;
    let manager = AnalysisJobManager::new();
    manager
        .submit_job(vec![], scan_plan(&path), &fs, &blocks, &cluster)
        .await;
    let before = loads(&manager);
    // The last block fails after the planner has already reserved two tasks.
    let inode = fs
        .get_inode_by_id(fs.stat(&path).await.unwrap().id)
        .await
        .unwrap();
    let crate::storage::inode::INodeKind::File {
        blocks: source_blocks,
        ..
    } = inode.kind
    else {
        panic!("expected file")
    };
    blocks
        .blocks
        .get_mut(source_blocks.last().unwrap())
        .unwrap()
        .locations
        .clear();
    let failed = manager
        .submit_job(vec![], scan_plan(&path), &fs, &blocks, &cluster)
        .await;
    assert_eq!(failed.status, proto::AnalysisJobStatus::Failed);
    assert!(failed.task_ids.is_empty());
    assert_eq!(loads(&manager), before);
}

#[tokio::test]
async fn waiting_reducers_use_cross_job_load_and_failure_releases_reservations() {
    let (fs, blocks, cluster, path) = fixture_with_file(3).await;
    let manager = AnalysisJobManager::new();
    let scan = manager
        .submit_job(vec![], scan_plan(&path), &fs, &blocks, &cluster)
        .await;
    let worker1 = add_worker(&cluster, WorkerStatus::Live);
    let worker2 = add_worker(&cluster, WorkerStatus::Live);
    // Scans must stay on worker 0, but reducers can use the idle workers.
    let first = manager
        .submit_job(vec![], aggregate_plan(&path), &fs, &blocks, &cluster)
        .await;
    let second = manager
        .submit_job(vec![], aggregate_plan(&path), &fs, &blocks, &cluster)
        .await;
    assert_eq!(
        manager
            .tasks
            .get(&first.stages[1].task_ids[0])
            .unwrap()
            .assigned_worker,
        Some(worker1)
    );
    assert_eq!(
        manager
            .tasks
            .get(&second.stages[1].task_ids[0])
            .unwrap()
            .assigned_worker,
        Some(worker2)
    );
    assert_eq!(
        loads(&manager),
        HashMap::from([(WorkerId(0), 9), (worker1, 1), (worker2, 1)])
    );
    for id in &first.stages[0].task_ids {
        let command = manager.tasks.get(id).unwrap().command.clone();
        manager
            .handle_task_result(partial_result(&command, &[0]))
            .await;
    }
    assert_eq!(
        loads(&manager),
        HashMap::from([(WorkerId(0), 6), (worker1, 1), (worker2, 1)])
    );
    manager
        .handle_task_result(empty_task_result(first.stages[1].task_ids[0].clone()))
        .await;
    assert_eq!(
        loads(&manager),
        HashMap::from([(WorkerId(0), 6), (worker2, 1)])
    );

    // Failure releases both queued scans and the unqueued reducer. Repeated
    // failure and stale success must leave the unrelated scan job untouched.
    for _ in 0..2 {
        manager
            .handle_task_status(proto::TaskStatusUpdate {
                task_id: second.stages[0].task_ids[0].clone(),
                status: proto::task_status_update::Status::Failed as i32,
                error: Some("failed".into()),
            })
            .await;
    }
    for id in &second.task_ids {
        manager
            .handle_task_result(empty_task_result(id.clone()))
            .await;
    }
    assert_eq!(loads(&manager), HashMap::from([(WorkerId(0), 3)]));
    assert_eq!(
        manager.get_job(&second.job_id).unwrap().status,
        proto::AnalysisJobStatus::Failed
    );
    for id in scan.task_ids {
        manager.handle_task_result(empty_task_result(id)).await;
    }
    assert!(loads(&manager).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_jobs_reserve_balanced_assignments() {
    let (fs, blocks, cluster, path) = fixture_with_file(1).await;
    let workers = [
        WorkerId(0),
        add_worker(&cluster, WorkerStatus::Live),
        add_worker(&cluster, WorkerStatus::Live),
    ];
    replicate_all(&blocks, &workers);
    let fixture = Arc::new((fs, blocks, cluster, path));
    let manager = Arc::new(AnalysisJobManager::new());
    let barrier = Arc::new(tokio::sync::Barrier::new(60));
    let mut submissions = tokio::task::JoinSet::new();
    for _ in 0..60 {
        let fixture = fixture.clone();
        let manager = manager.clone();
        let barrier = barrier.clone();
        submissions.spawn(async move {
            barrier.wait().await;
            let (fs, blocks, cluster, path) = &*fixture;
            manager
                .submit_job(vec![], scan_plan(path), fs, blocks, cluster)
                .await
        });
    }
    while let Some(state) = submissions.join_next().await {
        assert_ne!(state.unwrap().status, proto::AnalysisJobStatus::Failed);
    }
    assert_eq!(
        loads(&manager),
        HashMap::from([(workers[0], 20), (workers[1], 20), (workers[2], 20)])
    );
    // Race terminal reports for every task to exercise exactly-once release.
    let ids: Vec<_> = manager
        .tasks
        .iter()
        .map(|task| task.task_id.clone())
        .collect();
    let mut reports = tokio::task::JoinSet::new();
    for id in ids {
        for fail in [true, false, false] {
            let manager = manager.clone();
            let id = id.clone();
            reports.spawn(async move {
                if fail {
                    manager
                        .handle_task_status(proto::TaskStatusUpdate {
                            task_id: id,
                            status: proto::task_status_update::Status::Failed as i32,
                            error: None,
                        })
                        .await;
                } else {
                    manager.handle_task_result(empty_task_result(id)).await;
                }
            });
        }
    }
    while let Some(result) = reports.join_next().await {
        result.unwrap();
    }
    assert!(loads(&manager).is_empty());
}

#[tokio::test]
async fn reconnect_does_not_duplicate_or_release_reservations() {
    let (fs, blocks, cluster, path) = fixture_with_file(2).await;
    let manager = AnalysisJobManager::new();
    let state = manager
        .submit_job(vec![], scan_plan(&path), &fs, &blocks, &cluster)
        .await;
    let (sender, receiver) = mpsc::channel(4);
    drop(receiver);
    manager.register_worker_stream(WorkerId(0), sender).await;
    assert_eq!(manager.pending_messages(WorkerId(0)).len(), 2);
    assert_eq!(loads(&manager), HashMap::from([(WorkerId(0), 2)]));
    let (sender, mut receiver) = mpsc::channel(4);
    manager.register_worker_stream(WorkerId(0), sender).await;
    for _ in 0..2 {
        receiver.recv().await.unwrap().unwrap();
    }
    assert_eq!(loads(&manager), HashMap::from([(WorkerId(0), 2)]));
    for id in state.task_ids {
        manager.handle_task_result(empty_task_result(id)).await;
    }
    assert!(loads(&manager).is_empty());
}
