use std::collections::BTreeMap;
use std::io::{self, Write};

use quark_core::proto::{AnalysisTaskSummary, QueryMetrics, TaskMetrics};
use quark_sql::SqlQueryResult;

pub(super) fn write(out: &mut impl Write, result: &SqlQueryResult) -> io::Result<()> {
    let Some(metrics) = &result.metrics else {
        return Ok(());
    };
    write_metrics(out, metrics, &result.tasks)
}

fn write_metrics(
    out: &mut impl Write,
    metrics: &QueryMetrics,
    tasks: &[AnalysisTaskSummary],
) -> io::Result<()> {
    let totals = metrics.totals.unwrap_or_default();

    let mut header = vec![
        format!("elapsed={}", fmt_duration_us(metrics.elapsed_us)),
        format!("exec={}", fmt_duration_us(totals.execution_time_us)),
        format!("cpu={}", fmt_duration_us(totals.compute_time_us)),
    ];
    if totals.queue_time_us > 0 {
        header.push(format!("queue={}", fmt_duration_us(totals.queue_time_us)));
    }
    header.push(format!("tasks={}", tasks.len()));
    if metrics.retries > 0 {
        header.push(format!("retries={}", metrics.retries));
    }
    if metrics.total_row_groups > 0 {
        let selected = metrics
            .total_row_groups
            .saturating_sub(metrics.pruned_row_groups);
        header.push(format!(
            "row_groups={selected}/{} ({} pruned)",
            metrics.total_row_groups, metrics.pruned_row_groups
        ));
    }
    writeln!(out, "Metrics: {}", header.join(" · "))?;

    writeln!(
        out,
        "  rows: scan={} · output={}",
        fmt_count(totals.scan_rows),
        fmt_count(totals.output_rows)
    )?;

    if totals.local_bytes_read > 0 || totals.remote_bytes_read > 0 {
        writeln!(
            out,
            "  read: {} local · {} remote",
            fmt_bytes(totals.local_bytes_read),
            fmt_bytes(totals.remote_bytes_read)
        )?;
    }

    if totals.shuffle_bytes_written > 0
        || totals.shuffle_bytes_read > 0
        || totals.shuffle_rows_written > 0
        || totals.shuffle_rows_read > 0
    {
        writeln!(
            out,
            "  shuffle: wrote {} ({} rows) · read {} ({} rows)",
            fmt_bytes(totals.shuffle_bytes_written),
            fmt_count(totals.shuffle_rows_written),
            fmt_bytes(totals.shuffle_bytes_read),
            fmt_count(totals.shuffle_rows_read),
        )?;
    }

    if !tasks.is_empty() {
        let mut by_stage: BTreeMap<u32, StageRollup> = BTreeMap::new();
        for task in tasks {
            let entry = by_stage.entry(task.stage_id).or_default();
            entry.count += 1;
            if let Some(m) = task.metrics {
                entry.add(m);
            }
        }
        writeln!(out, "  stages:")?;
        for (stage_id, rollup) in by_stage {
            let task_label = if rollup.count == 1 { "task" } else { "tasks" };
            let mut parts = vec![
                format!("{} {task_label}", rollup.count),
                format!(
                    "exec={} (max {})",
                    fmt_duration_us(rollup.totals.execution_time_us),
                    fmt_duration_us(rollup.max_execution_time_us)
                ),
                format!("cpu={}", fmt_duration_us(rollup.totals.compute_time_us)),
            ];
            if rollup.totals.queue_time_us > 0 {
                parts.push(format!(
                    "queue={}",
                    fmt_duration_us(rollup.totals.queue_time_us)
                ));
            }
            if rollup.totals.scan_rows > 0 {
                parts.push(format!("scan={}", fmt_count(rollup.totals.scan_rows)));
            }
            if rollup.totals.output_rows > 0 {
                parts.push(format!("out={}", fmt_count(rollup.totals.output_rows)));
            }
            if rollup.totals.local_bytes_read > 0 || rollup.totals.remote_bytes_read > 0 {
                parts.push(format!(
                    "read={} local, {} remote",
                    fmt_bytes(rollup.totals.local_bytes_read),
                    fmt_bytes(rollup.totals.remote_bytes_read)
                ));
            }
            if rollup.totals.shuffle_bytes_read > 0 || rollup.totals.shuffle_rows_read > 0 {
                parts.push(format!(
                    "shuffle_r={} ({} rows)",
                    fmt_bytes(rollup.totals.shuffle_bytes_read),
                    fmt_count(rollup.totals.shuffle_rows_read)
                ));
            }
            if rollup.totals.shuffle_bytes_written > 0 || rollup.totals.shuffle_rows_written > 0 {
                parts.push(format!(
                    "shuffle_w={} ({} rows)",
                    fmt_bytes(rollup.totals.shuffle_bytes_written),
                    fmt_count(rollup.totals.shuffle_rows_written)
                ));
            }
            writeln!(out, "    stage {stage_id}: {}", parts.join(" · "))?;
        }
    }

    if !metrics.workers.is_empty() {
        writeln!(out, "  workers:")?;
        for worker in &metrics.workers {
            let t = worker.totals.unwrap_or_default();
            let task_label = if worker.completed_tasks == 1 {
                "task"
            } else {
                "tasks"
            };
            let mut parts = vec![
                format!("{} {task_label}", worker.completed_tasks),
                format!("exec={}", fmt_duration_us(t.execution_time_us)),
                format!("cpu={}", fmt_duration_us(t.compute_time_us)),
            ];
            if t.queue_time_us > 0 {
                parts.push(format!("queue={}", fmt_duration_us(t.queue_time_us)));
            }
            if t.scan_rows > 0 {
                parts.push(format!("scan={}", fmt_count(t.scan_rows)));
            }
            if t.local_bytes_read > 0 || t.remote_bytes_read > 0 {
                parts.push(format!(
                    "read={} local, {} remote",
                    fmt_bytes(t.local_bytes_read),
                    fmt_bytes(t.remote_bytes_read)
                ));
            }
            if t.shuffle_bytes_written > 0 || t.shuffle_bytes_read > 0 {
                parts.push(format!(
                    "shuffle={} w / {} r",
                    fmt_bytes(t.shuffle_bytes_written),
                    fmt_bytes(t.shuffle_bytes_read)
                ));
            }
            writeln!(
                out,
                "    worker {}: {}",
                worker.worker_id,
                parts.join(" · ")
            )?;
        }
    }

    Ok(())
}

#[derive(Default)]
struct StageRollup {
    count: usize,
    max_execution_time_us: u64,
    totals: TaskMetrics,
}

impl StageRollup {
    fn add(&mut self, m: TaskMetrics) {
        self.max_execution_time_us = self.max_execution_time_us.max(m.execution_time_us);
        self.totals.execution_time_us = self
            .totals
            .execution_time_us
            .saturating_add(m.execution_time_us);
        self.totals.compute_time_us = self
            .totals
            .compute_time_us
            .saturating_add(m.compute_time_us);
        self.totals.queue_time_us = self.totals.queue_time_us.saturating_add(m.queue_time_us);
        self.totals.scan_rows = self.totals.scan_rows.saturating_add(m.scan_rows);
        self.totals.output_rows = self.totals.output_rows.saturating_add(m.output_rows);
        self.totals.local_bytes_read = self
            .totals
            .local_bytes_read
            .saturating_add(m.local_bytes_read);
        self.totals.remote_bytes_read = self
            .totals
            .remote_bytes_read
            .saturating_add(m.remote_bytes_read);
        self.totals.shuffle_bytes_read = self
            .totals
            .shuffle_bytes_read
            .saturating_add(m.shuffle_bytes_read);
        self.totals.shuffle_bytes_written = self
            .totals
            .shuffle_bytes_written
            .saturating_add(m.shuffle_bytes_written);
        self.totals.shuffle_rows_read = self
            .totals
            .shuffle_rows_read
            .saturating_add(m.shuffle_rows_read);
        self.totals.shuffle_rows_written = self
            .totals
            .shuffle_rows_written
            .saturating_add(m.shuffle_rows_written);
    }
}

fn fmt_duration_us(us: u64) -> String {
    if us < 1_000 {
        format!("{us}us")
    } else if us < 1_000_000 {
        format!("{:.1}ms", us as f64 / 1_000.0)
    } else {
        format!("{:.2}s", us as f64 / 1_000_000.0)
    }
}

fn fmt_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if bytes < 1024 {
        format!("{bytes} B")
    } else if b < MIB {
        format!("{:.1} KiB", b / KIB)
    } else if b < GIB {
        format!("{:.1} MiB", b / MIB)
    } else {
        format!("{:.2} GiB", b / GIB)
    }
}

fn fmt_count(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (idx, ch) in digits.chars().rev().enumerate() {
        if idx > 0 && idx % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    out.chars().rev().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use quark_core::proto::{AnalysisTaskStatus, WorkerMetrics};

    #[test]
    fn formats_query_stage_and_worker_metrics() {
        let m0 = TaskMetrics {
            execution_time_us: 120_000,
            compute_time_us: 90_000,
            queue_time_us: 300_000,
            scan_rows: 1_234_567,
            output_rows: 42,
            local_bytes_read: 2 * 1024 * 1024,
            remote_bytes_read: 512 * 1024,
            shuffle_bytes_read: 0,
            shuffle_bytes_written: 4096,
            shuffle_rows_read: 0,
            shuffle_rows_written: 42,
        };
        let m1 = TaskMetrics {
            execution_time_us: 15_000,
            compute_time_us: 10_000,
            queue_time_us: 0,
            scan_rows: 0,
            output_rows: 10,
            local_bytes_read: 0,
            remote_bytes_read: 0,
            shuffle_bytes_read: 4096,
            shuffle_bytes_written: 0,
            shuffle_rows_read: 42,
            shuffle_rows_written: 0,
        };
        let metrics = QueryMetrics {
            elapsed_us: 200_000,
            total_row_groups: 4,
            pruned_row_groups: 3,
            retries: 1,
            totals: Some(TaskMetrics {
                execution_time_us: 135_000,
                compute_time_us: 100_000,
                queue_time_us: 300_000,
                scan_rows: 1_234_567,
                output_rows: 52,
                local_bytes_read: 2 * 1024 * 1024,
                remote_bytes_read: 512 * 1024,
                shuffle_bytes_read: 4096,
                shuffle_bytes_written: 4096,
                shuffle_rows_read: 42,
                shuffle_rows_written: 42,
            }),
            workers: vec![
                WorkerMetrics {
                    worker_id: 1,
                    completed_tasks: 1,
                    totals: Some(m0),
                },
                WorkerMetrics {
                    worker_id: 2,
                    completed_tasks: 1,
                    totals: Some(m1),
                },
            ],
        };
        let tasks = vec![
            AnalysisTaskSummary {
                task_id: "t0".into(),
                status: AnalysisTaskStatus::Succeeded as i32,
                assigned_worker_id: Some(1),
                error: None,
                result_size_bytes: 4096,
                stage_id: 0,
                attempts: 1,
                metrics: Some(m0),
            },
            AnalysisTaskSummary {
                task_id: "t1".into(),
                status: AnalysisTaskStatus::Succeeded as i32,
                assigned_worker_id: Some(2),
                error: None,
                result_size_bytes: 512,
                stage_id: 1,
                attempts: 2,
                metrics: Some(m1),
            },
        ];

        let mut out = Vec::new();
        write_metrics(&mut out, &metrics, &tasks).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(
            text.contains(
                "Metrics: elapsed=200.0ms · exec=135.0ms · cpu=100.0ms · queue=300.0ms · tasks=2 · retries=1 · row_groups=1/4 (3 pruned)"
            ),
            "{text}"
        );
        assert!(text.contains("rows: scan=1,234,567 · output=52"), "{text}");
        assert!(
            text.contains("read: 2.0 MiB local · 512.0 KiB remote"),
            "{text}"
        );
        assert!(
            text.contains("shuffle: wrote 4.0 KiB (42 rows) · read 4.0 KiB (42 rows)"),
            "{text}"
        );
        assert!(
            text.contains(
                "stage 0: 1 task · exec=120.0ms (max 120.0ms) · cpu=90.0ms · queue=300.0ms"
            ),
            "{text}"
        );
        assert!(
            text.contains("stage 1: 1 task · exec=15.0ms (max 15.0ms) · cpu=10.0ms"),
            "{text}"
        );
        assert!(
            text.contains("worker 1: 1 task · exec=120.0ms · cpu=90.0ms · queue=300.0ms"),
            "{text}"
        );
        assert!(
            text.contains("worker 2: 1 task · exec=15.0ms · cpu=10.0ms"),
            "{text}"
        );
    }
}
