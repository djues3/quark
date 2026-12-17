# Hits pseudo-benchmark

The `hits` binary is a client of an **already running** Quark cluster. It does
not start servers. Build/run in release mode for measurements.

```sh
cargo run --release -p quark-cli --bin hits -- upload --dataset datasets/hits.csv
cargo run --release -p quark-cli --bin hits -- analyze --input /hits/<upload-id>/hits.csv --warmups 1 --repetitions 3 --output measurements.jsonl --cleanup
```

Use `--coordinator URL` (or `QUARK_COORDINATOR`) for a remote cluster.
Upload accepts `--rows N` for a prefix sample and `--block-size-mib N` (default
8). Analysis needs only the remote path, not the local dataset. Without
`--cleanup`, results and shuffle artifacts are retained. Cleanup only runs
after the whole suite succeeds and never deletes the uploaded input. A timeout
does not cancel the submitted job.

`--rows N` never creates a truncated intermediate file. It scans the original
file with a fixed-size buffer to find the byte offset after row N (or EOF),
rewinds it, and uploads only that byte prefix directly. The uploader needs the
exact size before allocating blocks, so the prefix is read twice. Memory does
not grow with the selected row count or line length. An unterminated final line
counts as a row; CRLF bytes are preserved. Do not modify the source during upload.

Uploads show a progress bar on stderr with bytes read, throughput, and ETA
(the same display as `quark-cli put`). Progress tracks input consumption, not
per-block acknowledgements, so 100% may precede final upload completion. The
completion summary reports elapsed upload time and average MiB/s, excluding
the subsequent wait for worker block-size reports. The interactive bar is
hidden when stderr is not a terminal; the final summary is still printed.

The shared BlockWriter renews the write lease every 20 seconds during uploads
(including stalled reads and slow block RPCs). Renewal RPCs time out after five
seconds; renewal failure aborts the upload. The coordinator lease lifetime is
60 seconds again. Rebuild/restart the coordinator and workers along with the
client when deploying the renewal RPC.

## Queries

Numbers are **one-based**, in the original 43-query ClickBench order. Use
`--queries 1,3,21` to select a subset; the default is all 34 supported queries
(or all 11 pruned-supported queries with `--pruned`). Unsupported query numbers
fail argument parsing before contacting the cluster.

Supported (34 of 43):
- Pruned-compatible (11): `1, 2, 3, 4, 7, 16, 20, 21, 30, 34, 35`
- Full-width additions (23): `13, 15, 17, 18, 19, 22, 24, 25, 26, 27, 28, 29, 31, 32, 33, 36, 37, 38, 39, 40, 41, 42, 43`

Unsupported (9 of 43):
- `8` (unbounded `ORDER BY` without `LIMIT`)
- `5, 6, 9, 10, 11, 12, 14, 23` (`COUNT(DISTINCT ...)`)

## Input representation

Supply comma-delimited, **headerless, 105-column CSV**, in ClickBench's DuckDB
CREATE TABLE order. Embedded physical newlines in fields are unsupported.
The explicit schema is in `src/bin/hits/schema.rs`: all integers become Int64,
including SMALLINT/INTEGER; dates/timestamps become Utf8. Q7 requires canonical
`YYYY-MM-DD` dates, whose lexicographic order matches chronological order.

Quark's CSV decoder interprets empty fields as null, even quoted empty strings.
All ordinary string fields are therefore nullable (including UserAgentMinor
and HitColor, unlike the DDL). For these seven queries, that does not change
results: strings are only used in URL substring filtering, where empty and
null both fail the predicate. Date/timestamp fields remain non-nullable.
FlashMinor2 is text, not the double type an automatic CSV sniffer may infer.
Compare against the explicit DuckDB schema, not inferred column types.

### Pruned input

Use `analyze --pruned` for a **headerless, five-column CSV** containing, in order:
`EventDate`, `UserID`, `URL`, `ResolutionWidth`, `AdvEngineID`. Types and
nullability are identical to the corresponding fields in the full schema.
Only the source schema changes; queries, timings, repetitions, and cleanup
behave exactly as for the full input. Upload is schema-independent and needs
no additional option.

```sh
cargo run --release -p quark-cli --bin hits -- upload --dataset /mnt/storage/clickbench/hits-pruned.csv --block-size-mib 32
cargo run --release -p quark-cli --bin hits -- analyze --input /hits/<upload-id>/hits.csv --pruned --warmups 1 --repetitions 3
```

Do not use `--pruned` with the original 105-column file, or omit it when
analyzing the five-column file.

## Measurements

Each measured run prints `Measurement: <JSON>` and optionally writes that JSON
as one line to `--output` (created exclusively; existing files are not replaced).
Records include query/run/job IDs, input/output paths, coordinator, polling
interval, result rows, and two timings:

- `query_seconds`: serialization/submission through observed job success,
  including scheduling, execution, shuffle, and remote result writes.
- `download_seconds`: result listing/download and JSON parsing, separate from
  execution timing. Printing, local persistence, and cleanup are excluded.

Plan construction, output-directory creation, input upload, and cluster startup
are outside the query timer. Completion is polled every `--poll-ms` milliseconds
(default 25); observation delay and polling RPC latency affect short queries.
Warmups run before measured repetitions **for each query**, are downloaded to
check readable output, and are not included in measurement JSONL. This runner
does not flush caches or verify results against another engine; use the emitted
results for that comparison. Floating-point averages need tolerance.

### Query metrics

Each measured JSONL record includes the coordinator's `metrics` object.
The same summary is available on `GetAnalysisJobResponse` and
`SqlQueryResult`, alongside individual task reports.

- `elapsed_us` measures coordinator wall time from submission through planning
  and the terminal transition. Later polls return the same value.
- `total_row_groups` and `pruned_row_groups` count Parquet row groups before
  and eliminated by zone-map pruning. Both are zero for other formats.
- `totals` sums accepted successful task reports. Each entry in `workers`
  carries a worker ID, completed task count and the same counters for that
  worker. Failed or cancelled work contributes no counters.
- `retries` counts task dispatch attempts beyond the first. The current
  scheduler fails lost tasks. Stream reconnections and replayed results do
  not create new attempts.

Task counters have the following meanings.

- `execution_time_us` measures active task time (input, computation and upload),
  excluding worker permit queue waits. Concurrent tasks overlap, so the sum can
  exceed elapsed time.
- `compute_time_us` measures blocking CPU work (operator execution and Parquet
  row-filter evaluation), excluding I/O and permit waits.
- `queue_time_us` measures time spent queued waiting for worker I/O or compute
  permits.
- `scan_rows` counts rows in surviving Parquet row groups before pushed
  filters, including metadata-only counts. For text and structured scans it
  counts rows in source batches consumed by the execution tree.
- `output_rows` includes intermediate artifacts. Use `result_rows` for the
  final query cardinality.
- `local_bytes_read` and `remote_bytes_read` count scan bytes delivered by
  the worker's local store and the QuarkFS client respectively. They include
  framing and worker metadata reads on cache misses. Coordinator planning
  reads, shuffle, output replication and protocol overhead are excluded.
- `shuffle_bytes_read`, `shuffle_bytes_written`, `shuffle_rows_read` and
  `shuffle_rows_written` count logical Arrow IPC transfers, both inline and
  persisted. They do not measure network traffic.
