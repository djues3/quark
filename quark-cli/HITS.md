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
`--queries 1,3,21` to select a subset; the default is all seven supported queries.
Unsupported query numbers fail argument parsing before contacting the cluster.

| Number | Query | Result fields |
| --- | --- | --- |
| 1 | Count all rows | `count` |
| 2 | Count where AdvEngineID != 0 | `count` |
| 3 | Sum AdvEngineID, count, average ResolutionWidth | `sum_adv_engine_id`, `count`, `avg_resolution_width` |
| 7 | Min/max EventDate | `min_event_date`, `max_event_date` |
| 20 | UserID = 435090932899640449 | `UserID` (duplicates preserved) |
| 21 | Count URLs containing case-sensitive `google` | `count` |
| 30 | 90 sums of ResolutionWidth + offsets 0 through 89 | `sum_resolution_width_plus_0` through `_89` |

Q4 is excluded: the current integer AVG sum can overflow for UserID values.
No sorting, distinct aggregation, datetime functions, or SQL parsing is added.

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
