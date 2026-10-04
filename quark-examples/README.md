# Examples

## NYC taxi client on an existing cluster

To use servers you already started (for example with the `cluster` launcher):

```sh
cargo run --release --jobs 8 -p quark-cli --bin nyc_taxi -- \
  upload --dataset datasets/yellow_tripdata_2015-01.csv --block-size-mib 64

# Use the remote CSV path printed by upload. Repeat without re-uploading:
cargo run --release --jobs 8 -p quark-cli --bin nyc_taxi -- \
  analyze --input '/taxi/<upload-uuid>/trips.csv' --cleanup --output summary.jsonl
```

`upload` supports `--rows 20000` and stores input under a fresh `/taxi/<uuid>`
directory. `analyze` reads that remote input (no local CSV required), puts its
results in a separate fresh directory, and supports `--output summary.jsonl`.
Existing local output files are never overwritten.

`analyze --cleanup` removes only that successful run's result directory and its
`/_quark/analysis/<job-id>` shuffle artifacts, after printing/saving results.
The input is preserved for repeat analyses. Failed jobs and interrupted polling
retain data for diagnostics; a submitted job can continue after the client exits.
When finished with the dataset, remove its exact upload directory explicitly:

```sh
cargo run --release -p quark-cli --bin quark-cli -- \
  fs delete --recursive '/taxi/<upload-uuid>'
```

The commands do not start/stop servers. `--coordinator 'http://[::1]:50000'`
(the default) and `--timeout-secs` apply to both subcommands. Replication and
compute threads are configured on the servers. Only the optional local sampled
CSV is removed when the upload client exits normally.

## NYC taxi: separate server processes

From the workspace root (requires `protoc`):

```sh
cargo build --release --jobs 8 -p quark-coordinator -p quark-worker
cargo run --release --jobs 8 -p quark-examples --example nyc_taxi -- --rows 20000
```

Remove `--rows 20000` to upload and analyze the full CSV. The default input is
`datasets/yellow_tripdata_2026-05.csv` (about 408 MiB). You can select the older
local files too:

```sh
cargo run --release --jobs 8 -p quark-examples --example nyc_taxi -- \
  --dataset datasets/yellow_tripdata_2016-01.csv \
  --workers 3 --replicas 1 --output taxi-summary.jsonl
```

The example:

1. Starts a coordinator and three worker **OS processes** on loopback ports and
   waits for their RPC endpoints. It uses the real server binaries, not the
   in-process test harness.
2. Streams the CSV upload through `BlockWriter` in 8 MiB blocks and waits for
   finalized block sizes before submitting analysis.
3. Groups trips by `payment_type`, computing counts, total/average distance,
   average fare, total tips, and total amount. All rows are included, including
   refunds and negative amounts. Payment codes are printed as recorded; their
   meanings can differ between dataset vintages.
4. Prints task progress and results, optionally saving the small result as local
   JSONL with `--output`. An existing output file is never overwritten.
5. Stops and reaps the servers, then removes their data, WAL, logs, and any sampled
   CSV. The original dataset and the optional local result file are preserved.

Cleanup also runs on errors, timeout, Ctrl-C, and SIGTERM. SIGKILL or machine
failure cannot run cleanup; the unique `quark-nyc-*` storage path is printed at
startup so it can be removed manually. Child log tails are printed on failure
before their temporary files are deleted.

Replication defaults to **one** to avoid tripling local storage even during the
run. Use `--replicas 3 --workers 3` to exercise replicated uploads. Each worker
defaults to two compute threads; adjust with `--compute-threads`. Use
`--storage-parent /path/to/scratch` to choose the filesystem for temporary data,
and `--timeout-secs` to change the one-hour overall deadline.

Server binaries must match the example's build profile. For debug runs, omit
`--release` from both commands. `--bin-dir` can select prebuilt server binaries
elsewhere. Run with `--help` for all options. CSV inputs require a header and no
embedded newlines; the local `.zip` and `.parquet` files are not read directly.

## Other examples

- `analysis_pipeline`: small CSV jobs using the in-process test harness.
- `csv_quote_speculation`: standalone exploration of CSV quote-state framing.
