# pyquark

Build from this directory with Rust, Python 3.10+ and `protoc` on PATH.

```sh
uv venv
source .venv/bin/activate
uv pip install maturin pytest pyarrow
maturin develop --locked
python -m pytest -q
```

PyArrow is only used to generate the integration test fixture. To include the
live test, start a cluster from the repository root in another terminal. Use a
fresh directory because the cluster launcher clears its data directory.

```sh
cargo run -p quark-cli --bin cluster -- --workers 2 --temp-dir "$(mktemp -d)"
```

Once both workers have connected, run from this directory with the venv active.

```sh
QUARK_TEST_COORDINATOR='http://[::1]:50000' python -m pytest -q
```

## Example

```python
import pyquark

con = pyquark.connect()
con.upload("~/.data/hits.parquet", "/hits/hits.parquet")
con.download("/tmp/hits.parquet", "/hits/hits.parquet")
columns = con.register("hits", "qfs:///hits/hits.parquet")
print(con.execute("SELECT COUNT(*) FROM hits")[0])
```

Local paths accept strings and `os.PathLike` objects such as `pathlib.Path`.
Uploads create missing parent directories. For explicit directory creation,
use `con.mkdir("/tmp/demo", parents=True)` if the parent might be missing.
File sizes in `list` and `stat` reflect worker reports and may briefly read
zero after an upload.

Connections share one Tokio runtime and each has its own catalog. Schema tuples contain the column name,
Quark type name and nullable flag. SQL calls on one connection run serially
and materialize all rows as Python dictionaries.

## Differential tests

Use a standard CPython venv for DuckDB if your free-threaded interpreter
has no compatible wheel. With the local cluster running, execute the
following from this directory in the activated venv.

```sh
uv pip install maturin pytest pyarrow 'duckdb>=1.2'
maturin develop --locked
QUARK_TEST_COORDINATOR='http://[::1]:50000' python -m pytest -q tests/test_differential.py
```

The suite generates a small Parquet file for each layout and compares
DuckDB's local queries with Quark's results on an uploaded copy. It includes
selected ClickBench queries from the repository's `queries.sql`. No external
dataset is needed. The live cases skip when DuckDB or the coordinator address
is missing. To investigate a mismatch, use pytest's `-k` with the query and
layout, for example `-k 'Q13 and multi-block'`.

For unordered results the comparison preserves duplicate counts. Use a
deterministic order for floating-point aggregates and for queries with a
limit. Floating-point comparisons use relative tolerance 1e-9 and absolute
tolerance 1e-12.

## Inspect a query plan

```python
sql = "SELECT URL, COUNT(*) AS n FROM hits GROUP BY URL ORDER BY n DESC LIMIT 10"
print(con.explain(sql))
# The SQL form returns the text in con.execute("EXPLAIN " + sql)[0]["plan"].
```

Either form reads the metadata needed to plan the query without submitting
a job. Inline Parquet paths work too. Use `execute_with_metrics` on a
`SELECT` to run the query and measure it. `EXPLAIN ANALYZE` is unsupported.

## Query metrics

`execute_with_metrics` returns the usual rows plus a profile from the same
execution. The profile includes the job ID, coordinator summary and individual
task reports. Ordinary `execute` still returns just the rows.

```python
rows, profile = con.execute_with_metrics("SELECT COUNT(*) FROM hits")
metrics = profile["metrics"]
print(metrics["elapsed_us"], metrics["totals"]["scan_rows"])
for task in profile["tasks"]:
    print(task["stage_id"], task["assigned_worker_id"], task["metrics"])
```

See the [measurement definitions](../quark-cli/HITS.md#query-metrics) for
timing, byte accounting and aggregation across stages.
