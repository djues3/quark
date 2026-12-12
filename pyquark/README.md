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
