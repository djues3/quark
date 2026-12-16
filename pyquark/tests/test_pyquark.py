import os
from pathlib import Path
from uuid import uuid4

import pytest

import pyquark


def test_import_and_errors():
    assert issubclass(pyquark.QuarkError, RuntimeError)
    with pytest.raises(TypeError):
        pyquark.Connection()
    with pytest.raises(pyquark.QuarkError, match="invalid URI"):
        pyquark.connect("not a URI")


def test_argument_validation():
    with pytest.raises(TypeError):
        pyquark.connect(coordinator_addr=42)
    with pytest.raises(OverflowError):
        pyquark.connect(client_id=-1)


@pytest.mark.skipif(
    not os.getenv("QUARK_TEST_COORDINATOR"), reason="requires a running Quark cluster"
)
def test_live_cluster(tmp_path, monkeypatch):
    import pyarrow as pa
    import pyarrow.parquet as pq

    monkeypatch.setenv("HOME", str(tmp_path))
    source = tmp_path / ".data" / "hits.parquet"
    source.parent.mkdir()
    pq.write_table(
        pa.table({
            "id": [1, 2, 3],
            "url": ["example", None, "test"],
            "score": [1.5, 2.5, 3.5],
            "active": [True, False, True],
        }),
        source,
    )

    addr = os.environ["QUARK_TEST_COORDINATOR"]
    con = pyquark.connect(addr)
    assert isinstance(con, pyquark.Connection)
    root = f"/pyquark-{uuid4().hex}"
    remote = f"{root}/hits/hits.parquet"
    con.mkdir(f"qfs://{root}")
    try:
        con.mkdir(f"{root}/tmp/demo", parents=True)
        con.rm(f"quark://{root}/tmp", recursive=True)
        assert any(e["path"] == root and e["is_dir"] for e in con.list())
        con.upload("~/.data/hits.parquet", f"quark://{remote}")
        assert con.download("~/copy.parquet", f"qfs://{remote}") == source.stat().st_size
        assert (tmp_path / "copy.parquet").read_bytes() == source.read_bytes()

        schema = con.register("hits", f"qfs://{remote}")
        # Registration waits for workers to report block sizes to the coordinator.
        info = con.stat(f"qfs://{remote}")
        assert info == {
            "name": "hits.parquet", "path": remote, "is_dir": False,
            "size": source.stat().st_size,
        }
        assert con.list(f"qfs://{root}/hits") == [info]
        assert schema == con.schema("hits") == [
            ("id", "Int64", True), ("url", "Utf8", True),
            ("score", "Float64", True), ("active", "Boolean", True),
        ]
        assert con.tables() == ["hits"]
        plan = con.explain("SELECT COUNT(*) FROM hits")
        assert "Stage 0 PartialAggregate" in plan
        assert "Stage 1 FinalAggregate" in plan
        assert con.execute("EXPLAIN SELECT COUNT(*) FROM hits") == [{"plan": plan}]
        with pytest.raises(ValueError):
            con.explain("EXPLAIN SELECT COUNT(*) FROM hits")
        with pytest.raises(ValueError):
            con.execute_with_metrics("EXPLAIN SELECT COUNT(*) FROM hits")
        with pytest.raises(ValueError):
            con.execute("EXPLAIN ANALYZE SELECT COUNT(*) FROM hits")
        assert con.execute("SELECT COUNT(*) FROM hits")[0] == {"count": 3}
        rows, profile = con.execute_with_metrics("SELECT COUNT(*) FROM hits")
        assert rows == [{"count": 3}]
        assert profile["job_id"]
        metrics = profile["metrics"]
        assert metrics["elapsed_us"] > 0
        assert metrics["totals"]["scan_rows"] == 3
        assert metrics["total_row_groups"] == 1
        assert metrics["retries"] == 0
        assert sum(w["completed_tasks"] for w in metrics["workers"]) == 2
        assert sorted(t["stage_id"] for t in profile["tasks"]) == [0, 1]
        assert all(t["metrics"]["execution_time_us"] > 0 for t in profile["tasks"])
        assert con.execute_all(
            f"SELECT * FROM hits WHERE id = 2; SELECT COUNT(*) AS n FROM '{remote}';"
        ) == [[{"id": 2, "url": None, "score": 2.5, "active": False}], [{"n": 3}]]
        assert con.execute("SELECT url FROM hits WHERE id = 1") == [{"url": "example"}]

        with pytest.raises(ValueError, match="unknown table"):
            con.schema("missing")
        with pytest.raises(ValueError):
            con.execute("SELECT * FROM missing")
        with pytest.raises(ValueError):
            con.upload(source, remote, block_size_mib=0)
        with pytest.raises(FileNotFoundError):
            con.upload("~/missing", remote)

        moved = f"{root}/moved.parquet"
        con.rename(f"qfs://{remote}", f"quark://{moved}")
        with pytest.raises(FileNotFoundError):
            con.download("~/copy.parquet", remote)
        assert (tmp_path / "copy.parquet").read_bytes() == source.read_bytes()
        con.rm(moved)
        assert con.list(f"{root}/hits") == []
        other = pyquark.connect(addr, client_id=123)
        assert other.tables() == []
        other.upload(source, remote, block_size_mib=1, replication_factor=1)
        monkeypatch.chdir(tmp_path)
        relative = Path("relative.parquet")
        assert con.download(relative, remote) == source.stat().st_size
        assert relative.read_bytes() == source.read_bytes()
    finally:
        con.rm(root, recursive=True)
