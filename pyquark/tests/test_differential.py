"""Run deterministic SQL against the same Parquet bytes in Quark and DuckDB."""

import os
import re
from collections import Counter
from pathlib import Path
from uuid import uuid4

import pytest

import pyquark


def compare(actual, expected, columns, *, ordered):
    # Quark returns JSON objects, whose key order need not match SELECT order.
    assert len(actual) == len(expected)
    assert len(set(columns)) == len(columns), "use distinct output aliases"
    for row in actual:
        assert set(row) == set(columns)
    rows = [tuple(row[c] for c in columns) for row in actual]
    if not ordered:
        # Unordered cases use exact values. Give floating aggregates a stable
        # key order so tolerance never changes which rows are paired.
        assert Counter(rows) == Counter(expected)
        return
    for result, reference in zip(rows, expected):
        for value, target in zip(result, reference):
            if isinstance(target, float):
                assert value == pytest.approx(target, rel=1e-9, abs=1e-12)
            else:
                assert value == target


def test_comparison():
    rows = [{"b": None, "a": 1}, {"a": 2, "b": None}, {"a": 1, "b": None}]
    expected = [(1, None), (1, None), (2, None)]
    compare(rows, expected, ["a", "b"], ordered=False)
    with pytest.raises(AssertionError):
        compare(rows, expected, ["a", "b"], ordered=True)
    with pytest.raises(AssertionError):
        compare(rows, [(1, None), (2, None), (2, None)], ["a", "b"], ordered=False)
    compare([{"v": 0.1 + 0.2}], [(0.3,)], ["v"], ordered=True)
    with pytest.raises(AssertionError):
        compare([{"v": 0.31}], [(0.3,)], ["v"], ordered=True)


@pytest.fixture(scope="module", params=[(64, 4), (5, 1)], ids=["single-block", "multi-block"])
def engines(request, tmp_path_factory):
    address = os.getenv("QUARK_TEST_COORDINATOR")
    if not address:
        pytest.skip("set QUARK_TEST_COORDINATOR to run live differential tests")
    duckdb = pytest.importorskip("duckdb")
    import pyarrow as pa
    import pyarrow.parquet as pq

    row_group_size, block_mib = request.param
    # Distinct group frequencies make ClickBench's ORDER BY count deterministic.
    # An uncompressed payload forces row groups across QuarkFS block boundaries.
    data = pa.table({
        "EventTime": list(range(32)),
        "AdvEngineID": [0, 1, 0, 2] * 8,
        "URL": ["google", "other", "google", "google"] * 8,
        "SearchPhrase": ["a", "b", "a", "", "a", "b", "c", "a"] * 4,
        "amount": [1, None, -3, 5, 7, None, 2, 0] * 4,
        "payload": ["x" * 50_000 + suffix for suffix in ["keep", "drop"] * 16],
    })
    path = tmp_path_factory.mktemp("differential") / "hits.parquet"
    pq.write_table(data, path, row_group_size=row_group_size, compression=None,
                   use_dictionary=False)
    assert 1024**2 < path.stat().st_size < 4 * 1024**2

    quark = pyquark.connect(address)
    remote = f"/differential-{uuid4().hex}.parquet"
    with duckdb.connect() as reference:
        reference.read_parquet(str(path)).create_view("hits")
        quark.upload(path, remote, block_size_mib=block_mib)
        try:
            quark.register("hits", remote)
            yield quark, reference
        finally:
            quark.rm(remote)


def clickbench_cases():
    corpus = (Path(__file__).resolve().parents[2] / "queries.sql").read_text()
    queries = dict(re.findall(r"^-- (Q\d+)\n(SELECT .+;)$", corpus, re.MULTILINE))
    for name in ("Q01", "Q02", "Q13", "Q21", "Q34"):
        yield pytest.param(queries[name], True, id=name)


@pytest.mark.parametrize("sql, ordered", [
    *clickbench_cases(),
    pytest.param("SELECT URL, amount FROM hits WHERE AdvEngineID <> 2",
                 False, id="duplicates-and-nulls"),
    pytest.param("SELECT amount FROM hits WHERE EventTime > 100",
                 False, id="empty-filter"),
    pytest.param("SELECT COUNT(*) AS n, COUNT(amount) AS present, "
                 "SUM(amount) AS total, AVG(amount) AS mean FROM hits WHERE EventTime > 100",
                 True, id="empty-aggregate"),
    pytest.param("SELECT AVG(amount) AS mean, COUNT(*) AS n FROM hits "
                 "WHERE EventTime > 3", True, id="fractional-mean"),
    pytest.param("SELECT AdvEngineID, COUNT(amount) AS present, SUM(amount) AS total, "
                 "MIN(amount) AS lo, MAX(amount) AS hi, AVG(amount) AS mean "
                 "FROM hits GROUP BY AdvEngineID ORDER BY AdvEngineID LIMIT 10",
                 True, id="grouped-all-null"),
    pytest.param("SELECT EventTime, amount * 2 + 1 AS adjusted FROM hits "
                 "WHERE amount IS NOT NULL ORDER BY adjusted DESC, EventTime LIMIT 7",
                 True, id="top-k-tiebreak"),
    pytest.param("SELECT EventTime FROM hits WHERE payload LIKE '%keep%' "
                 "ORDER BY EventTime LIMIT 32",
                 True, id="payload-scan"),
])
def test_against_duckdb(engines, sql, ordered):
    quark, reference = engines
    result = reference.execute(sql)
    # DuckDB names the unaliased COUNT(*) expression count_star().
    columns = ["count" if col[0] == "count_star()" else col[0] for col in result.description]
    compare(quark.execute(sql), result.fetchall(), columns, ordered=ordered)
