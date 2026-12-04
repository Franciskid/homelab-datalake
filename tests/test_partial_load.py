"""A raw table takes in only the partitions whose objects changed, and ends up as a full reload would.

Until 4 Dec 2026 one new hourly object under npm_access reloaded all 57M rows of it.
"""

import os
import time

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from homelab_datalake.assets.warehouse import (
    _prefix_url,
    load_changed_partitions,
    load_statement,
    object_row_counts,
)
from homelab_datalake.resources import LakeStorage


class _Log:
    def __init__(self):
        self.lines = []

    def info(self, *args):
        self.lines.append(args[0] % args[1:])

    warning = info


def _write(lake, path, rows):
    target = lake.local_root + "/raw/access/" + path + "/data.parquet"
    os.makedirs(target.rsplit("/", 1)[0], exist_ok=True)
    pq.write_table(pa.table({"request": list(rows), "bytes": [len(r) for r in rows]}), target)


@pytest.fixture
def lake(tmp_path):
    lake = LakeStorage(local_root=str(tmp_path / "lake"))
    _write(lake, "host=a/dt=2026-12-01", ["a1", "a2"])
    _write(lake, "host=a/dt=2026-12-02", ["a3"])
    _write(lake, "host=b/dt=2026-12-02", ["b1", "b2", "b3"])
    return lake


def _full(con, lake, table="access"):
    con.execute(load_statement(table, lake.duckdb_scan_target("raw/access")))


def _rows(con, table):
    return sorted(con.execute(f"SELECT host, dt, request, bytes FROM raw.{table}").fetchall())  # noqa: S608


def _state(con, lake):
    objects = lake.parquet_objects("raw/access")
    counts = object_row_counts(con, objects)
    return {obj: (objects[obj], counts[obj]) for obj in objects}


def test_only_changed_partitions_are_replaced_and_the_result_is_a_full_reload(lake):
    con = duckdb.connect()
    con.execute("CREATE SCHEMA raw")
    _full(con, lake)
    before = _state(con, lake)

    time.sleep(0.01)
    _write(lake, "host=a/dt=2026-12-02", ["a3", "a4"])  # replaced
    _write(lake, "host=a/dt=2026-12-03", ["a5"])  # new
    os.remove(lake.local_root + "/raw/access/host=b/dt=2026-12-02/data.parquet")  # gone

    log = _Log()
    after = load_changed_partitions(
        con, "access", _prefix_url(lake, "raw/access"), lake.parquet_objects("raw/access"), before, log,
    )
    assert after is not None, log.lines
    assert "replaced 3 of 3 partitions" in log.lines[-1]

    con.execute("CREATE TABLE raw.reference AS SELECT 1")
    _full(con, lake, "reference")
    assert _rows(con, "access") == _rows(con, "reference")
    assert sum(count for _, count in after.values()) == 5


def test_nothing_changed_reads_nothing(lake):
    con = duckdb.connect()
    con.execute("CREATE SCHEMA raw")
    _full(con, lake)
    before = _state(con, lake)
    after = load_changed_partitions(
        con, "access", _prefix_url(lake, "raw/access"), lake.parquet_objects("raw/access"), before, _Log(),
    )
    assert after == before


def test_a_count_that_does_not_add_up_rolls_back_and_asks_for_a_full_reload(lake):
    """The rows of a partition are found by its hive values. If that ever misses, the
    total gives it away, and the table is left exactly as it was."""
    con = duckdb.connect()
    con.execute("CREATE SCHEMA raw")
    _full(con, lake)
    before = _state(con, lake)
    wrong = {obj: (identity, count + 1) for obj, (identity, count) in before.items()}
    _write(lake, "host=a/dt=2026-12-03", ["a5"])
    log = _Log()
    assert load_changed_partitions(
        con, "access", _prefix_url(lake, "raw/access"), lake.parquet_objects("raw/access"), wrong, log,
    ) is None
    assert "reloading it whole" in log.lines[-1]
    assert len(_rows(con, "access")) == 6


def test_an_object_outside_any_partition_directory_asks_for_a_full_reload(tmp_path):
    lake = LakeStorage(local_root=str(tmp_path / "lake"))
    _write(lake, "", ["x"])
    con = duckdb.connect()
    con.execute("CREATE SCHEMA raw")
    _full(con, lake)
    _write(lake, "", ["x", "y"])
    assert load_changed_partitions(
        con, "access", _prefix_url(lake, "raw/access"), lake.parquet_objects("raw/access"), {"gone": ("", 1)}, _Log(),
    ) is None


def test_an_hourly_timestamp_partition_is_replaced_not_duplicated(tmp_path):
    """jellyfin_searches: `partition_hour=2026-12-04T19:00:00` in the path, a TIMESTAMP in
    the table, `2026-12-04 19:00:00` as text. Compared as text, nothing was deleted."""
    lake = LakeStorage(local_root=str(tmp_path / "lake"))
    _write(lake, "partition_hour=2026-12-04T18:00:00", ["s1"])
    _write(lake, "partition_hour=2026-12-04T19:00:00", ["s2"])
    con = duckdb.connect()
    con.execute("CREATE SCHEMA raw")
    _full(con, lake)
    assert con.execute("SELECT typeof(partition_hour) FROM raw.access LIMIT 1").fetchone()[0] == "TIMESTAMP"
    before = _state(con, lake)
    time.sleep(0.01)
    _write(lake, "partition_hour=2026-12-04T19:00:00", ["s2", "s3"])
    log = _Log()
    after = load_changed_partitions(
        con, "access", _prefix_url(lake, "raw/access"), lake.parquet_objects("raw/access"), before, log,
    )
    assert after is not None, log.lines
    assert sorted(r[0] for r in con.execute("SELECT request FROM raw.access").fetchall()) == ["s1", "s2", "s3"]
