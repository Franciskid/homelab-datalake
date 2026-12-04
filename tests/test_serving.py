"""The serving copy, and the two properties it exists for.

A read-only DuckDB open *fails* while another process holds the write lock -- not
blocks, fails -- so a reader pointed at the warehouse would error for the length of
every nightly build. The copy removes the contention entirely. Separately, it
contains only the marts, which makes "the serving layer cannot see raw data" a fact
about the file rather than a promise about the code.
"""

import duckdb
import pytest

from homelab_datalake import serving
from homelab_datalake.mcp.warehouse import Warehouse
from tests.conftest import build_marts


@pytest.fixture
def warehouse_file(tmp_path):
    """A warehouse with marts *and* a raw schema, so exclusion is actually tested."""
    path = str(tmp_path / "datalake.duckdb")
    build_marts(path)
    con = duckdb.connect(path)
    con.execute("CREATE SCHEMA raw;")
    con.execute("CREATE TABLE raw.npm_access AS SELECT '203.0.113.7' AS client_address")
    con.execute("CREATE SCHEMA main_staging;")
    con.execute("CREATE TABLE main_staging.stg_x AS SELECT 1 AS a")
    con.close()
    return path


def test_publishing_copies_only_the_marts(warehouse_file, tmp_path):
    target = str(tmp_path / "serving.duckdb")
    published = serving.publish(warehouse_file, target)

    assert published.rows > 0
    con = duckdb.connect(target, read_only=True)
    schemas = {s for (s,) in con.execute(
        "SELECT DISTINCT schema_name FROM duckdb_tables()").fetchall()}
    con.close()
    # Not "raw is empty" -- raw is not in the file at all.
    assert schemas == {"marts"}


def test_the_serving_copy_is_read_only(warehouse_file, tmp_path):
    target = str(tmp_path / "serving.duckdb")
    serving.publish(warehouse_file, target)
    con = serving.connect(target)
    with pytest.raises(duckdb.Error):
        con.execute("CREATE TABLE marts.sneaky AS SELECT 1")
    con.close()


def test_a_drifted_mart_blocks_the_swap(warehouse_file, tmp_path):
    """A dbt rename must fail the deploy, not the first question that touches it."""
    target = tmp_path / "serving.duckdb"
    serving.publish(warehouse_file, str(target))
    good_size = target.stat().st_size

    con = duckdb.connect(warehouse_file)
    con.execute("ALTER TABLE marts.fct_llm_call RENAME COLUMN spend_usd TO cost_usd")
    con.close()

    with pytest.raises(RuntimeError, match="semantic layer"):
        serving.publish(warehouse_file, str(target))

    # The previous good copy is still there and still being served.
    assert target.stat().st_size == good_size
    assert not (tmp_path / "serving.duckdb.building").exists()


def test_publishing_nothing_is_an_error(tmp_path):
    """An empty serving copy answers every question with zero rows and looks fine."""
    empty = str(tmp_path / "datalake.duckdb")
    duckdb.connect(empty).close()
    with pytest.raises(RuntimeError, match="no tables found"):
        serving.publish(empty, str(tmp_path / "serving.duckdb"))


def _empty_marts(warehouse_file, *tables):
    con = duckdb.connect(warehouse_file)
    names = tables or [
        t for (t,) in con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'marts'"
        ).fetchall()
    ]
    for table in names:
        con.execute(f"DELETE FROM marts.{table}")  # noqa: S608 - test fixture names
    con.close()


def test_every_mart_empty_is_refused_even_with_nothing_to_replace(warehouse_file, tmp_path):
    """25 Oct 2026: twenty-eight empty marts published twelve times, zero rows to every reader."""
    _empty_marts(warehouse_file)
    target = tmp_path / "serving.duckdb"
    with pytest.raises(RuntimeError, match="every mart is empty"):
        serving.publish(warehouse_file, str(target))
    assert not target.exists()


def test_a_mart_that_held_rows_going_empty_keeps_the_previous_copy(warehouse_file, tmp_path):
    target = tmp_path / "serving.duckdb"
    published = serving.publish(warehouse_file, str(target))

    _empty_marts(warehouse_file, "fct_llm_call")
    with pytest.raises(RuntimeError, match="fct_llm_call"):
        serving.publish(warehouse_file, str(target))

    con = serving.connect(str(target))
    assert con.execute("SELECT count(*) FROM marts.fct_llm_call").fetchone()[0] > 0
    con.close()
    assert published.rows > 0
    assert not (tmp_path / "serving.duckdb.building").exists()


def test_connect_says_what_to_do_when_nothing_is_published(tmp_path):
    with pytest.raises(FileNotFoundError, match="warehouse_serving"):
        serving.connect(str(tmp_path / "absent.duckdb"))


def test_a_reader_survives_the_nightly_swap(warehouse_file, tmp_path):
    """The subtle one: a rename does not disturb an open handle.

    That is what makes the swap safe for a query already running, and it is also how
    a long-lived reader would go on serving last week's numbers forever without ever
    raising. So the connection is reopened when the file underneath it changes.
    """
    target = tmp_path / "serving.duckdb"
    serving.publish(warehouse_file, str(target))

    warehouse = Warehouse(str(target))
    with warehouse.cursor() as cursor:
        before = cursor.execute("SELECT count(*) FROM marts.fct_llm_call").fetchone()[0]

    # A new build lands with a different row count, published under the same name.
    con = duckdb.connect(warehouse_file)
    con.execute("DELETE FROM marts.fct_llm_call WHERE call_key LIKE 'c1%'")
    con.close()
    serving.publish(warehouse_file, str(target))

    with warehouse.cursor() as cursor:
        after = cursor.execute("SELECT count(*) FROM marts.fct_llm_call").fetchone()[0]
    warehouse.close()

    assert after < before, "the reader is still serving the replaced file"


def test_the_datasets_views_survive_the_nightly_swap_too(warehouse_file, tmp_path):
    """`datasets.*` is built fresh inside `serving.connect`, not carried over from
    the old connection -- so it has to still be there, and still be correct, on
    the *new* connection `Warehouse` opens after a reconnect.

    This is the property that makes "every path that opens a serving connection
    goes through `serving.connect`" worth stating: `Warehouse.connection()` has
    exactly one line that builds a connection (`serving.connect(self._path)`), so
    a swap that reopens the file always reopens it through the one function that
    knows how to (re)build the views. If a future change added a second, more
    direct way to reconnect -- `duckdb.connect` inline, say -- this is the test
    that would catch it losing the SQL vocabulary silently rather than erroring.
    """
    target = tmp_path / "serving.duckdb"
    serving.publish(warehouse_file, str(target))

    warehouse = Warehouse(str(target))
    with warehouse.cursor() as cursor:
        before = cursor.execute('SELECT count(*) FROM datasets."llm_spend"').fetchone()[0]
        before_columns = [
            row[0] for row in
            cursor.execute('SELECT * FROM datasets."llm_spend" LIMIT 0').description
        ]

    # A new build lands with a different row count, published under the same name --
    # the same swap `test_a_reader_survives_the_nightly_swap` exercises for `marts`.
    con = duckdb.connect(warehouse_file)
    con.execute("DELETE FROM marts.fct_llm_call WHERE call_key LIKE 'c1%'")
    con.close()
    serving.publish(warehouse_file, str(target))

    with warehouse.cursor() as cursor:
        after = cursor.execute('SELECT count(*) FROM datasets."llm_spend"').fetchone()[0]
        after_columns = [
            row[0] for row in
            cursor.execute('SELECT * FROM datasets."llm_spend" LIMIT 0').description
        ]
    warehouse.close()

    assert after < before, "the view is still bound to the replaced file"
    assert after_columns == before_columns, "the rebuilt view must expose the same names"


def test_a_plain_connect_would_have_served_stale_data(warehouse_file, tmp_path):
    """Why the serving copy is opened by ATTACH and not by duckdb.connect(path).

    DuckDB caches database instances by path within a process. While any handle is
    open, a later connect() to the same path joins the cached instance instead of
    reading the file -- so after the nightly swap it keeps returning the previous
    build's numbers, silently, for as long as that handle lives.

    This test pins both halves: the naive open is stale, ours is not. If someone
    "simplifies" connect() back to duckdb.connect(path), this fails.
    """
    target = tmp_path / "serving.duckdb"
    serving.publish(warehouse_file, str(target))

    # A long-lived reader opened the way it would be without this design.
    holder = duckdb.connect(str(target), read_only=True)
    before = holder.execute("SELECT count(*) FROM marts.fct_llm_call").fetchone()[0]

    con = duckdb.connect(warehouse_file)
    con.execute("DELETE FROM marts.fct_llm_call WHERE call_key LIKE 'c1%'")
    con.close()
    serving.publish(warehouse_file, str(target))

    naive = duckdb.connect(str(target), read_only=True)
    stale = naive.execute("SELECT count(*) FROM marts.fct_llm_call").fetchone()[0]
    naive.close()

    ours = serving.connect(str(target))
    current = ours.execute("SELECT count(*) FROM marts.fct_llm_call").fetchone()[0]
    ours.close()
    holder.close()

    assert stale == before, "expected the instance cache to hand back the old database"
    assert current < before, "ATTACH must read the file that is on disk now"


# --- a publish replaces only what changed ----------------------------------------
#
# Until 4 Dec 2026 every publish copied all 60M rows into a new file (78 s an hour) to
# take in a few days of a few marts. It now starts from a byte copy of the file being
# served and replaces only the partitions whose rows changed.


def _contents(path):
    con = duckdb.connect(str(path), read_only=True)
    try:
        return {
            table: con.execute(
                f"SELECT count(*), sum(hash(t)::HUGEINT), list(column_name) FROM marts.{table} t, "  # noqa: S608
                f"(SELECT list(column_name ORDER BY column_index) AS column_name FROM duckdb_columns() "
                f"WHERE schema_name = 'marts' AND table_name = '{table}') c GROUP BY ALL"
            ).fetchone()
            for (table,) in con.execute(
                "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'marts'").fetchall()
        }
    finally:
        con.close()


def test_an_in_place_publish_equals_a_fresh_one(warehouse_file, tmp_path):
    target = tmp_path / "serving.duckdb"
    first = serving.publish(warehouse_file, str(target))
    assert not first.incremental

    con = duckdb.connect(warehouse_file)
    con.execute("UPDATE marts.fct_llm_call SET model = 'changed' WHERE partition_date = DATE '2026-08-03'")
    con.execute("DELETE FROM marts.fct_llm_call WHERE partition_date = DATE '2026-08-04'")
    con.execute("INSERT INTO marts.fct_llm_call SELECT * REPLACE (DATE '2026-09-30' AS partition_date) "
                "FROM marts.fct_llm_call LIMIT 2")
    con.execute("ALTER TABLE marts.fct_edge_decision ADD COLUMN note VARCHAR DEFAULT 'x'")
    con.close()

    second = serving.publish(warehouse_file, str(target))
    assert second.incremental
    assert 0 < second.partitions_replaced < first.partitions_replaced

    fresh = tmp_path / "fresh.duckdb"
    serving.publish(warehouse_file, str(fresh))
    assert _contents(target) == _contents(fresh)


def test_nothing_changed_replaces_nothing(warehouse_file, tmp_path):
    target = tmp_path / "serving.duckdb"
    serving.publish(warehouse_file, str(target))
    again = serving.publish(warehouse_file, str(target))
    assert again.incremental and again.partitions_replaced == 0


def test_a_mart_dbt_no_longer_builds_leaves_the_copy(warehouse_file, tmp_path):
    target = tmp_path / "serving.duckdb"
    con = duckdb.connect(warehouse_file)
    con.execute("CREATE TABLE marts.agg_retired AS SELECT DATE '2026-08-01' AS partition_date, 1 AS n")
    con.close()
    serving.publish(warehouse_file, str(target))
    assert "agg_retired" in _contents(target)
    con = duckdb.connect(warehouse_file)
    con.execute("DROP TABLE marts.agg_retired")
    con.close()
    assert serving.publish(warehouse_file, str(target)).incremental
    assert "agg_retired" not in _contents(target)


def test_a_copy_not_described_by_its_state_file_is_published_whole(warehouse_file, tmp_path):
    """Replaced by hand, restored from a backup: the state no longer describes the file."""
    target = tmp_path / "serving.duckdb"
    serving.publish(warehouse_file, str(target))
    with target.open("ab") as handle:
        handle.write(b"\0")
    assert not serving.publish(warehouse_file, str(target)).incremental
