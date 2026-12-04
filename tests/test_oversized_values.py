"""A platform value of any size lands, builds and publishes inside the build's memory cap.

From 1 to 4 Dec 2026 one 32.5 MB tool result, parsed ten times by fct_agent_tool_call,
ran the 2 GB dbt build out of memory every hour. A single parse fails at about 120 MB.
The fields models need are now read out of the decoded value as the row lands
(parsing/derived.py) and the warehouse only ever carries the value. These tests hold
that line: the derived fields are what DuckDB's own functions return, and the real
models build over a value far past the size a parse could survive.
"""

import json
import re
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest
from dagster import AssetCheckResult, build_asset_context

from homelab_datalake import layout
from homelab_datalake.assets import ai_platform as ai_platform_assets
from homelab_datalake.assets.warehouse import add_declared_columns, empty_table_ddl
from homelab_datalake.parsing import ai_platform as ap
from homelab_datalake.parsing.ai_platform_registry import spec
from homelab_datalake.parsing.ai_platform_types import arrow_schema_for
from homelab_datalake.parsing.derived import DerivedColumn, derive, dumps
from homelab_datalake.resources import LakeStorage

MODELS = Path(__file__).resolve().parents[1] / "dbt" / "models"

PAYLOADS = [
    {"tool_name": "query_dataset", "server": "datalake", "status": "completed",
     "arguments": {"dataset": "conversations", "limit": 5000}, "result": "{\"rows\": []}",
     "duration_ms": 57},
    {"tool": "camera_inventory", "server_alias": "media", "mcp_server": "ignored",
     "arguments": {}, "result": {"cameras": [{"id": "salon", "zones": [1, 2.5, None]}]}},
    {"name": "media-x", "error": "boom", "status": None, "duration_ms": 12.0},
    {"error": {"code": 500, "message": "upstream"}, "arguments": None, "duration_ms": "41"},
    {"tool_name": 7, "status": True, "result": ["a", {"b": "é"}], "duration_ms": 2.6},
    {"tool_name": None, "tool": "fallback", "duration_ms": True},
    {},
    [1, 2, 3],
]

RUN_STEP_EXPRESSIONS = {
    "tool_name": "coalesce(json_extract_string(p, '$.tool_name'), json_extract_string(p, '$.tool'))",
    "server_alias": (
        "coalesce(json_extract_string(p, '$.server_alias'), json_extract_string(p, '$.server'), "
        "json_extract_string(p, '$.mcp_server'))"
    ),
    "call_status": "json_extract_string(p, '$.status')",
    "error_message": "json_extract_string(p, '$.error')",
    "arguments_json": "json_extract(p, '$.arguments')",
    "result_json": "json_extract(p, '$.result')",
    "duration_ms": "try_cast(json_extract(p, '$.duration_ms') as bigint)",
}


def _same_json(a, b):
    if a is None or b is None:
        return a is b
    return json.loads(a) == json.loads(b)


@pytest.mark.parametrize("payload", PAYLOADS, ids=range(len(PAYLOADS)))
def test_each_landed_field_is_what_duckdb_returned(payload):
    """The rules replace the json_extract calls the model used, value for value."""
    columns = {c.name: c for c in spec("run_steps").derived}
    assert set(columns) == set(RUN_STEP_EXPRESSIONS)
    con = duckdb.connect()
    for name, expression in RUN_STEP_EXPRESSIONS.items():
        expected = con.execute(f"SELECT {expression} FROM (SELECT ?::varchar AS p)", [dumps(payload)]).fetchone()[0]  # noqa: S608 - expressions are module constants
        landed = derive(columns[name], payload)
        if name.endswith("_json"):
            assert _same_json(landed, expected), (name, landed, expected)
        else:
            assert landed == expected, (name, landed, expected)


@pytest.mark.parametrize("value", [["a@x", "b@x"], [], {"to": "a"}, "not json", None, "[1,2]"])
def test_the_email_counts_are_what_duckdb_returned(value):
    con = duckdb.connect()
    text = value if isinstance(value, str) or value is None else dumps(value)
    expected = con.execute(
        "SELECT CASE WHEN json_valid(v) AND json_type(v) = 'ARRAY' THEN json_array_length(v) ELSE 0 END "
        "FROM (SELECT ?::varchar AS v)", [text],
    ).fetchone()[0]
    assert derive(DerivedColumn("n", "v", "array_length"), value) == (expected or 0)


def test_a_derived_column_must_read_a_selected_column():
    with pytest.raises(ValueError):
        type(spec("run_steps"))(
            name="t", primary_key="id", mode="snapshot", description="", columns=("id",),
            derived=(DerivedColumn("x", "payload", "text", ("k",)),),
        )


def _render(model: str) -> str:
    sql = (MODELS / model).read_text()
    sql = re.sub(r"\{\{\s*ref\('([a-z_0-9]+)'\)\s*\}\}", r"\1", sql)
    return re.sub(r"\{\{\s*source\('raw',\s*'([a-z_0-9]+)'\)\s*\}\}", r"raw.\1", sql)


def _big_day():
    """A day like 30 Nov 2026, with the result five times as large: 160 MB."""
    result = json.dumps([{"content": "é" * 900, "metadata": {"k": list(range(20))}} for _ in range(160_000)])
    rows = [{
        "id": "big", "run_id": "r1", "sequence": 1, "type": "tool_call", "title": "query_dataset",
        "description": None, "occurred_at": datetime(2026, 11, 30, 9, 15, tzinfo=UTC),
        "payload": {"tool_name": "query_dataset", "server": "datalake", "status": "completed",
                    "arguments": {"dataset": "conversations"}, "result": result},
    }] + [{
        "id": f"s{i}", "run_id": "r1", "sequence": i + 2, "type": "tool_call", "title": "camera_inventory",
        "description": None, "occurred_at": datetime(2026, 11, 30, 9, 16, tzinfo=UTC),
        "payload": {"tool": "camera_inventory", "duration_ms": i},
    } for i in range(2000)]
    return rows, result


def _land_big_day(tmp_path, monkeypatch):
    """Run the real asset over the day, with Postgres stubbed, and check what landed."""
    rows, result = _big_day()
    monkeypatch.setattr(ap, "_fetch", lambda _spec, _params, _rows: rows)
    lake = LakeStorage(local_root=str(tmp_path / "lake"))
    stale = f"{ap.oversized_prefix_for_day('run_steps', date(2026, 11, 30))}/gone/payload"
    lake.write_bytes(stale, b"from a run whose row has since shrunk")

    asset = ai_platform_assets.ai_platform_asset_by_table["platform_run_steps"]
    events = list(asset(build_asset_context(partition_key="2026-11-30"), lake))
    assert all(e.passed for e in events if isinstance(e, AssetCheckResult))
    assert lake.read_bytes(stale) is None, "an object no landed row points at is removed"

    landed = pq.read_table(tmp_path / "lake" / layout.prefix("platform_run_steps") / "dt=2026-11-30" / "data.parquet")
    big = next(r for r in landed.to_pylist() if r["id"] == "big")
    assert (big["tool_name"], big["server_alias"], big["call_status"]) == ("query_dataset", "datalake", "completed")
    assert big["arguments_json"] == '{"dataset":"conversations"}'
    note = json.loads(big["oversized"])
    assert set(note) == {"payload", "result_json"}
    assert len(big["payload"]) == ap.PREVIEW_CHARS == len(big["result_json"])
    whole = json.loads(lake.read_bytes(note["result_json"]["object_key"]).decode())
    assert whole == result, "the lake holds the value byte for byte"
    assert json.loads(lake.read_bytes(note["payload"]["object_key"]))["result"] == result
    assert note["payload"]["chars"] > 150_000_000
    small = next(r for r in landed.to_pylist() if r["id"] == "s5")
    assert small["oversized"] is None and small["duration_ms"] == 5
    return landed


def test_an_oversized_value_is_kept_whole_in_the_lake_and_bounded_in_the_row(tmp_path, monkeypatch):
    _land_big_day(tmp_path, monkeypatch)


def test_the_models_build_over_a_day_holding_one_inside_the_production_cap(tmp_path, monkeypatch):
    """The 2 GB, four-thread dbt settings, over the real staging and mart SQL."""
    landed = _land_big_day(tmp_path, monkeypatch)
    parquet = tmp_path / "run_steps.parquet"
    pq.write_table(landed, parquet)
    con = duckdb.connect(str(tmp_path / "w.duckdb"), config={"memory_limit": "2GB", "threads": 4})
    con.execute("CREATE SCHEMA raw")
    con.execute(f"CREATE TABLE raw.platform_run_steps AS SELECT * FROM read_parquet('{parquet}')")  # noqa: S608 - a tmp_path
    con.execute(f"CREATE VIEW stg_ai_platform_run_steps AS {_render('staging/stg_ai_platform_run_steps.sql')}")
    con.execute(f"CREATE TABLE fct AS {_render('marts/fct_agent_tool_call.sql')}")
    got = con.execute(
        "SELECT tool_name, server_alias, call_status, oversized IS NOT NULL FROM fct WHERE tool_call_key = 'big'"
    ).fetchone()
    assert got == ("query_dataset", "datalake", "completed", True)
    assert con.execute("SELECT count(*), sum(duration_ms) FROM fct").fetchone() == (2001, sum(range(2000)))
    con.execute("CREATE TABLE copy AS SELECT * FROM fct")  # what serving.publish does next


def test_a_declared_column_no_partition_holds_yet_reads_as_null():
    """The day the derived columns ship, no landed object has them; the models must bind."""
    con = duckdb.connect()
    con.execute("CREATE SCHEMA raw")
    con.execute("CREATE TABLE raw.platform_run_steps (dt DATE, id VARCHAR, payload VARCHAR)")
    con.execute("INSERT INTO raw.platform_run_steps VALUES ('2026-11-30', 'a', '{}')")

    class _Log:
        def info(self, *args):
            pass

    add_declared_columns(con, "raw.platform_run_steps", arrow_schema_for(spec("run_steps")), _Log())
    row = con.execute("SELECT id, tool_name, duration_ms FROM raw.platform_run_steps").fetchone()
    assert row == ("a", None, None)
    assert "BIGINT" in empty_table_ddl("raw.x", arrow_schema_for(spec("run_steps")))
