"""One failure costs its own lineage, a stall is reported, and long sessions settle.

Written after 14-21 Nov 2026: a dbt test on official statistics failed, the publish
was skipped and every dataset froze at 14 Nov; a dead run then held the analytics
queue for five days; and the owner heard about none of it after the first push.
"""

import datetime
import os
from datetime import UTC
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from homelab_datalake import alerting, build_report, serving
from homelab_datalake.assets import dbt_marts
from homelab_datalake.assets.jellyfin import (
    _PLAYBACK_SCHEMA,
    PLAYBACK_PREFIX,
    _settle_playback_hour,
)
from homelab_datalake.resources import LakeStorage
from tests.conftest import build_marts

DAY = datetime.date(2026, 11, 21)
NOW = datetime.datetime(2026, 11, 21, 19, 0, tzinfo=UTC)


# --- alerts ---------------------------------------------------------------------

def _fingerprint(job, day, partition="-"):
    return alerting.alert_payload(
        job_name=job, partition=partition, run_id="r", detail="d",
        now=datetime.datetime.combine(day, datetime.time(12), tzinfo=UTC),
    )["alerts"][0]["fingerprint"]


def test_a_critical_failure_opens_a_new_incident_each_day():
    """One fingerprint forever meant one notification, then a week of silence."""
    assert _fingerprint("analytics_hourly", DAY) != _fingerprint("analytics_hourly", DAY - datetime.timedelta(days=1))
    assert _fingerprint("analytics_hourly", DAY) == _fingerprint("analytics_hourly", DAY)


def test_a_source_partition_failure_keeps_one_incident():
    assert _fingerprint("camera_daily", DAY, "2026-11-20") == _fingerprint(
        "camera_daily", DAY + datetime.timedelta(days=3), "2026-11-20"
    )


def test_recovery_resolves_the_dated_incidents_and_the_old_undated_one():
    fingerprints = alerting.recovery_fingerprints("analytics_hourly", "-", DAY)
    assert _fingerprint("analytics_hourly", DAY) in fingerprints
    assert _fingerprint("analytics_hourly", DAY - datetime.timedelta(days=7)) in fingerprints
    assert alerting.legacy_failure_fingerprint("analytics_hourly", "-") in fingerprints
    payload = alerting.resolved_payload(fingerprints, NOW)
    assert {a["status"] for a in payload["alerts"]} == {"resolved"}


def test_a_stale_serving_copy_is_critical_and_dated():
    last = NOW - datetime.timedelta(hours=26)
    alert = alerting.stale_payload(day=DAY, last_publish=last, detail="141 queued", now=NOW)["alerts"][0]
    assert alert["labels"]["severity"] == "critical"
    assert alert["labels"]["alertname"] == "DatalakeServingStale"
    assert "26 hours" in alert["annotations"]["summary"]
    assert "141 queued" in alert["annotations"]["description"]
    assert alert["fingerprint"] != alerting.stale_payload(
        day=DAY + datetime.timedelta(days=1), last_publish=last, detail="", now=NOW
    )["alerts"][0]["fingerprint"]


def test_staleness_is_read_from_the_copy_readers_see(warehouse_file, tmp_path, monkeypatch):
    """warehouse_serving materializes every hour, publishing or not. 1-4 Dec 2026 the
    copy held 30 Nov while that step's hourly event said it was fresh."""
    target = tmp_path / "serving.duckdb"
    assert serving.published_at(str(target)) is None
    serving.publish(warehouse_file, str(target))
    first = serving.published_at(str(target))
    assert first is not None

    monkeypatch.setattr(serving.rebuild_state, "marts_generation", lambda _path: "gen-1")
    serving.publish_if_changed(warehouse_file, str(target))
    os.utime(target, (first.timestamp() - 3600, first.timestamp() - 3600))
    kept = serving.publish_if_changed(warehouse_file, str(target))[1]
    assert kept is False
    assert serving.published_at(str(target)) < first, "a kept copy does not read as republished"


def test_delivery_without_configuration_reports_and_does_not_raise(monkeypatch):
    monkeypatch.delenv("PLATFORM_ALERT_URL", raising=False)
    logged = []
    log = SimpleNamespace(error=lambda *a: logged.append(a), exception=lambda *a: logged.append(a))
    assert alerting.deliver({"alerts": []}, log) is False
    assert logged


# --- the build report -----------------------------------------------------------

def test_the_report_belongs_to_one_run(tmp_path):
    path = tmp_path / "report.json"
    build_report.reset("run-1", path)
    build_report.record("run-1", [{"stage": "dbt", "name": "t", "detail": "fail: 7"}], ["fct_x"], path)
    assert build_report.read("run-1", path)["quarantined"] == ["fct_x"]
    assert build_report.read("run-2", path) == {"run_id": "run-2", "failures": [], "quarantined": []}


def test_the_summary_says_the_rest_was_published(tmp_path):
    path = tmp_path / "report.json"
    report = build_report.record("r", [{"stage": "load", "name": "raw.x", "detail": "boom"}], ["fct_y"], path)
    text = build_report.summary(report)
    assert "raw.x" in text and "fct_y" in text and "published" in text


# --- dbt failures ---------------------------------------------------------------

class _Invocation:
    def __init__(self, results, manifest, ok=False):
        self._results, self.manifest, self._ok = results, manifest, ok

    def get_artifact(self, name):
        return {"results": self._results}

    def is_successful(self):
        return self._ok


def test_a_failed_test_holds_back_the_model_it_tests():
    manifest = {
        "nodes": {
            "test.p.accepted_values_src": {"name": "accepted_values_src"},
            "model.p.stg_official": {"name": "stg_official"},
            "model.p.fct_jellyfin_playback": {"name": "fct_jellyfin_playback"},
        },
        "parent_map": {"test.p.accepted_values_src": ["model.p.stg_official"]},
    }
    results = [
        {"unique_id": "test.p.accepted_values_src", "status": "fail", "message": "Got 7 results"},
        {"unique_id": "model.p.fct_jellyfin_playback", "status": "success"},
        {"unique_id": "model.p.downstream", "status": "skipped"},
    ]
    failures, held = dbt_marts._failures(_Invocation(results, manifest))
    assert [f["name"] for f in failures] == ["accepted_values_src"]
    assert held == ["stg_official"]


def test_a_test_marked_not_to_hold_back_data_is_reported_and_holds_nothing():
    """4 Dec 2026: an undescribed column held cameras, traffic and Jellyfin back an hour."""
    sql = (Path(__file__).resolve().parents[1] / "dbt" / "tests" / "assert_every_column_is_documented.sql").read_text()
    assert "'holds_back_data': false" in sql
    manifest = {
        "nodes": {"test.p.docs": {"name": "docs", "config": {"meta": {"holds_back_data": False}}}},
        "parent_map": {"test.p.docs": ["model.p.agg_camera_activity_daily", "model.p.agg_traffic_daily"]},
    }
    failures, held = dbt_marts._failures(
        _Invocation([{"unique_id": "test.p.docs", "status": "fail", "message": "Got 17 results"}], manifest)
    )
    assert [f["name"] for f in failures] == ["docs"] and held == []


def test_a_model_error_fails_without_holding_anything_back():
    """An errored model kept its previous table, which is safe to serve."""
    manifest = {"nodes": {"model.p.m": {"name": "m"}}, "parent_map": {}}
    failures, held = dbt_marts._failures(
        _Invocation([{"unique_id": "model.p.m", "status": "error", "message": "boom"}], manifest)
    )
    assert failures and held == []


_RETRY_MANIFEST = {
    "nodes": {
        "model.p.fct_agent_tool_call": {"name": "fct_agent_tool_call"},
        "model.p.dim_title_scd2": {"name": "dim_title_scd2"},
        "test.p.unique_key": {"name": "unique_key"},
        "test.p.accepted": {"name": "accepted"},
        "model.p.stg": {"name": "stg"},
    },
    "parent_map": {"test.p.unique_key": ["model.p.dim_title_scd2"], "test.p.accepted": ["model.p.stg"]},
}


def test_only_nodes_that_could_not_run_are_retried():
    """A test that found bad rows finds them again; a model out of memory may not run out alone."""
    first = _Invocation([
        {"unique_id": "model.p.fct_agent_tool_call", "status": "error", "message": "Out of Memory"},
        {"unique_id": "model.p.dim_title_scd2", "status": "error", "message": "Out of Memory"},
        {"unique_id": "test.p.accepted", "status": "fail", "message": "Got 7 results"},
        {"unique_id": "model.p.stg", "status": "success"},
    ], _RETRY_MANIFEST)
    assert dbt_marts._errored(first) == ("model.p.dim_title_scd2", "model.p.fct_agent_tool_call")


def test_a_node_that_builds_on_its_retry_did_not_fail():
    """1-4 Dec 2026: dim_title_scd2 failed every hour beside its neighbour, and builds in 0.3 s alone."""
    first = _Invocation([
        {"unique_id": "model.p.fct_agent_tool_call", "status": "error", "message": "Out of Memory"},
        {"unique_id": "model.p.dim_title_scd2", "status": "error", "message": "Out of Memory"},
        {"unique_id": "model.p.stg", "status": "success"},
    ], _RETRY_MANIFEST)
    retry = _Invocation([
        {"unique_id": "model.p.fct_agent_tool_call", "status": "error", "message": "still too big"},
        {"unique_id": "model.p.dim_title_scd2", "status": "success"},
        {"unique_id": "test.p.unique_key", "status": "pass"},
    ], _RETRY_MANIFEST, ok=False)
    failures, held = dbt_marts._failures(first, retry)
    assert [(f["name"], f["detail"]) for f in failures] == [("fct_agent_tool_call", "error: still too big")]
    assert held == []
    healed = _Invocation([{"unique_id": "model.p.fct_agent_tool_call", "status": "success"},
                          {"unique_id": "model.p.dim_title_scd2", "status": "success"}], _RETRY_MANIFEST, ok=True)
    assert dbt_marts._failures(first, healed) == ([], [])


def test_a_retry_reports_only_what_the_first_attempt_did_not():
    """Dagster takes each output and each check once per step."""
    from dagster import AssetCheckResult, AssetKey, Output

    class _Dbt:
        def __init__(self, events):
            self.events = events

        def cli(self, args, context, raise_on_error):
            events = self.events
            return SimpleNamespace(stream=lambda: iter(events))

    seen: set = set()
    first = [Output(None, output_name="a"), AssetCheckResult(asset_key=AssetKey("a"), check_name="c", passed=True)]
    second = [Output(None, output_name="a"), Output(None, output_name="b"),
              AssetCheckResult(asset_key=AssetKey("a"), check_name="c", passed=True)]
    got = list(dbt_marts._build(None, _Dbt(first), ["build"], seen))
    got += list(dbt_marts._build(None, _Dbt(second), ["build"], seen))
    assert [getattr(e, "output_name", None) or e.check_name for e in got] == ["a", "c", "b"]


def test_dbt_tests_no_longer_block_the_step():
    """A blocking check is what took the publish, and every dataset, down."""
    for spec in dbt_marts.dbt_marts.check_specs:
        assert not spec.blocking, spec.name


# --- the publish ----------------------------------------------------------------

@pytest.fixture
def warehouse_file(tmp_path):
    path = str(tmp_path / "datalake.duckdb")
    build_marts(path)
    return path


def test_a_held_back_mart_is_served_from_the_previous_copy(warehouse_file, tmp_path):
    target = str(tmp_path / "serving.duckdb")
    serving.publish(warehouse_file, target)
    con = duckdb.connect(warehouse_file)
    before = con.execute("SELECT count(*) FROM marts.fct_jellyfin_playback").fetchone()[0]
    con.execute("INSERT INTO marts.fct_jellyfin_playback SELECT * FROM marts.fct_jellyfin_playback")
    con.execute("CREATE OR REPLACE TABLE marts.fct_llm_call AS SELECT * FROM marts.fct_llm_call")
    con.close()

    serving.publish(warehouse_file, target, keep_previous=frozenset({"fct_jellyfin_playback"}))
    con = duckdb.connect(target, read_only=True)
    assert con.execute("SELECT count(*) FROM marts.fct_jellyfin_playback").fetchone()[0] == before
    con.close()


def test_a_held_back_mart_with_no_previous_copy_refuses_the_publish(warehouse_file, tmp_path):
    """Leaving it out would break the semantic layer; publishing it unchecked could
    serve exactly the rows its test refused. Readers keep the copy they have."""
    with pytest.raises(RuntimeError):
        serving.publish(warehouse_file, str(tmp_path / "s.duckdb"), keep_previous=frozenset({"fct_jellyfin_playback"}))


def test_publishing_with_a_held_back_mart_writes_no_generation_marker(warehouse_file, tmp_path, monkeypatch):
    target = tmp_path / "serving.duckdb"
    serving.publish(warehouse_file, str(target))
    monkeypatch.setattr(serving.rebuild_state, "marts_generation", lambda _path: "gen-1")
    serving.publish_if_changed(warehouse_file, str(target), keep_previous=frozenset({"fct_jellyfin_playback"}))
    assert not (tmp_path / "serving.duckdb.generation").exists()
    serving.publish_if_changed(warehouse_file, str(target))
    assert (tmp_path / "serving.duckdb.generation").read_text() == "gen-1"


# --- long playback sessions -----------------------------------------------------

def _session(duration, extracted):
    return {
        "started_at": datetime.datetime(2026, 11, 9, 18, 53, 40, tzinfo=UTC),
        "user_id": "u1", "user_name": "maman", "item_id": "frank", "item_type": "Movie",
        "item_name": "Frankenstein", "series_name": None, "playback_method": "DirectPlay",
        "client_name": "Android TV", "device_name": "TV", "play_duration_seconds": duration,
    }, extracted


def test_a_long_session_gets_its_final_duration(tmp_path):
    """Frankenstein, 9 Nov 2026: last hourly read 7,912 s, real duration 9,170 s."""
    lake = LakeStorage(local_root=str(tmp_path / "lake"))
    hour = datetime.datetime(2026, 11, 9, 18, tzinfo=UTC)
    row, at = _session(7912, datetime.datetime(2026, 11, 9, 21, 5, tzinfo=UTC))
    assert _settle_playback_hour(lake, hour, [row], at)
    row, at = _session(9170, datetime.datetime(2026, 11, 10, 8, 20, tzinfo=UTC))
    assert _settle_playback_hour(lake, hour, [row], at)
    table = lake.read_table(f"{PLAYBACK_PREFIX}/partition_hour=2026-11-09T18:00:00/data.parquet")
    assert table.column("play_duration_seconds").to_pylist() == [9170]
    assert table.schema.names == _PLAYBACK_SCHEMA.names


def test_an_unchanged_hour_is_not_rewritten(tmp_path):
    """Rewriting it would make every analytics run rebuild the playback marts."""
    lake = LakeStorage(local_root=str(tmp_path / "lake"))
    hour = datetime.datetime(2026, 11, 9, 18, tzinfo=UTC)
    row, at = _session(9170, datetime.datetime(2026, 11, 10, 8, 20, tzinfo=UTC))
    assert _settle_playback_hour(lake, hour, [row], at)
    row, at = _session(9170, datetime.datetime(2026, 11, 10, 10, 20, tzinfo=UTC))
    assert not _settle_playback_hour(lake, hour, [row], at)


# --- memory ---------------------------------------------------------------------

def test_every_connection_is_bounded(tmp_path, monkeypatch):
    from homelab_datalake import duck

    monkeypatch.setattr(duck, "TEMP_DIRECTORY", str(tmp_path / "spill"))
    con = duck.connect()
    limit = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
    temp = con.execute("SELECT current_setting('temp_directory')").fetchone()[0]
    con.close()
    value, unit = limit.split()
    assert unit == "GiB" and float(value) < 2, limit
    assert temp == str(tmp_path / "spill")


def test_a_read_only_mount_still_connects(tmp_path, monkeypatch):
    from homelab_datalake import duck

    blocked = tmp_path / "ro"
    blocked.mkdir()
    blocked.chmod(0o500)
    monkeypatch.setattr(duck, "TEMP_DIRECTORY", str(blocked / "spill"))
    try:
        duck.connect().close()
    finally:
        blocked.chmod(0o700)


# --- publishing without holding the table ---------------------------------------

def test_a_streamed_publish_is_byte_identical_run_to_run_and_to_the_old_writer(tmp_path):
    """The bucket is versioned: changed bytes on an unchanged mart are a new version
    every hour. A mart under one batch must also match what write_table produced, or
    the switch to streaming rewrites every object once."""
    from homelab_datalake.assets.publish import PUBLISH_BATCH_ROWS

    lake = LakeStorage(local_root=str(tmp_path / "lake"))
    con = duckdb.connect()
    con.execute("CREATE TABLE t AS SELECT range AS id, 'host-' || (range % 7) AS host FROM range(5000)")
    old = lake.write_table("old/data.parquet", con.execute("SELECT * FROM t").to_arrow_table())
    first, rows = lake.write_parquet_batches(
        "new/data.parquet", con.execute("SELECT * FROM t").to_arrow_reader(PUBLISH_BATCH_ROWS), str(tmp_path / "spill")
    )
    root = tmp_path / "lake"
    assert rows == 5000 and first == old
    assert (root / "new/data.parquet").read_bytes() == (root / "old/data.parquet").read_bytes()
    again, _ = lake.write_parquet_batches(
        "new/data.parquet", con.execute("SELECT * FROM t").to_arrow_reader(PUBLISH_BATCH_ROWS), str(tmp_path / "spill")
    )
    assert again == first


# --- runs that died with the container ------------------------------------------

def _proc(tmp_path, cmdline=b"/usr/local/bin/python3.12\0/usr/local/bin/dagster-daemon\0run\0", start_ticks=360000, btime=1795000000):
    root = tmp_path / "proc"
    (root / "1").mkdir(parents=True)
    (root / "1" / "cmdline").write_bytes(cmdline)
    fields = ["S"] + ["0"] * 18 + [str(start_ticks)] + ["0"] * 10
    (root / "1" / "stat").write_text("1 (dagster daemon) " + " ".join(fields))
    (root / "stat").write_text(f"cpu  1 2 3\nbtime {btime}\n")
    return str(root)


def test_the_container_start_comes_from_pid_1(tmp_path):
    import os

    from homelab_datalake import orphans

    started = orphans.container_started_at(_proc(tmp_path))
    assert started == 1795000000 + 360000 / os.sysconf("SC_CLK_TCK")


def test_outside_the_daemon_nothing_is_an_orphan(tmp_path):
    from homelab_datalake import orphans

    assert orphans.container_started_at(_proc(tmp_path, cmdline=b"dagster-webserver\0")) is None


def test_only_runs_older_than_the_container_are_orphans():
    """16 Nov 2026: a run STARTED before a restart held the analytics queue for days."""
    from homelab_datalake import orphans

    started = 1795300000.0
    before = SimpleNamespace(start_time=started - 3600)
    racing = SimpleNamespace(start_time=started - 5)
    after = SimpleNamespace(start_time=started + 60)
    unknown = SimpleNamespace(start_time=None)
    assert orphans.orphaned([before, racing, after, unknown], started) == [before]


# --- bounded concurrency and schema contracts (27 Nov 2026 incident) ------------

def test_dagster_yaml_bounds_concurrent_runs_and_queues():
    """23-27 Nov 2026: 7 concurrent ai_platform_window runs + 05:10 burst OOM-killed
    the 8 GB daemon container every morning. Concurrency must stay bounded by queue."""
    from pathlib import Path

    import yaml

    cfg = yaml.safe_load((Path(__file__).resolve().parents[1] / "dagster.yaml").read_text())
    coord = cfg["run_coordinator"]["config"]
    assert coord["max_concurrent_runs"] <= 4
    limits = {(e["key"], e["value"]): e["limit"] for e in coord["tag_concurrency_limits"]}
    assert limits[("datalake/queue", "analytics")] == 1
    assert limits[("datalake/queue", "ai_platform")] == 1
    assert limits[("datalake/queue", "heavy_ingest")] == 1
    assert limits[("datalake/queue", "partition_ingest")] <= 2


def test_ai_platform_jobs_serialize_in_process_on_shared_queue():
    """ai_platform_window, snapshot, and sweep must share the limit-1 ai_platform queue
    and run in-process so they stay within datalake_ro CONNECTION LIMIT 3 and 8 GB RAM."""
    import shutil

    if shutil.which("dbt") is None:
        pytest.skip("definitions requires dbt on PATH")

    from dagster import in_process_executor

    from homelab_datalake.definitions import (
        ai_platform_snapshot_job,
        ai_platform_sweep_job,
        ai_platform_window_job,
    )

    for job in (ai_platform_snapshot_job, ai_platform_window_job, ai_platform_sweep_job):
        assert job.tags.get("datalake/queue") == "ai_platform", job.name
        assert "dagster/max_runtime" in job.tags, job.name
        assert job.executor_def is in_process_executor, job.name


def test_camera_event_lifecycle_accepts_observed():
    """26 Nov 2026: homelab_camera added lifecycle='observed' for DVR-reviewed outage
    recovery anchors; fct_camera_event must accept it rather than failing analytics_hourly."""
    from pathlib import Path

    import yaml

    marts = yaml.safe_load(
        (Path(__file__).resolve().parents[1] / "dbt/models/marts/_marts.yml").read_text()
    )
    cam = next(m for m in marts["models"] if m["name"] == "fct_camera_event")
    lifecycle = next(c for c in cam["columns"] if c["name"] == "lifecycle")
    accepted = next(t["accepted_values"]["values"] for t in lifecycle["tests"] if isinstance(t, dict) and "accepted_values" in t)
    assert set(accepted) >= {"confirmed", "dismissed", "candidate", "observed"}


def test_settle_search_hour_fills_missing_and_skips_unchanged(tmp_path):
    """28 Nov 2026: a 3h50m DNS outage outlasted jellyfin_searches' 3-hour window.
    The 48-hour recent sweep must backfill missing hours (even quiet ones), merge late
    arrivals, and leave already-current hours untouched."""
    from homelab_datalake.assets.jellyfin import (
        SEARCH_RESULTS_PREFIX,
        SEARCHES_PREFIX,
        _settle_search_hour,
    )

    lake = LakeStorage(local_root=str(tmp_path / "lake"))
    hour = datetime.datetime(2026, 11, 28, 15, tzinfo=UTC)
    t1 = datetime.datetime(2026, 11, 28, 19, 25, tzinfo=UTC)
    t2 = datetime.datetime(2026, 11, 28, 21, 25, tzinfo=UTC)

    # 1. Missing quiet hour -> written once, then skipped on re-read.
    assert _settle_search_hour(lake, hour, [], [], t1) is True
    assert lake.holds_parquet(f"{SEARCHES_PREFIX}/partition_hour=2026-11-28T15:00:00")
    assert lake.holds_parquet(f"{SEARCH_RESULTS_PREFIX}/partition_hour=2026-11-28T15:00:00")
    assert _settle_search_hour(lake, hour, [], [], t2) is False

    # 2. New entry arrives -> merged and rewritten; identical re-read -> skipped.
    entry = {"id": 42, "searched_at": datetime.datetime(2026, 11, 28, 15, 12, tzinfo=UTC), "query": "matrix"}
    result = {"search_id": 42, "searched_at": datetime.datetime(2026, 11, 28, 15, 12, tzinfo=UTC), "position": 0, "name": "The Matrix"}
    assert _settle_search_hour(lake, hour, [entry], [result], t2) is True
    assert _settle_search_hour(lake, hour, [entry], [result], t2 + datetime.timedelta(hours=2)) is False

    table = lake.read_table(f"{SEARCHES_PREFIX}/partition_hour=2026-11-28T15:00:00/data.parquet")
    assert table.column("id").to_pylist() == [42]


def test_jellyfin_searches_recent_schedule_is_running_and_in_process():
    import shutil

    if shutil.which("dbt") is None:
        pytest.skip("definitions requires dbt on PATH")

    from dagster import DefaultScheduleStatus, in_process_executor

    from homelab_datalake.definitions import (
        defs,
        jellyfin_searches_recent_job,
        jellyfin_searches_recent_schedule,
    )

    assert jellyfin_searches_recent_job.executor_def is in_process_executor
    assert jellyfin_searches_recent_job.tags.get("datalake/queue") == "partition_ingest"
    assert jellyfin_searches_recent_schedule.default_status is DefaultScheduleStatus.RUNNING
    repo = defs.get_repository_def()
    assert repo.has_job("jellyfin_searches_recent")
    assert "jellyfin_searches_recent_schedule" in {s.name for s in repo.schedule_defs}
