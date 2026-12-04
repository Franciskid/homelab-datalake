"""Loading the lake into DuckDB, and publishing what the serving layer reads.

The DuckDB file is a build artefact, not a source of truth. If it is lost, this
asset plus `dbt build` reconstructs it from the Parquet in the lake. That is what
sets the backup policy: the bucket is backed up, the warehouse is not.

Each raw table is its own asset rather than one asset called "the warehouse". That
is not decoration: dbt already declares `source('raw', 'camera_events')` in YAML, and
naming the same thing on the Dagster side is what joins the two graphs. The lineage
then runs unbroken from a Parquet partition, through the raw table, into staging and
out to a mart -- so "what feeds this number" is a question the UI answers, rather
than one somebody answers by reading two projects side by side.
"""

import hashlib
import os
import time
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow as pa
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    Failure,
    MaterializeResult,
    MetadataValue,
    Output,
    asset,
    multi_asset,
)

from homelab_datalake import build_report, duck, layout, rebuild_state, serving
from homelab_datalake.assets.ai_platform import ai_platform_asset_by_table
from homelab_datalake.assets.camera import (
    _ANNOTATION_SCHEMA,
    _CLIP_SCHEMA,
    _EVENT_SCHEMA,
    _LOG_SCHEMA,
    _OBSERVABILITY_SCHEMA,
    _ZONE_SCHEMA,
    ANNOTATION_PREFIX,
    CLIP_PREFIX,
    EVENT_PREFIX,
    LOG_PREFIX,
    OBSERVABILITY_PREFIX,
    ZONE_PREFIX,
    camera_annotations_raw,
    camera_events_raw,
    camera_observability_raw,
    camera_zones_raw,
)
from homelab_datalake.assets.dbt_marts import dbt_marts
from homelab_datalake.assets.jellyfin import (
    _ACTIVITY_SCHEMA,
    _GENRE_SCHEMA,
    _LIBRARY_ITEMS_SCHEMA,
    _PEOPLE_SCHEMA,
    _PLAYBACK_SCHEMA,
    _SEARCH_RESULT_SCHEMA,
    _SEARCH_SCHEMA,
    _STREAM_SCHEMA,
    _TITLE_SCHEMA,
    _USERS_SCHEMA,
    ACTIVITY_PREFIX,
    GENRE_PREFIX,
    LIBRARY_ITEMS_PREFIX,
    PEOPLE_PREFIX,
    PLAYBACK_PREFIX,
    SEARCH_RESULTS_PREFIX,
    SEARCHES_PREFIX,
    STREAM_PREFIX,
    TITLE_PREFIX,
    USERS_PREFIX,
    jellyfin_activity_raw,
    jellyfin_library_items_raw,
    jellyfin_library_raw,
    jellyfin_playback_raw,
    jellyfin_searches_raw,
    jellyfin_users_raw,
)
from homelab_datalake.assets.litellm_spend import _SCHEMA as SPEND_SCHEMA
from homelab_datalake.assets.litellm_spend import SPEND_PREFIX, litellm_spend_raw
from homelab_datalake.assets.npm_access import (
    _REJECT_SCHEMA,
    RAW_PREFIX,
    REJECT_PREFIX,
    mcp_api_access_raw,
    npm_access_raw,
)
from homelab_datalake.assets.npm_access import _SCHEMA as ACCESS_SCHEMA
from homelab_datalake.assets.tmdb import _SCHEMA as _TMDB_SCHEMA
from homelab_datalake.assets.tmdb import TMDB_PREFIX, tmdb_titles_raw
from homelab_datalake.assets.warehouse_added_sources import ADDED_SOURCES
from homelab_datalake.mcp import semantic
from homelab_datalake.parsing.ai_platform_registry import MODE_WINDOW as _AI_PLATFORM_WINDOW
from homelab_datalake.parsing.ai_platform_registry import REGISTRY as _AI_PLATFORM_REGISTRY
from homelab_datalake.parsing.ai_platform_types import arrow_schema_for as _ai_platform_schema
from homelab_datalake.resources import LakeStorage

# Resolved to an absolute path once, here, and written back to the environment.
#
# dbt reads DUCKDB_PATH out of the environment itself, and dagster-dbt runs it with
# the dbt project as its working directory -- so a relative path means Dagster opens
# ./warehouse/datalake.duckdb and dbt opens ./dbt/warehouse/datalake.duckdb. Two
# files, no error: dbt cheerfully creates its own empty one and then fails to find a
# source table, which reads as a broken model rather than a path problem. Normalising
# once removes the possibility rather than documenting it.
DUCKDB_PATH = str(Path(os.environ.get("DUCKDB_PATH", "warehouse/datalake.duckdb")).resolve())
os.environ["DUCKDB_PATH"] = DUCKDB_PATH

# The asset key for a dbt source is ["raw", <table>], so these keys are what connect
# the two graphs. Change one and the dbt models silently detach from what feeds them,
# which is why the names live in one list rather than being spelled out twice.
#
# `upstream` is a tuple here for the two npm_access entries because two assets now
# write into that one lake prefix: npm_access_raw (fraserv, amb) and
# mcp_api_access_raw (mcp-api, its own partitions -- see that module's docstring).
# Both must be deps, or the asset graph would show raw.npm_access depending on only
# one of the two things that actually feed it.
_SOURCES = (
    ("npm_access", RAW_PREFIX, ACCESS_SCHEMA, (npm_access_raw, mcp_api_access_raw),
     ("One row per HTTP request seen by an Nginx Proxy Manager instance, or by "
      "mcp.ai.fraserv.fr's own access log under host_source='mcp-api'.")),
    ("npm_access_rejects", REJECT_PREFIX, _REJECT_SCHEMA, (npm_access_raw, mcp_api_access_raw),
     ("Lines no log format matched, kept with their text. The reject rate is a "
      "data-quality signal, so these are never dropped.")),
    ("litellm_spend", SPEND_PREFIX, SPEND_SCHEMA, litellm_spend_raw,
     "One row per LLM call. Prompt and completion payloads are never selected."),
    ("jellyfin_titles", TITLE_PREFIX, _TITLE_SCHEMA, jellyfin_library_raw,
     "One row per film per snapshot date. No paths, no playback history."),
    ("jellyfin_title_genres", GENRE_PREFIX, _GENRE_SCHEMA, jellyfin_library_raw,
     "Title-to-genre pairs, kept separate because a title has many genres."),
    ("jellyfin_title_streams", STREAM_PREFIX, _STREAM_SCHEMA, jellyfin_library_raw,
     "One row per media stream: every audio, video and subtitle track."),
    ("jellyfin_title_people", PEOPLE_PREFIX, _PEOPLE_SCHEMA, jellyfin_library_raw,
     "Cast and crew credits. Public film metadata, not library users."),
    ("jellyfin_playback", PLAYBACK_PREFIX, _PLAYBACK_SCHEMA, jellyfin_playback_raw,
     ("Every Playback Reporting plugin row: who watched what, for how long the "
      "player was open.")),
    ("jellyfin_activity", ACTIVITY_PREFIX, _ACTIVITY_SCHEMA, jellyfin_activity_raw,
     ("The server activity log: sign-ins, playback starts and stops, library and "
      "account changes.")),
    ("jellyfin_users", USERS_PREFIX, _USERS_SCHEMA, jellyfin_users_raw,
     "Daily snapshot of the account list, name and two flags only."),
    ("jellyfin_library_items", LIBRARY_ITEMS_PREFIX, _LIBRARY_ITEMS_SCHEMA,
     jellyfin_library_items_raw,
     ("Daily snapshot of everything in the library that is not a movie: series, "
      "seasons, episodes, box sets and other videos.")),
    ("jellyfin_searches", SEARCHES_PREFIX, _SEARCH_SCHEMA, jellyfin_searches_raw,
     ("Every search request the AI Search plugin logged: Jellyfin's own search "
      "endpoints and the plugin's own AI popup searches.")),
    ("jellyfin_search_results", SEARCH_RESULTS_PREFIX, _SEARCH_RESULT_SCHEMA,
     jellyfin_searches_raw, "One row per result a logged search returned."),
    ("camera_events", EVENT_PREFIX, _EVENT_SCHEMA, camera_events_raw,
     "Attention events. Not final when first written: vision analysis lands later."),
    ("camera_clips", CLIP_PREFIX, _CLIP_SCHEMA, camera_events_raw,
     "Clip metadata. No paths, playlists or thumbnails."),
    ("camera_logs", LOG_PREFIX, _LOG_SCHEMA, camera_events_raw,
     "Activity log entries, with the free text people wrote in them."),
    ("camera_zones", ZONE_PREFIX, _ZONE_SCHEMA, camera_zones_raw,
     "Zone and rule configuration per day, geometry included."),
    ("camera_observability", OBSERVABILITY_PREFIX, _OBSERVABILITY_SCHEMA,
     camera_observability_raw,
     "Spans where a zone could not be read, with the reason it could not."),
    ("camera_annotations", ANNOTATION_PREFIX, _ANNOTATION_SCHEMA, camera_annotations_raw,
     "Notes and marks left against a clip or an event."),
    ("tmdb_titles", TMDB_PREFIX, _TMDB_SCHEMA, tmdb_titles_raw,
     ("Budget, revenue, language and vote counts by TMDB id. Empty when no API key "
      "is configured, which leaves the library marts' enrichment columns null.")),
    # The AI platform's 52 tables, generated from the registry rather than typed out
    # a third time -- layout.py already generates its dataset registrations the same
    # way, from the same registry, so all three (registry, lake layout, warehouse
    # load) can never name a table three different ways.
    *(
        (
            spec.table_name,
            layout.prefix(spec.table_name),
            _ai_platform_schema(spec),
            ai_platform_asset_by_table[spec.table_name],
            spec.description,
        )
        for spec in _AI_PLATFORM_REGISTRY
    ),
)


# DuckDB types for the Arrow types these schemas use. Deliberately a small explicit
# map rather than a generic converter: an unmapped type should fail loudly at build
# time, not land in the warehouse as something surprising.
_DUCKDB_TYPES = {
    pa.date32(): "DATE",
    pa.string(): "VARCHAR",
    pa.int32(): "INTEGER",
    pa.int64(): "BIGINT",
    pa.float64(): "DOUBLE",
    pa.bool_(): "BOOLEAN",
    pa.timestamp("us", tz="UTC"): "TIMESTAMP WITH TIME ZONE",
    pa.timestamp("ms", tz="UTC"): "TIMESTAMP WITH TIME ZONE",
    pa.timestamp("s", tz="UTC"): "TIMESTAMP WITH TIME ZONE",
}


# The sources added on 2026-09-15 live in their own module and are appended here, so
# other branches adding to the tuple above merge cleanly. Lake-only datasets are
# deliberately absent -- see test_warehouse_tables.py.
_SOURCES = (*_SOURCES, *ADDED_SOURCES)


# A window table's row lands under the day of its change column, and only the trailing
# window is ever re-read. A row touched after that window lands under its new day while
# the old partition keeps the old copy, so the lake holds it twice. Conversation
# eca152f9, resumed after 19 days, failed the build every hour from 29 Oct 2026 and froze
# the serving copy for five days; media_items held 961 such rows. The lake keeps both
# copies. The warehouse keeps the newest, keyed on what actually makes a row current.
_LATEST_BY = {
    spec.table_name: (spec.primary_key, spec.change_column)
    for spec in _AI_PLATFORM_REGISTRY
    if spec.mode == _AI_PLATFORM_WINDOW
}


def load_statement(name: str, pattern: str) -> str:
    """CREATE TABLE for one source, reduced to the newest copy of a window table's rows."""
    safe_pattern = pattern.replace("'", "''")
    latest = ""
    if name in _LATEST_BY:
        key, change = _LATEST_BY[name]
        latest = (
            f' QUALIFY row_number() OVER (PARTITION BY "{key}" '
            f'ORDER BY "{change}" DESC NULLS LAST, dt DESC) = 1'
        )
    # The table names are module constants, never input. The glob is built from
    # configuration -- bucket name, local root -- so it is escaped rather than trusted:
    # a stray quote in an env var would otherwise end the string literal and change the
    # statement. union_by_name tolerates a partition written before a column existed,
    # which is the schema-evolution path.
    return (
        f"CREATE OR REPLACE TABLE raw.{name} AS "  # noqa: S608 - literal identifier
        f"SELECT * FROM read_parquet('{safe_pattern}', union_by_name=true){latest}"
    )


def load_table(con, lake: LakeStorage, name: str, prefix: str, schema: pa.Schema, log) -> None:
    """Load one source, or create it empty only when the lake really holds nothing for it.

    An outage used to read as nothing-landed-yet here: every raw table went empty on 25 Oct
    2026, dbt passed on them, and an empty serving copy went out twelve times.
    """
    pattern = lake.duckdb_scan_target(prefix)
    try:
        con.execute(load_statement(name, pattern))
    except duckdb.IOException:
        if lake.holds_parquet(prefix):
            raise
        log.warning(
            "no objects under %s; creating raw.%s empty with its declared schema", pattern, name,
        )
        con.execute(empty_table_ddl(f"raw.{name}", schema))
        return
    add_declared_columns(con, f"raw.{name}", schema, log)


def _prefix_url(lake: LakeStorage, prefix: str) -> str:
    """The front of every key `parquet_objects` returns for this prefix."""
    return f"s3://{lake.bucket}/{prefix}" if lake.uses_s3 else str((Path(lake.local_root) / prefix).resolve())


def _sql_list(values) -> str:
    return "[" + ", ".join("'" + v.replace("'", "''") + "'" for v in values) + "]"


def object_row_counts(con, objects) -> dict[str, int]:
    """Rows in each Parquet object, from its footer: no data is read."""
    if not objects:
        return {}
    return dict(con.execute(
        f"SELECT file_name, num_rows FROM parquet_file_metadata({_sql_list(sorted(objects))})"  # noqa: S608
    ).fetchall())


def _hive_values(prefix_url: str, obj: str) -> list[tuple[str, str]] | None:
    """The `column=value` directories between a prefix and an object, or None if there are none."""
    parts = obj[len(prefix_url):].strip("/").split("/")[:-1]
    pairs = [tuple(part.split("=", 1)) for part in parts]
    if not pairs or any(len(pair) != 2 for pair in pairs):
        return None
    return pairs


def load_changed_partitions(
    con, name: str, prefix_url: str, now: dict[str, str], before: dict[str, tuple[str, int]], log,
) -> dict[str, tuple[str, int]] | None:
    """Replace only the partitions whose objects changed. None when it cannot be done safely.

    npm_access is 57M rows in 321 objects; an hour adds or replaces one or two. Reloading
    all of it to take in those was most of warehouse_tables' 3.5 to 6.5 minutes. The rows
    of a changed partition are found by its hive values (`host=x/dt=y`), deleted, and its
    current objects read in. The table must then hold exactly as many rows as the footers
    of all its objects say, or the change is rolled back and the caller reloads it whole.
    """
    changed = {obj for obj in now if before.get(obj, ("",))[0] != now[obj]} | (before.keys() - now.keys())
    if not changed:
        return {obj: (now[obj], before[obj][1]) for obj in now}
    partitions = {}
    for obj in changed:
        values = _hive_values(prefix_url, obj)
        if values is None:
            return None
        partitions[obj.rsplit("/", 1)[0]] = values
    added = [obj for obj in now if obj.rsplit("/", 1)[0] in partitions]
    counts = object_row_counts(con, added)
    after = {
        obj: (now[obj], counts[obj] if obj in counts else before[obj][1]) for obj in now
    }
    # Compared as the column's own type: a TIMESTAMP partition is `2026-12-04T19:00:00`
    # in its path and `2026-12-04 19:00:00` as text, so a text comparison matched
    # nothing for jellyfin_searches (4 Dec 2026), and the row count caught it.
    types = dict(con.execute(
        "SELECT column_name, data_type FROM duckdb_columns() WHERE schema_name = 'raw' AND table_name = ?",
        [name],
    ).fetchall())
    if any(column not in types for values in partitions.values() for column, _ in values):
        return None
    con.execute("BEGIN")
    try:
        for values in partitions.values():
            where = " AND ".join(f'"{column}" = CAST(? AS {types[column]})' for column, _ in values)
            con.execute(f"DELETE FROM raw.{name} WHERE {where}", [v for _, v in values])  # noqa: S608
        if added:
            con.execute(
                f"INSERT INTO raw.{name} BY NAME SELECT * FROM read_parquet("  # noqa: S608
                f"{_sql_list(added)}, union_by_name=true, hive_partitioning=true)"
            )
        held = con.execute(f"SELECT count(*) FROM raw.{name}").fetchone()[0]  # noqa: S608
        expected = sum(count for _, count in after.values())
        if held != expected:
            log.warning("raw.%s: %d rows after a partial load, %d expected; reloading it whole",
                        name, held, expected)
            con.execute("ROLLBACK")
            return None
        con.execute("COMMIT")
    except duckdb.Error as error:
        con.execute("ROLLBACK")
        log.warning("raw.%s: partial load failed (%s); reloading it whole", name, str(error)[:200])
        return None
    log.info("raw.%s: replaced %d of %d partitions", name, len(partitions),
             len({obj.rsplit("/", 1)[0] for obj in now}))
    return after


def add_declared_columns(con, table: str, schema: pa.Schema, log) -> None:
    """Add, as NULL, every declared column no landed partition holds yet.

    union_by_name reads a column only if some object has it. A column added to a source
    is in no object until that source lands again -- the next day for a window table,
    the next Sunday's sweep for an old partition -- and a model naming it fails to
    bind until then. Present in the table, it reads as unknown for the rows landed
    before it existed, which is what it is.
    """
    schema_name, table_name = table.split(".")
    present = {
        column for (column,) in con.execute(
            "SELECT column_name FROM duckdb_columns() WHERE schema_name = ? AND table_name = ?",
            [schema_name, table_name],
        ).fetchall()
    }
    for declared in schema:
        if declared.name not in present:
            log.info("%s: no landed object has %s yet; adding it as NULL", table, declared.name)
            con.execute(
                f'ALTER TABLE {table} ADD COLUMN "{declared.name}" {_duckdb_type(declared.type)}'
            )


def empty_table_ddl(table: str, schema: pa.Schema) -> str:
    """CREATE TABLE for a source with no landed partitions yet.

    An empty table with the *right columns* rather than a placeholder, because dbt
    reads column names at compile time: a stand-in table fails the whole build with a
    binder error that says nothing about the real cause, which is simply that nothing
    has landed. This happens on a fresh deployment and in CI, where the LiteLLM source
    has no database to read.
    """
    columns = ", ".join(f'"{f.name}" {_duckdb_type(f.type)}' for f in schema)
    return f"CREATE OR REPLACE TABLE {table} ({columns})"


def _duckdb_type(dtype: pa.DataType) -> str:
    """One Arrow type as DuckDB spells it, structs and lists included.

    The scalar map stays explicit so an unmapped type fails loudly rather than landing
    as something surprising. Structs and lists are built recursively from it, because
    writing `STRUCT(person BIGINT, ...)` out by hand in a second place is how the
    declared shape and the real one drift apart -- which is the failure this whole
    module exists to prevent.
    """
    if pa.types.is_struct(dtype):
        fields = ", ".join(f'"{f.name}" {_duckdb_type(f.type)}' for f in dtype)
        return f"STRUCT({fields})"
    if pa.types.is_list(dtype):
        return f"{_duckdb_type(dtype.value_type)}[]"
    return _DUCKDB_TYPES[dtype]


LOAD_RETRY_SECONDS = 20


def connect() -> duckdb.DuckDBPyConnection:
    """Open the warehouse with its session timezone pinned to UTC.

    Casting a TIMESTAMP WITH TIME ZONE to a date renders it in the session
    timezone, so without this a request logged at 23:30 UTC lands on the next day
    on a Europe/Paris machine. Rows would then be assigned to different partitions
    depending on who ran the job, which breaks idempotency. dbt pins the same
    setting in profiles.yml; both connections must agree.
    """
    Path(DUCKDB_PATH).parent.mkdir(parents=True, exist_ok=True)
    con = duck.connect(DUCKDB_PATH)
    con.execute("SET TimeZone='UTC';")
    return con


@multi_asset(
    specs=[
        AssetSpec(
            key=AssetKey(["raw", name]),
            deps=list(upstream) if isinstance(upstream, tuple) else [upstream],
            group_name="warehouse",
            description=description,
            kinds={"duckdb"},
        )
        for name, _prefix, _schema, upstream, description in _SOURCES
    ],
    # Not subsettable: which sources are reloaded is decided by what changed in the lake,
    # not by what was selected.
    can_subset=False,
)
def warehouse_tables(context: AssetExecutionContext, lake: LakeStorage):
    """Every landed partition, read from the lake into DuckDB under `raw`.

    A table is replaced only when its objects in the lake changed, and all of them are
    replaced once a day (see rebuild_state), so the warehouse cannot drift from object
    storage for long: it holds what the lake holds, newest copy of a window table's row
    only, or the run fails.
    """
    build_report.reset(context.run_id)
    with connect() as con:
        lake.configure_duckdb(con)
        con.execute("CREATE SCHEMA IF NOT EXISTS raw;")
        full = rebuild_state.begin_load(
            con,
            code=rebuild_state.code_version(),
            now=datetime.now(UTC),
            forced=context.run.tags.get(rebuild_state.FULL_REBUILD_TAG) == "true",
        )
        known = rebuild_state.loaded(con)
        existing = {
            table for (table,) in con.execute(
                "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'raw'"
            ).fetchall()
        }

        counts: dict[str, int] = {}
        reloaded: set[str] = set()
        failed: list[dict[str, str]] = []
        for name, prefix, schema, _upstream, _description in _SOURCES:
            # One source that will not load costs that source, not the run. Its table
            # keeps the last good load (CREATE OR REPLACE either finishes or leaves the
            # old table), it is not recorded as loaded, so the next run tries again, and
            # analytics_build_health fails the run once everything else is published.
            try:
                objects = lake.parquet_objects(prefix)
                current = rebuild_state.fingerprint(
                    hashlib.sha256("\n".join(sorted(f"{k} {v}" for k, v in objects.items())).encode()).hexdigest(),
                    load_statement(name, lake.duckdb_scan_target(prefix)),
                )
                if known.get(name) != current or name not in existing:
                    after = None
                    before = rebuild_state.loaded_objects(con, name)
                    if name in existing and before and objects and name not in _LATEST_BY:
                        after = load_changed_partitions(
                            con, name, _prefix_url(lake, prefix), objects, before, context.log,
                        )
                    if after is None:
                        rebuild_state.forget_objects(con, name)
                        try:
                            load_table(con, lake, name, prefix, schema, context.log)
                        except Exception:  # noqa: BLE001 - retried once, then the outer handler records it
                            # Once, after a pause. An ingest rewriting an hour of the same
                            # prefix while this reads it fails the read with whatever
                            # half-written bytes it got (21 Nov 2026, 22:05: the hourly
                            # playback ingest under a late analytics run). The next read
                            # sees whole objects.
                            context.log.warning("raw.%s failed to load; retrying once in 20 s", name)
                            time.sleep(LOAD_RETRY_SECONDS)
                            load_table(con, lake, name, prefix, schema, context.log)
                        if name not in _LATEST_BY:
                            # Window tables keep one copy of a row out of several objects,
                            # so their row count is not their objects'; they reload whole.
                            footers = object_row_counts(con, objects)
                            after = {obj: (objects[obj], footers[obj]) for obj in objects if obj in footers}
                    if after:
                        rebuild_state.record_objects(con, name, after)
                    rebuild_state.record_loaded(con, name, current)
                    reloaded.add(name)
            except Exception as error:
                context.log.exception("raw.%s did not load; keeping its previous table", name)
                failed.append({"stage": "load", "name": f"raw.{name}", "detail": str(error)[:300]})
                if name not in existing:
                    # dbt binds column names at compile time, so a source with no table
                    # at all would fail every model, not just its own.
                    con.execute(empty_table_ddl(f"raw.{name}", schema))
            table = f"raw.{name}"
            counts[name] = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]  # noqa: S608
        if failed:
            build_report.record(context.run_id, failed)
        context.log.info(
            "%s: reloaded %d of %d raw tables: %s",
            "full rebuild" if full else "partial rebuild",
            len(reloaded), len(_SOURCES), sorted(reloaded),
        )

        partitions = (
            con.execute("SELECT count(DISTINCT (dt, host_source)) FROM raw.npm_access").fetchone()[0]
            if counts["npm_access"]
            else 0
        )

    for name, prefix, _schema, _upstream, _description in _SOURCES:
        metadata = {
            "rows": counts[name],
            "source": MetadataValue.path(lake.duckdb_scan_target(prefix)),
            "warehouse": MetadataValue.path(DUCKDB_PATH),
            "reloaded": name in reloaded,
        }
        if name == "npm_access":
            metadata["partitions_loaded"] = partitions
        yield MaterializeResult(asset_key=AssetKey(["raw", name]), metadata=metadata)


CHECK_SEMANTIC_COVERAGE = "semantic_layer_covers_the_marts"


@asset(
    deps=[dbt_marts],
    group_name="warehouse",
    compute_kind="duckdb",
    description=(
        "Publishes the marts to a separate read-only file for the MCP layer. Depends "
        "on the dbt models, so a failed build never reaches readers -- they keep "
        "serving the previous copy rather than half a rebuild."
    ),
    check_specs=[
        AssetCheckSpec(
            name=CHECK_SEMANTIC_COVERAGE,
            asset="warehouse_serving",
            description=(
                "Fails when a mart holds a column the semantic layer neither exposes "
                "nor declares it is leaving out. `serving.publish` already refuses a "
                "copy where an expression no longer binds, which catches a *renamed* "
                "column. Nothing catches an *added* one: every expression still binds, "
                "and the new column is simply invisible to every caller. That is not "
                "hypothetical -- fct_camera_event grew to 78 columns while the layer "
                "went on describing a table whose finest resolution was an hour "
                "bucket, and an agent asked for exact times read that, believed it, "
                "and delivered something else."
            ),
        ),
    ],
)
def warehouse_serving(context: AssetExecutionContext) -> Output[dict]:
    held = build_report.read(context.run_id)["quarantined"]
    if held:
        context.log.warning("serving these from the previous copy, their own tests failed: %s", held)
    published, replaced = serving.publish_if_changed(DUCKDB_PATH, keep_previous=frozenset(held))
    context.log.info(
        "%s %d tables, %d rows, %.1f MB at %s%s",
        "published" if replaced else "no mart changed, kept",
        len(published.tables), published.rows, published.bytes_written / 1e6, published.path,
        f" ({published.partitions_replaced} partitions replaced in place)" if published.incremental else "",
    )

    # Read the copy that was just published, not the build database: the question is
    # what a caller can see, and the caller reads the serving file.
    con = serving.connect(published.path)
    try:
        drifted = semantic.coverage(con)
    finally:
        con.close()

    yield Output(
        {"tables": published.tables, "rows": published.rows},
        metadata={
            "tables": len(published.tables),
            "rows": published.rows,
            "size_mb": round(published.bytes_written / 1e6, 2),
            "replaced": replaced,
            "held_back": MetadataValue.text(", ".join(held) or "none"),
            "path": MetadataValue.path(published.path),
            "published": MetadataValue.text(", ".join(published.tables)),
        },
    )
    yield AssetCheckResult(
        check_name=CHECK_SEMANTIC_COVERAGE,
        passed=not drifted,
        severity=AssetCheckSeverity.WARN,
        metadata={
            "datasets_with_unexposed_columns": len(drifted),
            "detail": MetadataValue.text(
                "\n".join(f"{name}: {', '.join(cols)}" for name, cols in drifted.items())
                or "every mart column is exposed or declared."
            ),
        },
        description=(
            "Add each column to the dataset in mcp/semantic.py as a dimension, a "
            "measure or an attribute, or name it in `not_exposed` with the reason. "
            "A column in neither list is invisible to every caller, and a caller told "
            "the data does not exist will answer a different question instead."
        ),
    )



@asset(
    deps=[warehouse_serving],
    group_name="warehouse",
    compute_kind="python",
    description=(
        "The last step of analytics_hourly. Fails the run, after the healthy part has "
        "been published, when any raw load, dbt model or dbt test failed earlier in it, "
        "so a partial failure still raises an alert instead of passing quietly."
    ),
)
def analytics_build_health(context: AssetExecutionContext) -> MaterializeResult:
    report = build_report.read(context.run_id)
    if report["failures"]:
        raise Failure(
            description=build_report.summary(report),
            metadata={
                "failures": len(report["failures"]),
                "held_back": MetadataValue.text(", ".join(report["quarantined"]) or "none"),
            },
        )
    return MaterializeResult(metadata={"failures": 0})
