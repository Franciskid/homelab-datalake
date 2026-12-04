"""Writing the derived layers back into the lake as Parquet.

Without this the bucket holds only what was ingested, and every cleaned or
aggregated number lives in a DuckDB file that one process opens at a time. That is
enough for the MCP server, and not enough for anything else: a notebook, a BI tool
or another person cannot read it while the nightly build holds the write lock.

So the layers dbt produces are published back to object storage, where any engine
that reads Parquet can open them, in parallel, with no lock and no server:

    curated/  the cleaned and enriched records, one dataset per source
    marts/    the facts, dimensions and daily aggregates

Which tables go where, and which column they are partitioned on, is declared once in
homelab_datalake.layout. This module only moves the rows.

Two properties are worth naming, because they are why this is written the way it is.

**A published partition is replaced, never appended to.** Every partition is written
first, and only then is anything left over from a previous run removed. There is no
moment when the prefix is empty, so a reader that globs it during a rebuild sees the
previous partition or the new one, never nothing.

**The layer is rebuilt from the warehouse, not accumulated.** If a dbt model changes,
the next run republishes every partition it touches. The lake cannot drift into
holding a column definition nobody uses any more.
"""

# No `from __future__ import annotations` here. Dagster resolves the `context`
# annotation at decoration time to decide which context type an asset wants, and a
# string annotation makes that check fail with a message that says the type is wrong
# when the type is right.
import json
from dataclasses import dataclass
from pathlib import Path

import duckdb
from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    MaterializeResult,
    MetadataValue,
    multi_asset,
)

from homelab_datalake import duck, layout
from homelab_datalake.assets.warehouse import DUCKDB_PATH
from homelab_datalake.resources import LakeStorage

# Rows per Arrow batch and Parquet row group when publishing. Fixed, so the same rows
# encode to the same bytes every run.
PUBLISH_BATCH_ROWS = 262_144


@dataclass
class PublishedDataset:
    table: str
    prefix: str
    rows: int
    objects: int
    bytes_written: int
    removed: int
    written: int = 0


def resolve_schema(con: duckdb.DuckDBPyConnection, table: str) -> str:
    """The schema a dbt model actually landed in.

    dbt-duckdb prefixes the configured schema with the target's, so `marts` is
    really `main_marts`. Looking the table up in the catalogue rather than
    assembling the name means a target rename does not turn into a confusing
    "table not found" halfway through a publish.
    """
    rows = con.execute(
        "SELECT schema_name FROM duckdb_tables() "
        "WHERE table_name = ? AND database_name = current_database() "
        "UNION ALL SELECT schema_name FROM duckdb_views() "
        "WHERE view_name = ? AND database_name = current_database()",
        [table, table],
    ).fetchall()
    if not rows:
        raise RuntimeError(
            f"{table!r} is not in the warehouse. It is declared in "
            "homelab_datalake.layout, so either the dbt model was renamed or the "
            "build did not run."
        )
    return rows[0][0]


MANIFEST = "_partitions.json"


def _fingerprints(con, quoted: str, column: str | None) -> dict[str, tuple[int, str, object]]:
    """Each partition's row count and an order-independent hash of its rows, in one scan.

    Hashing a partition costs a read of it; writing it costs a read, a Parquet encode
    and an upload. Measured on 4 Dec 2026, the 56.7M-row fct_http_request hashes in
    10 s on two threads, where rewriting its 124 days took minutes every hour.
    """
    if column is None:
        n, h = con.execute(f"SELECT count(*), sum(hash(t)::HUGEINT) FROM {quoted} t").fetchone()  # noqa: S608
        return {"": (n, str(h), None)}
    return {
        value.isoformat(): (n, str(h), value)
        for value, n, h in con.execute(
            f'SELECT "{column}", count(*), sum(hash(t)::HUGEINT) FROM {quoted} t '  # noqa: S608
            f'WHERE "{column}" IS NOT NULL GROUP BY 1'
        ).fetchall()
    }


def _columns(con, quoted: str) -> list[list[str]]:
    return [[name, str(kind)] for name, kind, *_ in con.execute(f"DESCRIBE {quoted}").fetchall()]


def _previous(lake: LakeStorage, prefix: str) -> dict:
    raw = lake.read_bytes(f"{prefix}/{MANIFEST}")
    try:
        return json.loads(raw) if raw else {}
    except ValueError:
        return {}


def publish_dataset(con, lake: LakeStorage, dataset: layout.Dataset) -> PublishedDataset:
    """Write the partitions of one dataset that changed, then remove what is gone.

    Each partition's fingerprint is kept beside it, in `_partitions.json`. A partition
    whose rows hash the same as last time, and whose object is still there, is left
    alone: an hourly run rewrites today, and the day a late row lands in, not every day
    since the lake began. A changed column list rewrites every partition, and the
    manifest is written last, so a run that dies halfway is redone by the next one.
    """
    schema = resolve_schema(con, dataset.table)
    quoted = f'"{schema}"."{dataset.table}"'
    column = dataset.partition_column
    columns = _columns(con, quoted)
    prints = _fingerprints(con, quoted, column)
    previous = _previous(lake, dataset.prefix)
    known = previous.get("partitions", {}) if previous.get("columns") == columns else {}
    existing = set(lake.list_keys(dataset.prefix + "/"))

    keep: set[str] = set()
    written = bytes_written = 0
    for value, (count, digest, raw) in sorted(prints.items()):
        key = f"{dataset.prefix}/data.parquet" if column is None else f"{dataset.prefix}/{column}={value}/data.parquet"
        keep.add(key)
        if known.get(value) == [count, digest] and key in existing:
            continue
        # Streamed in fixed-size batches, never fetched whole: see write_parquet_batches.
        # The value is a partition from the catalogue, and passed as a parameter anyway.
        if column is None:
            reader = con.execute(f"SELECT * FROM {quoted}").to_arrow_reader(PUBLISH_BATCH_ROWS)  # noqa: S608
        else:
            reader = con.execute(
                f'SELECT * FROM {quoted} WHERE "{column}" = ?', [raw]  # noqa: S608
            ).to_arrow_reader(PUBLISH_BATCH_ROWS)
        size, _ = lake.write_parquet_batches(key, reader, duck.TEMP_DIRECTORY)
        written += 1
        bytes_written += size

    removed = _remove_stale(lake, dataset.prefix, keep | {f"{dataset.prefix}/{MANIFEST}"})
    manifest = {"columns": columns, "partitions": {v: [n, h] for v, (n, h, _) in prints.items()}}
    lake.write_bytes(f"{dataset.prefix}/{MANIFEST}", json.dumps(manifest, sort_keys=True).encode(), "application/json")
    return PublishedDataset(
        table=dataset.table,
        prefix=dataset.prefix,
        rows=sum(n for n, _, _ in prints.values()),
        objects=len(keep),
        bytes_written=bytes_written,
        removed=removed,
        written=written,
    )


def _remove_stale(lake: LakeStorage, prefix: str, keep: set[str]) -> int:
    """Delete objects under a prefix that this run did not write.

    This is what makes a republish a replacement. It runs after the writes, not
    before, so the prefix is never empty -- and it only ever considers keys under
    the one prefix it was given.
    """
    removed = 0
    if lake.uses_s3:
        client = lake._client()
        stale = []
        pages = client.get_paginator("list_objects_v2")
        for page in pages.paginate(Bucket=lake.bucket, Prefix=prefix + "/"):
            stale += [
                {"Key": obj["Key"]}
                for obj in page.get("Contents", [])
                if obj["Key"] not in keep
            ]
        for batch in (stale[i:i + 1000] for i in range(0, len(stale), 1000)):
            client.delete_objects(Bucket=lake.bucket, Delete={"Objects": batch})
            removed += len(batch)
    else:
        root = Path(lake.local_root)
        for path in (root / prefix).rglob("*.parquet"):
            if str(path.relative_to(root)) not in keep:
                path.unlink()
                removed += 1
        # S3 has no directories, so on that backend removing the object is the whole
        # job. On disk an emptied partition directory would stay, and `ls` would
        # then report a partition that holds nothing -- so it goes too.
        for directory in sorted((root / prefix).rglob("*"), reverse=True):
            if directory.is_dir() and not any(directory.iterdir()):
                directory.rmdir()
    return removed


# The dbt model behind each dataset, so lineage runs unbroken from a landed
# partition to the object published back to the lake. Derived from the name rather
# than declared again: dbt's own folder layout already enforces the prefixes, and a
# model that got neither prefix is a mart by construction.
_MODEL_LAYERS = (("stg_", "staging"), ("int_", "intermediate"))


def dbt_asset_key(table: str) -> AssetKey:
    for prefix, group in _MODEL_LAYERS:
        if table.startswith(prefix):
            return AssetKey([group, table])
    return AssetKey(["marts", table])


def read_only_warehouse() -> duckdb.DuckDBPyConnection:
    """The warehouse, attached read-only, without taking its write lock.

    Publishing reads; it never writes to DuckDB. Opening the file read-write would
    take the single write lock and make this step race the one that publishes the
    serving copy -- which is exactly what happened the first time this ran: two
    steps failed with "Conflicting lock is held" while the third did the work.
    Several read-only handles on one file coexist.

    The alias is the file's own name rather than something readable like
    "warehouse", and that is load-bearing. Half of what is published here are dbt
    *views*, and DuckDB stores a view's SQL with its catalogue qualified -- the
    stored text says `datalake.main_staging.stg_npm_access`. Attached under any other
    name, every one of those views fails to bind with `Catalog "datalake" does not
    exist`, which is what the second production run did. Attaching under the name the
    view definitions already use makes them resolve.
    """
    alias = Path(DUCKDB_PATH).stem
    con = duck.connect(":memory:")
    con.execute("SET TimeZone='UTC';")
    con.execute(
        f"ATTACH '{DUCKDB_PATH.replace(chr(39), chr(39) * 2)}' AS \"{alias}\" (READ_ONLY);"
    )
    con.execute(f'USE "{alias}";')
    return con


def _publish(context: AssetExecutionContext, lake: LakeStorage, layer: str):
    with read_only_warehouse() as con:
        for dataset in layout.datasets_in(layer):
            result = publish_dataset(con, lake, dataset)
            context.log.info(
                "%s -> %s: %d rows in %d objects, %d rewritten (%.2f MB), %d stale removed",
                result.table, result.prefix, result.rows, result.objects, result.written,
                result.bytes_written / 1e6, result.removed,
            )
            yield MaterializeResult(
                asset_key=AssetKey(["lake", layer, dataset.table]),
                metadata={
                    "rows": result.rows,
                    "objects": result.objects,
                    "rewritten": result.written,
                    "bytes": result.bytes_written,
                    "prefix": MetadataValue.path(f"{lake.describe()}/{result.prefix}"),
                    "domain": dataset.domain,
                    "partitioned_by": dataset.partition_column or "not partitioned",
                },
            )


def _specs(layer: str) -> list[AssetSpec]:
    return [
        AssetSpec(
            key=AssetKey(["lake", layer, dataset.table]),
            # The specific model, not the whole dbt build. This is what makes the
            # UI answer "what feeds this object" with one edge instead of eighteen.
            deps=[dbt_asset_key(dataset.table)],
            group_name="warehouse",
            description=dataset.description,
            kinds={"parquet"},
            metadata={"prefix": dataset.prefix, "domain": dataset.domain},
        )
        for dataset in layout.datasets_in(layer)
    ]


@multi_asset(specs=_specs(layout.LAYER_CURATED), can_subset=False)
def lake_curated(context: AssetExecutionContext, lake: LakeStorage):
    """The cleaned and enriched records, published to `curated/` in the lake."""
    yield from _publish(context, lake, layout.LAYER_CURATED)


@multi_asset(specs=_specs(layout.LAYER_MARTS), can_subset=False)
def lake_marts(context: AssetExecutionContext, lake: LakeStorage):
    """The facts, dimensions and aggregates, published to `marts/` in the lake."""
    yield from _publish(context, lake, layout.LAYER_MARTS)


# Named so the warehouse module's own use of DUCKDB_PATH stays the single source of
# the path. Imported here only to keep the reference from being flagged as unused;
# the connection itself comes from warehouse.connect().
_ = DUCKDB_PATH
