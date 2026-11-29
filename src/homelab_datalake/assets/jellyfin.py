"""Jellyfin library assets.

A full snapshot per day, partitioned by date only -- one library, one server.

Two objects per partition rather than one: titles, and the title-to-genre pairs. A
title has many genres, so flattening them into the title row would mean either a
delimited string nobody can filter on or `genre_1, genre_2, genre_3`. The pair table is
the honest shape and becomes the bridge in the mart.

Three more assets live in this module since 2026-09-14: `jellyfin_playback_raw`,
`jellyfin_activity_raw` and `jellyfin_users_raw`. See `parsing.jellyfin` for why they
exist now and did not before. They read different endpoints on their own partitioning
-- hourly for playback, daily for the other two -- but they are the same source,
reached with the same `JELLYFIN_URL`/`JELLYFIN_API_KEY`, so they stay beside the
library assets rather than in a module of their own, the way every camera export
endpoint stays in one `assets/camera.py`.
"""

import os
from datetime import UTC, date, datetime, timedelta

import pyarrow as pa
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetExecutionContext,
    Config,
    DailyPartitionsDefinition,
    HourlyPartitionsDefinition,
    MetadataValue,
    Output,
    RetryPolicy,
    asset,
)

from homelab_datalake import layout
from homelab_datalake.parsing import jellyfin as jellyfin_source
from homelab_datalake.parsing.jellyfin import snapshot
from homelab_datalake.projection import project
from homelab_datalake.resources import LakeStorage

# There is no history before the pipeline: a snapshot is of the library *now*, so
# backfilling earlier dates would write today's library under yesterday's date and
# quietly invent a past. The start date is when collection began.
LIBRARY_START = "2026-08-28"

# end_offset=1 makes *today* a valid partition, which the log assets deliberately do
# not do. The difference is what the partition means: a log partition covers a day that
# has to be over before it is complete, while a snapshot describes the library at the
# moment it is taken. Dating today's snapshot yesterday would be recording a state that
# never existed on that date.
library_partitions = DailyPartitionsDefinition(start_date=LIBRARY_START, end_offset=1)

TITLE_PREFIX = layout.prefix("jellyfin_titles")
GENRE_PREFIX = layout.prefix("jellyfin_title_genres")
STREAM_PREFIX = layout.prefix("jellyfin_title_streams")
PEOPLE_PREFIX = layout.prefix("jellyfin_title_people")

# A library does not lose a fifth of itself overnight. A drop that large means a mount
# went missing or a scan is mid-flight, and writing that snapshot would record a
# fiction as history -- which SCD2 would then faithfully preserve.
MAX_SHRINK_RATIO = 0.20

#: Comma-separated ISO days (or `all`) whose shrink an operator has vouched for.
SHRINK_OVERRIDE_VAR = "JELLYFIN_ALLOW_SHRINK"

_TITLE_SCHEMA = pa.schema(
    [
        ("dt", pa.date32()),
        ("item_id", pa.string()),
        ("title", pa.string()),
        ("original_title", pa.string()),
        ("production_year", pa.int32()),
        ("premiere_date", pa.date32()),
        ("added_at", pa.timestamp("us", tz="UTC")),
        ("community_rating", pa.float64()),
        ("critic_rating", pa.float64()),
        ("official_rating", pa.string()),
        ("runtime_minutes", pa.int32()),
        ("container", pa.string()),
        ("video_codec", pa.string()),
        ("video_height", pa.int32()),
        ("video_width", pa.int32()),
        ("video_bit_depth", pa.int32()),
        ("resolution_class", pa.string()),
        ("audio_codec", pa.string()),
        ("audio_channels", pa.int32()),
        ("tmdb_id", pa.string()),
        ("imdb_id", pa.string()),
        ("tmdb_collection_id", pa.string()),
        ("tvdb_id", pa.string()),
        # The primary studio and country stay, and the full lists travel beside them.
        # One title in this library has twenty-five studios and two countries.
        ("studio", pa.string()),
        ("studios", pa.list_(pa.string())),
        ("production_country", pa.string()),
        ("production_countries", pa.list_(pa.string())),
        ("decade", pa.int32()),
        ("sort_name", pa.string()),
        ("overview", pa.string()),
        ("tagline", pa.string()),
        ("taglines", pa.list_(pa.string())),
        ("tags", pa.list_(pa.string())),
        ("parent_id", pa.string()),
        ("item_type", pa.string()),
        ("media_type", pa.string()),
        ("video_type", pa.string()),
        ("has_subtitles", pa.bool_()),
        # Derived from the streams so the common question -- "what can I watch in
        # French" -- does not need the bridge table.
        ("subtitle_languages", pa.list_(pa.string())),
        ("audio_languages", pa.list_(pa.string())),
        ("stream_count", pa.int32()),
        ("chapter_count", pa.int32()),
        ("remote_trailer_count", pa.int32()),
        ("external_urls", pa.list_(pa.struct([("name", pa.string()), ("url", pa.string())]))),
        ("file_size_bytes", pa.int64()),
        ("file_bitrate", pa.int64()),
        ("media_source_count", pa.int32()),
        ("original_language", pa.string()),
        ("part_count", pa.int32()),
        ("iso_type", pa.string()),
        ("video_3d_format", pa.string()),
        ("_unmapped", pa.string()),
    ]
)

_GENRE_SCHEMA = pa.schema(
    [("dt", pa.date32()), ("item_id", pa.string()), ("genre", pa.string())]
)

# One row per media stream. The whole reason this table exists is that keeping the
# first video and the first audio stream lost every subtitle track in the library.
_STREAM_SCHEMA = pa.schema(
    [
        ("dt", pa.date32()),
        ("item_id", pa.string()),
        ("stream_index", pa.int32()),
        ("stream_type", pa.string()),
        ("codec", pa.string()),
        ("language", pa.string()),
        ("title", pa.string()),
        ("display_title", pa.string()),
        ("is_default", pa.bool_()),
        ("is_forced", pa.bool_()),
        ("is_external", pa.bool_()),
        ("is_hearing_impaired", pa.bool_()),
        ("is_interlaced", pa.bool_()),
        ("height", pa.int32()),
        ("width", pa.int32()),
        ("channels", pa.int32()),
        ("channel_layout", pa.string()),
        ("bit_rate", pa.int64()),
        ("bit_depth", pa.int32()),
        ("sample_rate", pa.int32()),
        ("video_range", pa.string()),
        ("video_range_type", pa.string()),
        ("profile", pa.string()),
        ("level", pa.float64()),
    ]
)

# Cast and crew. Public film metadata: who acted in and made a film, not anything
# about anybody using this library.
_PEOPLE_SCHEMA = pa.schema(
    [
        ("dt", pa.date32()),
        ("item_id", pa.string()),
        ("person_id", pa.string()),
        ("name", pa.string()),
        ("person_type", pa.string()),
        ("role", pa.string()),
        ("sort_order", pa.int32()),
    ]
)

CHECK_NOT_SHRUNK = "library_has_not_shrunk_unexpectedly"
CHECK_TMDB_COVERAGE = "tmdb_id_coverage"
CHECK_NO_UNMAPPED = "no_unmapped_fields"


@asset(
    partitions_def=library_partitions,
    group_name="jellyfin",
    compute_kind="python",
    retry_policy=RetryPolicy(max_retries=3, delay=15),
    check_specs=[
        AssetCheckSpec(
            name=CHECK_NOT_SHRUNK,
            asset="jellyfin_library_raw",
            description=(
                "Fails when the library shrinks by more than a fifth against the "
                "previous snapshot. That is a missing mount or a scan in flight, and "
                "SCD2 would preserve the fiction as history."
            ),
        ),
        AssetCheckSpec(
            name=CHECK_TMDB_COVERAGE,
            asset="jellyfin_library_raw",
            description=(
                "Warns when TMDB id coverage drops below 95%. Enrichment is a key "
                "lookup only while the keys are there; below that it quietly degrades "
                "to matching on titles, which gets remakes wrong."
            ),
        ),
        AssetCheckSpec(
            name=CHECK_NO_UNMAPPED,
            asset="jellyfin_library_raw",
            description=(
                "Warns when Jellyfin returned a field nothing here reads. The value is "
                "kept in `_unmapped` rather than dropped; this is the prompt to give it "
                "a column."
            ),
        ),
    ],
    description=(
        "A daily snapshot of the movie library: metadata, codecs and ratings. No file "
        "paths. Playback history is `jellyfin_playback_raw`, further down this module."
    ),
)
def jellyfin_library_raw(context: AssetExecutionContext, lake: LakeStorage):
    day = date.fromisoformat(context.partition_key)

    result = snapshot(day)
    if not result.titles:
        raise ValueError(
            f"Jellyfin returned no titles for {day}. An empty library is a broken mount "
            "or an unreachable server, not a real state -- refusing to write it."
        )

    # Everything below refuses *before* the write, for the reason the 2026-09-19
    # snapshot demonstrated: the shrink check used to be yielded after it, so the
    # fiction was already in the lake and in the warehouse by the time anything said
    # so -- and a failing check is not a failing run, so the alert sensor never fired
    # either. A snapshot that cannot be trusted must not be written at all.
    if result.foreign_types:
        raise ValueError(
            f"Jellyfin returned {result.foreign_types} for {day} on a query that asked "
            "for Movie only. The item-type filter is not holding, so these rows would "
            "land in jellyfin_titles as if they were films -- refusing to write it. "
            "This is what Jellyfin 12.1.0's CollapseBoxSetItems default did on "
            "2026-09-19; see fetch_page."
        )

    previous = _previous_count(lake, day)
    shrunk = library_shrank(result.count, previous)
    if shrunk and not _shrink_permitted(day):
        raise ValueError(
            f"Jellyfin returned {result.count} titles for {day}, down from {previous} "
            f"-- more than the {MAX_SHRINK_RATIO:.0%} a real library moves in a day. "
            "That is a missing mount, a scan in flight or a query that stopped meaning "
            "what it says, and SCD2 would preserve it as history: every title absent "
            "today would be recorded as having left the library. Refusing to write it. "
            f"If the library really did shrink, set {SHRINK_OVERRIDE_VAR}={day.isoformat()} "
            "for one run."
        )

    written = 0
    for prefix, rows, schema in (
        (TITLE_PREFIX, result.titles, _TITLE_SCHEMA),
        (GENRE_PREFIX, result.genres, _GENRE_SCHEMA),
        (STREAM_PREFIX, result.streams, _STREAM_SCHEMA),
        (PEOPLE_PREFIX, result.people, _PEOPLE_SCHEMA),
    ):
        partition = f"{prefix}/dt={day.isoformat()}"
        # Replaced, not merged: a snapshot describes the library at a moment, and a
        # title deleted from it should be absent rather than preserved. The shrink
        # check below is what makes that safe -- the camera's problem, where the
        # source forgets and the lake is the only copy, does not arise here.
        lake.delete_prefix(partition)
        projected, _ = project(rows, schema)
        written += lake.write_table(
            f"{partition}/data.parquet", pa.Table.from_pylist(projected, schema=schema)
        )

    with_tmdb = sum(1 for t in result.titles if t["tmdb_id"])
    coverage = with_tmdb / result.count

    context.log.info(
        "dt=%s %d titles (previous snapshot: %s), %.1f%% with a TMDB id",
        day, result.count, previous if previous is not None else "none", 100 * coverage,
    )

    yield Output(
        {"titles": result.count, "tmdb_coverage": coverage},
        metadata={
            "titles": result.count,
            "genre_pairs": len(result.genres),
            "distinct_genres": len({g["genre"] for g in result.genres}),
            "media_streams": len(result.streams),
            "credits": len(result.people),
            "tmdb_coverage_pct": MetadataValue.float(round(100 * coverage, 2)),
            "pages_fetched": result.pages,
            "bytes_written": written,
            "unmapped_fields": MetadataValue.text(", ".join(sorted(result.unmapped)) or "none"),
            "destination": MetadataValue.path(
                f"{lake.describe()}/{TITLE_PREFIX}/dt={day.isoformat()}/data.parquet"
            ),
        },
    )

    # Reached only when the snapshot was written, so this records the shrink that was
    # explicitly permitted rather than one nobody saw: an unpermitted one raised above.
    yield AssetCheckResult(
        check_name=CHECK_NOT_SHRUNK,
        passed=not shrunk,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "titles": result.count,
            "previous": previous or 0,
            "shrink_permitted": shrunk,
        },
    )

    yield AssetCheckResult(
        check_name=CHECK_TMDB_COVERAGE,
        passed=coverage >= 0.95,
        severity=AssetCheckSeverity.WARN,
        metadata={"coverage_pct": MetadataValue.float(round(100 * coverage, 2))},
    )

    yield AssetCheckResult(
        check_name=CHECK_NO_UNMAPPED,
        passed=not result.unmapped,
        severity=AssetCheckSeverity.WARN,
        metadata={"fields": MetadataValue.text(", ".join(sorted(result.unmapped)) or "none")},
    )


def library_shrank(count: int, previous: int | None) -> bool:
    """Whether today's title count is too far below the last snapshot's to be real.

    A first snapshot has nothing to compare against and is never a shrink.
    """
    return previous is not None and count < previous * (1 - MAX_SHRINK_RATIO)


def _shrink_permitted(day: date) -> bool:
    """Whether an operator has said this day's shrink is real.

    Named per day rather than as a boolean on purpose: a flag someone sets once and
    forgets turns the guard off for every later run, which is how a guard becomes a
    comment. `all` exists for a bulk rebuild and is meant to be passed for one command,
    not left in the environment.
    """
    allowed = {v.strip() for v in os.environ.get(SHRINK_OVERRIDE_VAR, "").split(",")}
    return "all" in allowed or day.isoformat() in allowed


def _previous_count(lake: LakeStorage, day: date) -> int | None:
    """Titles in the most recent earlier snapshot, or None if this is the first."""
    import datetime as dt

    for back in range(1, 8):
        earlier = day - dt.timedelta(days=back)
        key = f"{TITLE_PREFIX}/dt={earlier.isoformat()}/data.parquet"
        count = lake.count_rows(key)
        if count is not None:
            return count
    return None


# --------------------------------------------------------------------------------
# the wider library: series, seasons, episodes, box sets, other videos
# --------------------------------------------------------------------------------
#
# A daily snapshot, replaced rather than merged, on the same reasoning as
# jellyfin_library_raw: this describes the library as it stands today, so a title
# removed from it should be absent rather than preserved out of caution. Kept as a
# separate raw dataset and a separate asset from the movie snapshot on purpose --
# see the module docstring in parsing/jellyfin.py for the measured reason `People`
# is not requested, and dim_title_scd2's own docstring in dbt for why these rows do
# not flow into it.
#
# Collection starts today: like jellyfin_library_raw, a snapshot describes the
# library *now*, so there is no earlier date this can honestly be backfilled to.
LIBRARY_ITEMS_START = "2026-09-15"
library_items_partitions = DailyPartitionsDefinition(start_date=LIBRARY_ITEMS_START, end_offset=1)

LIBRARY_ITEMS_PREFIX = layout.prefix("jellyfin_library_items")

# Measured on 2026-09-15 against the real server: roughly 16,600 non-movie items, so
# the same one-in-five shrink threshold the movie snapshot uses is the right order of
# magnitude here too -- a drop that size means a broken read, not an evening's changes.
MAX_LIBRARY_ITEMS_SHRINK_RATIO = 0.20

_LIBRARY_ITEMS_SCHEMA = pa.schema(
    [
        ("dt", pa.date32()),
        ("item_id", pa.string()),
        ("item_type", pa.string()),
        ("title", pa.string()),
        ("original_title", pa.string()),
        ("production_year", pa.int32()),
        ("premiere_date", pa.date32()),
        # Populated on a Series only, and only once it has one -- an ongoing show
        # has no end date yet, which is a real state and not a missing one.
        ("end_date", pa.date32()),
        ("status", pa.string()),
        ("added_at", pa.timestamp("us", tz="UTC")),
        ("community_rating", pa.float64()),
        ("critic_rating", pa.float64()),
        ("official_rating", pa.string()),
        ("runtime_minutes", pa.int32()),
        ("container", pa.string()),
        ("video_codec", pa.string()),
        ("video_height", pa.int32()),
        ("video_width", pa.int32()),
        ("resolution_class", pa.string()),
        ("audio_codec", pa.string()),
        ("audio_channels", pa.int32()),
        ("tmdb_id", pa.string()),
        ("imdb_id", pa.string()),
        ("tvdb_id", pa.string()),
        ("studio", pa.string()),
        ("studios", pa.list_(pa.string())),
        ("production_country", pa.string()),
        ("production_countries", pa.list_(pa.string())),
        # Not bridged the way the movie library's genres are: this is a snapshot
        # fact, not a dimensional model, and 16,600 items is not the volume that
        # earns a second bridge-and-dimension pair. A list column is the honest,
        # much cheaper shape for "what genres does this item carry".
        ("genres", pa.list_(pa.string())),
        ("sort_name", pa.string()),
        ("overview", pa.string()),
        ("tagline", pa.string()),
        ("taglines", pa.list_(pa.string())),
        ("tags", pa.list_(pa.string())),
        # The library folder on a Series, Movie, BoxSet or standalone Video; the
        # series on a Season; the season on an Episode. series_id/season_id below
        # are the columns to use instead of working this out from item_type.
        ("parent_id", pa.string()),
        ("series_id", pa.string()),
        ("series_name", pa.string()),
        ("season_id", pa.string()),
        ("season_name", pa.string()),
        ("index_number", pa.int32()),
        ("parent_index_number", pa.int32()),
        ("stream_count", pa.int32()),
        ("remote_trailer_count", pa.int32()),
        ("external_urls", pa.list_(pa.struct([("name", pa.string()), ("url", pa.string())]))),
        ("file_size_bytes", pa.int64()),
        ("file_bitrate", pa.int64()),
        ("media_source_count", pa.int32()),
        ("original_language", pa.string()),
        ("index_number_end", pa.int32()),
        ("part_count", pa.int32()),
        ("extra_type", pa.string()),
        ("_unmapped", pa.string()),
    ]
)

CHECK_LIBRARY_ITEMS_NOT_SHRUNK = "library_items_have_not_shrunk_unexpectedly"
CHECK_LIBRARY_ITEMS_NO_UNMAPPED = "no_unmapped_fields"


def _previous_library_items_count(lake: LakeStorage, day: date) -> int | None:
    """Items in the most recent earlier snapshot, or None if this is the first."""
    import datetime as dt

    for back in range(1, 8):
        earlier = day - dt.timedelta(days=back)
        key = f"{LIBRARY_ITEMS_PREFIX}/dt={earlier.isoformat()}/data.parquet"
        count = lake.count_rows(key)
        if count is not None:
            return count
    return None


@asset(
    partitions_def=library_items_partitions,
    group_name="jellyfin",
    compute_kind="python",
    retry_policy=RetryPolicy(max_retries=3, delay=15),
    check_specs=[
        AssetCheckSpec(
            name=CHECK_LIBRARY_ITEMS_NOT_SHRUNK,
            asset="jellyfin_library_items_raw",
            description=(
                "Fails when the item count drops by more than a fifth against the "
                "previous snapshot -- a broken mount or a partial read, not an "
                "evening's changes."
            ),
        ),
        AssetCheckSpec(
            name=CHECK_LIBRARY_ITEMS_NO_UNMAPPED,
            asset="jellyfin_library_items_raw",
            description="Warns when Jellyfin returned a field nothing here reads.",
        ),
    ],
    description=(
        "A daily snapshot of everything in the library that is not a movie: series, "
        "seasons, episodes, box sets and other videos. `People` is not requested -- "
        "measured at thirty times the cost of every other field combined for no "
        "question this warehouse answers -- see parsing/jellyfin.py."
    ),
)
def jellyfin_library_items_raw(context: AssetExecutionContext, lake: LakeStorage):
    day = date.fromisoformat(context.partition_key)

    result = jellyfin_source.library_items_snapshot(day)
    if not result.items:
        raise ValueError(
            f"Jellyfin returned no library items for {day}. An empty read is a broken "
            "mount or an unreachable server, not a real state -- refusing to write it."
        )

    projected, unmapped = project(result.items, _LIBRARY_ITEMS_SCHEMA)
    prefix = f"{LIBRARY_ITEMS_PREFIX}/dt={day.isoformat()}"
    # Replaced, not merged -- the same reasoning as jellyfin_library_raw: this is a
    # snapshot of the library now, and an item removed from it should be absent.
    lake.delete_prefix(prefix)
    written = lake.write_table(
        f"{prefix}/data.parquet", pa.Table.from_pylist(projected, schema=_LIBRARY_ITEMS_SCHEMA)
    )

    previous = _previous_library_items_count(lake, day)
    by_type: dict[str, int] = {}
    for row in result.items:
        by_type[row["item_type"]] = by_type.get(row["item_type"], 0) + 1

    context.log.info(
        "dt=%s %d library items (previous snapshot: %s): %s",
        day, result.count, previous if previous is not None else "none", by_type,
    )
    if unmapped:
        context.log.warning(
            "dt=%s the export sent fields the schema does not name: %s",
            day, ", ".join(sorted(unmapped)),
        )

    yield Output(
        {"items": result.count},
        metadata={
            "items": result.count,
            **{f"items_{name.lower()}": count for name, count in by_type.items()},
            "pages_fetched": result.pages,
            "bytes_written": written,
            "unmapped_fields": MetadataValue.text(", ".join(sorted(unmapped)) or "none"),
            "destination": MetadataValue.path(
                f"{lake.describe()}/{prefix}/data.parquet"
            ),
        },
    )

    shrunk = previous is not None and result.count < previous * (1 - MAX_LIBRARY_ITEMS_SHRINK_RATIO)
    yield AssetCheckResult(
        check_name=CHECK_LIBRARY_ITEMS_NOT_SHRUNK,
        passed=not shrunk,
        severity=AssetCheckSeverity.ERROR,
        metadata={"items": result.count, "previous": previous or 0},
    )

    yield AssetCheckResult(
        check_name=CHECK_LIBRARY_ITEMS_NO_UNMAPPED,
        passed=not unmapped,
        severity=AssetCheckSeverity.WARN,
        metadata={"fields": MetadataValue.text(", ".join(sorted(unmapped)) or "none")},
    )


# --------------------------------------------------------------------------------
# playback: the Playback Reporting plugin, one hour at a time
# --------------------------------------------------------------------------------
#
# Hourly, not daily, so a question asked Sunday evening about Sunday gets an answer
# rather than waiting for a job that runs after midnight. The start date is the
# earliest row the plugin holds on this server, 2025-02-14 22:03:38 UTC.
#
# The history behind that date is not meant to arrive through this partitioned asset,
# though, and two ways of making it do so are both wrong. A partition-by-partition
# backfill would be roughly 13,700 hourly runs to move the 2,887 rows the plugin holds,
# most of those hours empty. A single `--partition-range` run would be worse than slow:
# the prefix below is keyed off `start`, the window's *first* hour, so one run over a
# range would pile eighteen months of sessions into one hour's object, and every later
# hourly run of any of those hours would then merge its own rows in beside them.
# `jellyfin_playback_history_raw`, below, reads the plugin's table exactly once and
# buckets every row by its own hour instead -- see `playback_history` in
# parsing.jellyfin. Run that once, by hand; the schedules below still only ever ask
# for recent hours, exactly as they always have.
#
# end_offset=1 makes the current hour a valid partition for the same reason camera's
# does: `jellyfin_playback_late_arrival_schedule` in definitions.py re-triggers the
# last few hours on every tick, because a session the plugin has not committed yet is
# invisible to a read that runs while it is still open -- a two-hour film started at
# minute five of its hour is still playing when that hour's own run executes. The
# re-read happens by re-materialising past hourly partitions, the same mechanism
# `camera_late_arrival_schedule` uses for days; there is no separate "read a wider
# window" path inside this asset, because a partition's own contract has to stay
# exactly its own hour for the reconciliation check below to mean anything.
PLAYBACK_START = "2025-02-14-00:00"
playback_partitions = HourlyPartitionsDefinition(start_date=PLAYBACK_START, end_offset=1)

PLAYBACK_PREFIX = layout.prefix("jellyfin_playback")

_PLAYBACK_SCHEMA = pa.schema(
    [
        # The partition's own hour, as a column: a reader who globs the prefix still
        # sees it, the same reason every other partition column here is stored rather
        # than left in the path alone.
        ("partition_hour", pa.timestamp("us", tz="UTC")),
        ("dt", pa.date32()),
        ("_extracted_at", pa.timestamp("us", tz="UTC")),
        ("started_at", pa.timestamp("us", tz="UTC")),
        ("user_id", pa.string()),
        ("user_name", pa.string()),
        ("item_id", pa.string()),
        ("item_type", pa.string()),
        ("item_name", pa.string()),
        # Parsed out of item_name for an Episode row -- see parse_series_name for why
        # this needs no join and no extra API call. Null for everything else.
        ("series_name", pa.string()),
        ("playback_method", pa.string()),
        ("client_name", pa.string()),
        ("device_name", pa.string()),
        ("play_duration_seconds", pa.int64()),
    ]
)

CHECK_PLAYBACK_RECONCILED = "playback_matches_the_plugins_own_count"


def _playback_key(row: dict):
    started_at = row.get("started_at")
    if started_at is None:
        return None
    # PlaybackActivity carries no id at all -- not even a rowid the API exposes -- so
    # this triple is the closest thing to a natural key: two genuinely different
    # sessions sharing a start timestamp, a user and an item does not happen.
    return (started_at, row.get("user_id"), row.get("item_id"))


def _playback_row_is_newer(candidate: dict, incumbent: dict) -> bool:
    new_at, old_at = candidate.get("_extracted_at"), incumbent.get("_extracted_at")
    if new_at is None:
        return False
    return old_at is None or new_at > old_at


def _merge_playback(
    existing: list[dict], incoming: list[dict], schema: pa.Schema
) -> tuple[list[dict], int]:
    """Union two reads of one hour, newest `_extracted_at` per (started_at, user, item).

    Same shape as `_merge` in `assets/camera.py`, generalised from a single `id`
    column to the composite key above because the plugin's table has no id to key on.
    A session's own row can legitimately change between two reads of the same hour:
    the plugin does not expose whether a session is still open, so an early read can
    see a small PlayDuration for a film that is still playing, and a later read the
    final one once it ends.
    """
    names = [f.name for f in schema]
    incoming_keys = {_playback_key(row) for row in incoming}
    merged: dict = {}

    for row in list(existing) + list(incoming):
        normalised = {name: row.get(name) for name in names}
        key = _playback_key(normalised)
        if key is None:
            continue
        incumbent = merged.get(key)
        if incumbent is None or _playback_row_is_newer(normalised, incumbent):
            merged[key] = normalised

    retained_only_in_lake = sum(1 for key in merged if key not in incoming_keys)
    return list(merged.values()), retained_only_in_lake


def _read_raw_rows(lake: LakeStorage, key: str, schema: pa.Schema) -> list[dict]:
    table = lake.read_table(key)
    return table.to_pylist() if table is not None else []


@asset(
    partitions_def=playback_partitions,
    group_name="jellyfin",
    compute_kind="python",
    retry_policy=RetryPolicy(max_retries=3, delay=15),
    check_specs=[
        AssetCheckSpec(
            name=CHECK_PLAYBACK_RECONCILED,
            asset="jellyfin_playback_raw",
            description=(
                "Fails when the row count this run wrote for its own hour does not "
                "match what the plugin's own query just returned for that same hour. "
                "The two are computed from the same read, so a mismatch means the "
                "write or the merge dropped or duplicated something -- not that a "
                "session is still in progress, which is invisible to both sides of "
                "the comparison equally and only shows up once a later run re-reads "
                "the hour."
            ),
        ),
    ],
    description=(
        "One hour of Playback Reporting plugin rows: who watched what, on what "
        "device, for how long the player was open. Merged into the partition, never "
        "replaced -- see the module docstring on why a later read of the same hour "
        "can legitimately add rows a first read could not see."
    ),
)
def jellyfin_playback_raw(context: AssetExecutionContext, lake: LakeStorage):
    start, end = context.partition_time_window

    base_url = os.environ.get("JELLYFIN_URL", "")
    api_key = os.environ.get("JELLYFIN_API_KEY", "")
    if not base_url or not api_key:
        raise ValueError("JELLYFIN_URL and JELLYFIN_API_KEY are required")

    parsed = jellyfin_source.playback_window(start, end, base_url, api_key)
    offered = parsed.rows
    source_count = len(offered)

    extracted_at = datetime.now(UTC)
    for row in offered:
        row["partition_hour"] = start
        row["dt"] = row["started_at"].date() if row["started_at"] else start.date()
        row["_extracted_at"] = extracted_at

    projected, _unmapped = project(offered, _PLAYBACK_SCHEMA)

    prefix = f"{PLAYBACK_PREFIX}/partition_hour={start:%Y-%m-%dT%H:00:00}"
    key = f"{prefix}/data.parquet"
    existing = _read_raw_rows(lake, key, _PLAYBACK_SCHEMA)
    merged, retained = _merge_playback(existing, projected, _PLAYBACK_SCHEMA)

    lake.delete_prefix(prefix)
    written = lake.write_table(key, pa.Table.from_pylist(merged, schema=_PLAYBACK_SCHEMA))

    context.log.info(
        "hour=%s..%s %d sessions offered by the plugin, %d in the partition "
        "(was %d, %d kept that the plugin no longer offers)",
        start, end, source_count, len(merged), len(existing), retained,
    )
    if parsed.play_durations_nulled:
        # A warning and a metadata field, not a failed check -- see PlaybackRows.
        context.log.warning(
            "hour=%s..%s %d sessions had a PlayDuration that cannot be a duration "
            "(negative or not a number) and were kept with play_duration_seconds null",
            start, end, parsed.play_durations_nulled,
        )

    yield Output(
        {"sessions": len(merged)},
        metadata={
            "sessions": len(merged),
            "sessions_offered_by_plugin": source_count,
            "sessions_before_merge": len(existing),
            "sessions_only_in_lake": retained,
            "play_durations_nulled": parsed.play_durations_nulled,
            "watch_seconds": sum(r.get("play_duration_seconds") or 0 for r in merged),
            "bytes_written": written,
            "extracted_at": MetadataValue.text(str(extracted_at)),
        },
    )

    yield AssetCheckResult(
        check_name=CHECK_PLAYBACK_RECONCILED,
        passed=len(merged) == source_count,
        severity=AssetCheckSeverity.ERROR,
        metadata={"warehouse_rows": len(merged), "plugin_count": source_count},
    )


CHECK_PLAYBACK_HISTORY_RECONCILED = "playback_history_matches_what_was_read"


def _playback_hour(started_at: datetime) -> datetime:
    """The UTC hour a session falls in -- the partition it belongs to, from the row
    itself rather than from any window that was requested."""
    return started_at.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def _write_playback_history_hour(
    lake: LakeStorage, hour: datetime, rows: list[dict], extracted_at: datetime
) -> tuple[int, int, int]:
    """One hour of the history pass, written exactly the way jellyfin_playback_raw
    writes a partition: same prefix, same _PLAYBACK_SCHEMA, same project(), and the
    same read-merge-delete-write sequence. Not a call into that asset's function --
    there is no per-partition run context to give it here -- but the same primitives,
    so the bytes on disk cannot tell the two paths apart.

    This merges where `_write_activity_history_day` replaces, and the difference is in
    the sources, not in a preference. An activity entry is immutable once logged, so
    the log's answer for a day is the whole truth about that day and replacing it loses
    nothing. An hour of PlaybackActivity is not: jellyfin_playback_raw merges rather
    than replaces precisely because the plugin's answer for one hour changes between
    reads -- a session still open reads back with a partial PlayDuration that a later
    read corrects -- and its own `sessions_only_in_lake` metric counts the other
    direction, rows the lake holds that a later read no longer offers at all. Replacing
    an hour here would delete exactly those rows, which would make this pass destroy
    history in the act of loading it. Merging keeps both sides.

    Merging is also what makes the pass re-runnable. `_merge_playback` dedupes on
    `_playback_key`, so a second run's rows carry the keys the first run's rows already
    have and simply win on the newer `_extracted_at`: the object afterwards holds the
    same sessions it held before, not two copies of each.

    `extracted_at` is passed in rather than taken here, unlike the activity day helper
    that stamps its own: every row of this pass came out of one query at one instant,
    and `_merge_playback` resolves ties by that timestamp, so it is a fact about the
    read and not a per-hour detail.

    Returns (bytes written, rows in the object afterwards, rows retained that this
    pass did not offer).
    """
    stamped = [
        {
            **row,
            "partition_hour": hour,
            # The row's own date, the same rule jellyfin_playback_raw applies per row.
            # Bucketing by the row's hour makes this the hour's date too; it is written
            # from the row anyway so the two paths compute `dt` identically.
            "dt": row["started_at"].date(),
            "_extracted_at": extracted_at,
        }
        for row in rows
    ]
    projected, _unmapped = project(stamped, _PLAYBACK_SCHEMA)

    prefix = f"{PLAYBACK_PREFIX}/partition_hour={hour:%Y-%m-%dT%H:00:00}"
    key = f"{prefix}/data.parquet"
    existing = _read_raw_rows(lake, key, _PLAYBACK_SCHEMA)
    merged, retained = _merge_playback(existing, projected, _PLAYBACK_SCHEMA)

    lake.delete_prefix(prefix)
    written = lake.write_table(key, pa.Table.from_pylist(merged, schema=_PLAYBACK_SCHEMA))
    return written, len(merged), retained


# Deliberately not partitioned, not scheduled, and not touching jellyfin_playback_raw
# above at all -- see PLAYBACK_START's comment for why one pass replaces a
# 13,700-partition backfill, and why the `--partition-range` shortcut past that
# backfill would corrupt an hour rather than fill it. It writes into exactly the
# partitions jellyfin_playback_raw writes -- same prefix, same _PLAYBACK_SCHEMA, same
# project(), same merge -- so an hour this asset writes and an hour the hourly asset
# writes are indistinguishable, and the two can write the same hour in either order.
@asset(
    group_name="jellyfin",
    compute_kind="python",
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    check_specs=[
        AssetCheckSpec(
            name=CHECK_PLAYBACK_HISTORY_RECONCILED,
            asset="jellyfin_playback_history_raw",
            description=(
                "Fails when an hour's object does not contain every session this pass "
                "read for that hour. The invariant is `rows written - rows retained "
                "== distinct sessions collected for that hour`, not equality with the "
                "written count: these hours are merged, not replaced, so an hour a "
                "previous run already wrote legitimately ends up with more rows than "
                "this pass offered -- the ones the plugin no longer returns. Taking "
                "those retained rows back out leaves exactly the sessions this pass "
                "did offer, so a row dropped anywhere between reading and writing "
                "makes the two sides differ by that row. Distinct, because "
                "_merge_playback keys on (started_at, user_id, item_id) and two "
                "identical rows in the plugin's table are one session to the lake."
            ),
        ),
    ],
    description=(
        "A one-time, one-pass load of the plugin's entire PlaybackActivity table: "
        "every session it holds, bucketed by its own UTC hour and merged into the "
        "same partitions jellyfin_playback_raw uses. Not partitioned and not "
        "scheduled -- materialise it once, by hand; the hourly schedules cover "
        "everything from then on."
    ),
)
def jellyfin_playback_history_raw(context: AssetExecutionContext, lake: LakeStorage):
    base_url = os.environ.get("JELLYFIN_URL", "")
    api_key = os.environ.get("JELLYFIN_API_KEY", "")
    if not base_url or not api_key:
        raise ValueError("JELLYFIN_URL and JELLYFIN_API_KEY are required")

    parsed = jellyfin_source.playback_history(base_url, api_key)
    rows = parsed.rows
    if not rows:
        raise ValueError(
            "The Playback Reporting plugin returned no sessions at all -- an "
            "unreachable server, a disabled plugin or a wrong URL, not a real state "
            "-- refusing to write nothing."
        )

    # One timestamp for the whole pass: every row below came out of a single query at
    # a single instant, and `_merge_playback` settles a key against the lake's copy by
    # this value.
    extracted_at = datetime.now(UTC)

    by_hour: dict[datetime, list[dict]] = {}
    undateable = 0
    for row in rows:
        started_at = row.get("started_at")
        if started_at is None:
            # There is no hour to put this row in and no key to merge it under --
            # `_playback_key` is (started_at, user_id, item_id) and returns None
            # without one -- so it cannot be written. Counted and surfaced rather than
            # dropped quietly: a non-zero count here means DateCreated stopped parsing.
            undateable += 1
            continue
        by_hour.setdefault(_playback_hour(started_at), []).append(row)

    if not by_hour:
        raise ValueError(
            f"All {undateable} sessions the plugin returned have an unparseable "
            "DateCreated -- there is no hour to write any of them to -- refusing to "
            "write nothing."
        )

    total_written = 0
    total_in_lake = 0
    total_retained = 0
    collected = 0
    mismatched: list[str] = []
    for hour in sorted(by_hour):
        hour_rows = by_hour[hour]
        # Distinct by the merge's own key: the invariant has to be stated in the terms
        # the merge works in, or an exact duplicate in the plugin's table would read as
        # a dropped row.
        offered_here = len({_playback_key(row) for row in hour_rows})
        collected += len(hour_rows)

        written, in_lake, retained = _write_playback_history_hour(
            lake, hour, hour_rows, extracted_at
        )
        total_written += written
        total_in_lake += in_lake
        total_retained += retained
        if in_lake - retained != offered_here:
            mismatched.append(f"{hour:%Y-%m-%dT%H:00:00}")

    first_hour, last_hour = min(by_hour), max(by_hour)
    context.log.info(
        "history pass: %d sessions across %d hours (%s .. %s), %d in the lake "
        "afterwards (%d kept that this pass did not offer), %d bytes written",
        collected, len(by_hour), first_hour, last_hour, total_in_lake,
        total_retained, total_written,
    )
    if undateable:
        context.log.warning(
            "%d sessions had no parseable DateCreated and could not be bucketed", undateable
        )
    if parsed.play_durations_nulled:
        # A warning and a metadata field, not a failed check -- see PlaybackRows.
        context.log.warning(
            "%d sessions had a PlayDuration that cannot be a duration (negative or not "
            "a number) and were kept with play_duration_seconds null",
            parsed.play_durations_nulled,
        )

    yield Output(
        {"sessions": collected, "hours": len(by_hour)},
        metadata={
            # These three reconcile by construction: returned == bucketed + the ones
            # with no timestamp to bucket them by.
            "sessions_returned_by_plugin": len(rows),
            "sessions_bucketed": collected,
            "sessions_without_a_timestamp": undateable,
            # Kept, not dropped: these rows are in the counts above, with only their
            # duration unknown. Counted over everything the plugin returned.
            "play_durations_nulled": parsed.play_durations_nulled,
            # And these two describe the lake afterwards, which is legitimately larger
            # than what this pass offered -- see the check's description.
            "sessions_in_lake": total_in_lake,
            "sessions_only_in_lake": total_retained,
            "hours": len(by_hour),
            "first_hour": MetadataValue.text(f"{first_hour:%Y-%m-%dT%H:00:00}"),
            "last_hour": MetadataValue.text(f"{last_hour:%Y-%m-%dT%H:00:00}"),
            "watch_seconds": sum(
                row.get("play_duration_seconds") or 0
                for hour_rows in by_hour.values()
                for row in hour_rows
            ),
            "bytes_written": total_written,
            "extracted_at": MetadataValue.text(str(extracted_at)),
        },
    )

    yield AssetCheckResult(
        check_name=CHECK_PLAYBACK_HISTORY_RECONCILED,
        passed=not mismatched,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "mismatched_hours": MetadataValue.text(", ".join(mismatched) or "none"),
            "sessions_bucketed": collected,
            "sessions_in_lake": total_in_lake,
        },
    )



# The plugin keeps updating a session's PlayDuration for as long as the player is
# open, and jellyfin_playback_raw only re-reads the current hour and the three before
# it. A session still playing past that point kept the duration of its last read:
# Frankenstein on 2026-11-09 started at 18:53, was last read at 21:05 (7,912 s) and
# really ran to 21:26 (9,170 s in the plugin); a Dr House session on 2026-11-12 kept
# 7,405 s of its 21,135 s. This re-reads a trailing window in one query and settles
# every hour in it, so a session gets its final duration once it ends, however long
# it ran. 48 hours by default; set `hours_back` higher to repair older history.
RECENT_PLAYBACK_HOURS = 48

# The columns whose value a later read can correct. `_extracted_at` is not one of
# them: rewriting an hour only to move that timestamp would change the object, and
# every changed object makes the next analytics run reload and rebuild the playback
# marts for nothing.
_PLAYBACK_CONTENT = [f.name for f in _PLAYBACK_SCHEMA if f.name != "_extracted_at"]


class RecentPlaybackConfig(Config):
    hours_back: int = RECENT_PLAYBACK_HOURS


def _playback_content(rows: list[dict]) -> dict:
    return {
        _playback_key(row): tuple(row.get(name) for name in _PLAYBACK_CONTENT)
        for row in rows
        if _playback_key(row) is not None
    }


def _settle_playback_hour(
    lake: LakeStorage, hour: datetime, rows: list[dict], extracted_at: datetime
) -> bool:
    """Merge one hour of a fresh read into the lake, writing only if a row changed.

    Same merge as `_write_playback_history_hour` (newest read wins, rows the plugin no
    longer offers are kept), but compared before writing: an hour whose sessions all
    read back the same is left untouched. Returns whether the object was rewritten.
    """
    stamped = [
        {**row, "partition_hour": hour, "dt": row["started_at"].date(), "_extracted_at": extracted_at}
        for row in rows
    ]
    projected, _unmapped = project(stamped, _PLAYBACK_SCHEMA)
    prefix = f"{PLAYBACK_PREFIX}/partition_hour={hour:%Y-%m-%dT%H:00:00}"
    key = f"{prefix}/data.parquet"
    existing = _read_raw_rows(lake, key, _PLAYBACK_SCHEMA)
    merged, _retained = _merge_playback(existing, projected, _PLAYBACK_SCHEMA)
    if _playback_content(merged) == _playback_content(existing):
        return False
    lake.delete_prefix(prefix)
    lake.write_table(key, pa.Table.from_pylist(merged, schema=_PLAYBACK_SCHEMA))
    return True


@asset(
    group_name="jellyfin",
    compute_kind="python",
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    description=(
        "Re-reads the last `hours_back` hours (48 by default) of Playback Reporting rows "
        "in one query and merges them into jellyfin_playback_raw's hourly partitions, "
        "rewriting only the hours where a session changed. This is what gives a long "
        "session its final duration: the hourly asset stops re-reading an hour after "
        "three hours, while the plugin goes on updating the session until it ends."
    ),
)
def jellyfin_playback_recent_raw(
    context: AssetExecutionContext, config: RecentPlaybackConfig, lake: LakeStorage
):
    if config.hours_back < 1:
        raise ValueError("hours_back must be at least 1")
    end = datetime.now(UTC)
    start = (end - timedelta(hours=config.hours_back)).replace(minute=0, second=0, microsecond=0)
    parsed = jellyfin_source.playback_window(start, end)
    extracted_at = datetime.now(UTC)

    by_hour: dict[datetime, list[dict]] = {}
    for row in parsed.rows:
        if row.get("started_at") is not None:
            by_hour.setdefault(_playback_hour(row["started_at"]), []).append(row)

    rewritten = [hour for hour in sorted(by_hour) if _settle_playback_hour(lake, hour, by_hour[hour], extracted_at)]
    context.log.info(
        "re-read %s .. %s: %d sessions across %d hours, %d hours had changed and were rewritten",
        start, end, len(parsed.rows), len(by_hour), len(rewritten),
    )
    yield Output(
        {"sessions": len(parsed.rows), "hours_rewritten": len(rewritten)},
        metadata={
            "window_start": MetadataValue.text(start.isoformat()),
            "window_end": MetadataValue.text(end.isoformat()),
            "sessions_read": len(parsed.rows),
            "hours_read": len(by_hour),
            "hours_rewritten": len(rewritten),
            "rewritten": MetadataValue.text(", ".join(f"{h:%Y-%m-%dT%H}" for h in rewritten) or "none"),
        },
    )

# --------------------------------------------------------------------------------
# the server activity log
# --------------------------------------------------------------------------------

# The log's own first day, verified against the real server on 2026-09-15
# (2023-11-21T16:15:05Z, 32,986 entries): the owner's decision for this phase is
# that the warehouse holds everything available, and that includes the three years
# before this pipeline existed, not only what happens from here on. Daily, and not
# end_offset=1: an activity day, like a log day, has to be over before it is complete.
#
# The history is not meant to arrive through this partitioned asset, though. A
# backfill would mean materialising roughly 1,030 partitions, and `activity_window`
# pages from "now" down to each day's own floor -- cheap for yesterday, and more
# expensive the further back the target day is, because every day newer than it has
# to be paged past first. Backfilling the whole range would pay that escalating cost
# about 1,030 times over. `jellyfin_activity_history_raw`, below, reads the entire
# log exactly once by `startIndex` alone and buckets the result by day instead --
# see `activity_history` in parsing.jellyfin for the numbers. Run that once, by
# hand, to fill the range this start date now opens up; the schedule below only
# ever asks for yesterday, same as it always has.
ACTIVITY_START = "2023-11-21"
activity_partitions = DailyPartitionsDefinition(start_date=ACTIVITY_START)

ACTIVITY_PREFIX = layout.prefix("jellyfin_activity")

_ACTIVITY_SCHEMA = pa.schema(
    [
        ("dt", pa.date32()),
        ("_extracted_at", pa.timestamp("us", tz="UTC")),
        ("id", pa.int64()),
        ("date", pa.timestamp("us", tz="UTC")),
        ("type", pa.string()),
        ("name", pa.string()),
        ("overview", pa.string()),
        ("short_overview", pa.string()),
        ("user_id", pa.string()),
        ("item_id", pa.string()),
        ("severity", pa.string()),
        ("_unmapped", pa.string()),
    ]
)

CHECK_ACTIVITY_RECONCILED = "activity_row_count_matches_what_was_read"
CHECK_ACTIVITY_NO_UNMAPPED = "no_unmapped_fields"


@asset(
    partitions_def=activity_partitions,
    group_name="jellyfin",
    compute_kind="python",
    retry_policy=RetryPolicy(max_retries=3, delay=15),
    check_specs=[
        AssetCheckSpec(
            name=CHECK_ACTIVITY_RECONCILED,
            asset="jellyfin_activity_raw",
            description=(
                "Fails when the row count written does not match the row count "
                "`activity_window` determined belongs to the day while paginating. "
                "The activity log API offers no single 'count for this day' endpoint "
                "-- only a floor (minDate) and a page -- so this cannot catch a "
                "pagination bug that skips a page; what it catches is the write or "
                "the schema projection silently dropping a row after it was counted."
            ),
        ),
        AssetCheckSpec(
            name=CHECK_ACTIVITY_NO_UNMAPPED,
            asset="jellyfin_activity_raw",
            description="Warns when the activity log sent a field the schema does not name.",
        ),
    ],
    description=(
        "One day of the server activity log: sign-ins, playback starts and stops, "
        "library and account changes. Replaced on every run -- the log is append-only "
        "at the source, so there is nothing to merge that a plain re-read would not "
        "already have."
    ),
)
def jellyfin_activity_raw(context: AssetExecutionContext, lake: LakeStorage):
    day = date.fromisoformat(context.partition_key)
    base_url = os.environ.get("JELLYFIN_URL", "")
    api_key = os.environ.get("JELLYFIN_API_KEY", "")
    if not base_url or not api_key:
        raise ValueError("JELLYFIN_URL and JELLYFIN_API_KEY are required")

    read = jellyfin_source.activity_window(day, base_url, api_key)
    rows, unmapped = read.rows, read.unmapped
    collected_count = len(rows)
    extracted_at = datetime.now(UTC)
    for row in rows:
        row["_extracted_at"] = extracted_at

    projected, _more_unmapped = project(rows, _ACTIVITY_SCHEMA)

    prefix = f"{ACTIVITY_PREFIX}/dt={day.isoformat()}"
    lake.delete_prefix(prefix)
    written = lake.write_table(
        f"{prefix}/data.parquet", pa.Table.from_pylist(projected, schema=_ACTIVITY_SCHEMA)
    )

    context.log.info("dt=%s %d activity log entries", day, len(projected))
    if unmapped:
        context.log.warning(
            "dt=%s the activity log sent fields the schema does not name: %s",
            day, ", ".join(sorted(unmapped)),
        )
    if read.unparseable_dates:
        context.log.warning(
            "dt=%s %d activity log entries had a Date that did not parse and were not "
            "written (counted over every entry paged past, so some may belong to a "
            "newer day)",
            day, read.unparseable_dates,
        )

    yield Output(
        {"entries": len(projected)},
        metadata={
            "entries": len(projected),
            "entries_with_unparseable_date": read.unparseable_dates,
            "duplicate_entries_skipped": read.duplicates_skipped,
            "bytes_written": written,
            "unmapped_fields": MetadataValue.text(", ".join(sorted(unmapped)) or "none"),
            "extracted_at": MetadataValue.text(str(extracted_at)),
        },
    )

    yield AssetCheckResult(
        check_name=CHECK_ACTIVITY_RECONCILED,
        passed=len(projected) == collected_count,
        severity=AssetCheckSeverity.ERROR,
        metadata={"written": len(projected), "collected": collected_count},
    )

    yield AssetCheckResult(
        check_name=CHECK_ACTIVITY_NO_UNMAPPED,
        passed=not unmapped,
        severity=AssetCheckSeverity.WARN,
        metadata={"fields": MetadataValue.text(", ".join(sorted(unmapped)) or "none")},
    )


CHECK_ACTIVITY_HISTORY_RECONCILED = "activity_history_matches_what_was_read"
CHECK_ACTIVITY_HISTORY_MATCHES_SERVER = "activity_history_matches_the_servers_count"


def activity_history_reconciles(
    distinct_ids_written: int, total_at_start: int | None, total_at_end: int | None
) -> bool:
    """`total_at_start <= distinct ids written <= total_at_end`.

    See `ActivityHistory` in parsing.jellyfin for the ordering argument. In short: a
    newest-first walk that grows mid-way re-reads entries rather than skipping them,
    and never reaches the ones logged after it started, so a lossless walk writes
    exactly the entries counted on its first page. The only legitimate surplus is an
    entry logged between that page's count query and its item query, which the last
    page's count also includes. Anything under the first count is an entry lost --
    unparseable, skipped by the walk, or dropped on the way to the lake.

    A missing count fails: with nothing to reconcile against, the check cannot pass.
    """
    if total_at_start is None or total_at_end is None:
        return False
    return total_at_start <= distinct_ids_written <= total_at_end


def _write_activity_history_day(lake: LakeStorage, day: date, rows: list[dict]) -> tuple[int, int, set[str]]:
    """One day of the history pass, written exactly the way jellyfin_activity_raw
    writes a partition: same schema, same prefix pattern, same replace-not-merge.
    Not a call into that asset's function -- there is no per-partition run context to
    give it here -- but the same primitives, so the bytes on disk cannot tell the two
    paths apart. Deleting before writing is also what makes a re-run safe: calling
    this twice for the same day leaves the lake with exactly the second call's rows,
    never both.

    Returns (bytes written, rows written, unmapped field names).
    """
    extracted_at = datetime.now(UTC)
    stamped = [{**row, "_extracted_at": extracted_at} for row in rows]
    projected, unmapped = project(stamped, _ACTIVITY_SCHEMA)
    prefix = f"{ACTIVITY_PREFIX}/dt={day.isoformat()}"
    lake.delete_prefix(prefix)
    written = lake.write_table(
        f"{prefix}/data.parquet", pa.Table.from_pylist(projected, schema=_ACTIVITY_SCHEMA)
    )
    return written, len(projected), unmapped


# Deliberately not partitioned, not scheduled, and not touching jellyfin_activity_raw
# above at all -- see ACTIVITY_START's comment for why a one-pass read replaces a
# thousand-partition backfill. It writes to exactly the partitions
# jellyfin_activity_raw would have written -- same prefix, same _ACTIVITY_SCHEMA,
# same project(), same replace-not-merge -- so a day this asset writes and a day the
# daily asset writes are indistinguishable, and re-running this is as safe as
# re-running any one day of the daily asset: each day is deleted and replaced, never
# appended to, so materialising it twice leaves the lake exactly where one run would.
@asset(
    group_name="jellyfin",
    compute_kind="python",
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    check_specs=[
        AssetCheckSpec(
            name=CHECK_ACTIVITY_HISTORY_RECONCILED,
            asset="jellyfin_activity_history_raw",
            description=(
                "Fails when any day's written row count does not match what the "
                "history pass collected for that day while bucketing -- the same "
                "guard jellyfin_activity_raw runs per partition, run here once per "
                "day across the whole pass."
            ),
        ),
        AssetCheckSpec(
            name=CHECK_ACTIVITY_HISTORY_MATCHES_SERVER,
            asset="jellyfin_activity_history_raw",
            description=(
                "Fails unless the distinct entry ids written satisfy "
                "`TotalRecordCount on the first page <= written <= TotalRecordCount "
                "on the last page`. The walk is newest first, so entries logged while "
                "it pages are never reached and only cause re-reads, which are "
                "de-duplicated on Id; a walk that loses nothing therefore writes "
                "exactly the first page's count. The only legitimate surplus is an "
                "entry logged between the server's count query and its page query, "
                "which the last page's count includes. Fewer than the first count means "
                "entries were lost: an unparseable date, a page the walk skipped, or a "
                "write that dropped rows. The per-day check above compares written "
                "against collected and cannot see any of those."
            ),
        ),
    ],
    description=(
        "A one-time, one-pass load of the entire server activity log: every entry "
        "from the log's first day to now, bucketed by its own UTC day and written "
        "into the same partitions jellyfin_activity_raw uses. Not partitioned and "
        "not scheduled -- materialise it once, by hand, after a fresh deploy; the "
        "daily schedule covers everything from then on."
    ),
)
def jellyfin_activity_history_raw(context: AssetExecutionContext, lake: LakeStorage):
    base_url = os.environ.get("JELLYFIN_URL", "")
    api_key = os.environ.get("JELLYFIN_API_KEY", "")
    if not base_url or not api_key:
        raise ValueError("JELLYFIN_URL and JELLYFIN_API_KEY are required")

    read = jellyfin_source.activity_history(base_url, api_key)
    by_day, unmapped = read.by_day, read.unmapped
    if not by_day:
        raise ValueError(
            "Jellyfin returned no activity log entries at all -- an unreachable "
            "server or a wrong URL, not a real state -- refusing to write nothing."
        )

    total_written = 0
    total_rows = 0
    mismatched: list[str] = []
    ids_written: set = set()
    for day in sorted(by_day):
        rows = by_day[day]
        collected_count = len(rows)
        written, row_count, day_unmapped = _write_activity_history_day(lake, day, rows)
        unmapped |= day_unmapped
        total_written += written
        total_rows += row_count
        if row_count != collected_count:
            mismatched.append(day.isoformat())
        else:
            # Only a day whose write accounted for every row contributes its ids: a
            # short write must not be papered over by counting what was handed to it.
            ids_written.update(row["id"] for row in rows if row.get("id") is not None)

    first_day, last_day = min(by_day), max(by_day)
    context.log.info(
        "history pass: %d entries across %d days (%s .. %s), %d bytes written; "
        "server reported %s entries at the start of the walk and %s at the end",
        total_rows, len(by_day), first_day, last_day, total_written,
        read.total_at_start, read.total_at_end,
    )
    if unmapped:
        context.log.warning(
            "the activity log sent fields the schema does not name: %s",
            ", ".join(sorted(unmapped)),
        )
    if read.unparseable_dates:
        context.log.warning(
            "%d activity log entries had a Date that did not parse and were not written",
            read.unparseable_dates,
        )

    reconciles = activity_history_reconciles(
        len(ids_written), read.total_at_start, read.total_at_end
    )
    if not reconciles:
        context.log.warning(
            "%d distinct entries written, but the server reported %s at the start of "
            "the walk and %s at the end",
            len(ids_written), read.total_at_start, read.total_at_end,
        )

    yield Output(
        {"entries": total_rows, "days": len(by_day)},
        metadata={
            "entries": total_rows,
            "distinct_ids_written": len(ids_written),
            "server_total_at_start": read.total_at_start,
            "server_total_at_end": read.total_at_end,
            "entries_with_unparseable_date": read.unparseable_dates,
            "duplicate_entries_skipped": read.duplicates_skipped,
            "days": len(by_day),
            "first_day": MetadataValue.text(first_day.isoformat()),
            "last_day": MetadataValue.text(last_day.isoformat()),
            "bytes_written": total_written,
            "unmapped_fields": MetadataValue.text(", ".join(sorted(unmapped)) or "none"),
        },
    )

    yield AssetCheckResult(
        check_name=CHECK_ACTIVITY_HISTORY_RECONCILED,
        passed=not mismatched,
        severity=AssetCheckSeverity.ERROR,
        metadata={"mismatched_days": MetadataValue.text(", ".join(mismatched) or "none")},
    )

    yield AssetCheckResult(
        check_name=CHECK_ACTIVITY_HISTORY_MATCHES_SERVER,
        passed=reconciles,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "distinct_ids_written": len(ids_written),
            "server_total_at_start": read.total_at_start,
            "server_total_at_end": read.total_at_end,
            "entries_with_unparseable_date": read.unparseable_dates,
            "duplicate_entries_skipped": read.duplicates_skipped,
        },
    )


# --------------------------------------------------------------------------------
# the account list
# --------------------------------------------------------------------------------
#
# A daily snapshot, like camera_zones_raw: an account list has no history at the
# API, asking for it returns how accounts stand *now*, so a partition before
# collection began cannot be honestly filled and end_offset=1 makes today valid.
USERS_START = "2026-09-14"
users_partitions = DailyPartitionsDefinition(start_date=USERS_START, end_offset=1)

USERS_PREFIX = layout.prefix("jellyfin_users")

_USERS_SCHEMA = pa.schema(
    [
        ("dt", pa.date32()),
        ("id", pa.string()),
        ("name", pa.string()),
        ("is_administrator", pa.bool_()),
        ("is_disabled", pa.bool_()),
        ("last_login", pa.timestamp("us", tz="UTC")),
        ("last_activity", pa.timestamp("us", tz="UTC")),
        ("_unmapped", pa.string()),
    ]
)

CHECK_USERS_NO_UNMAPPED = "no_unmapped_fields"


@asset(
    partitions_def=users_partitions,
    group_name="jellyfin",
    compute_kind="python",
    retry_policy=RetryPolicy(max_retries=3, delay=15),
    check_specs=[
        AssetCheckSpec(
            name=CHECK_USERS_NO_UNMAPPED,
            asset="jellyfin_users_raw",
            description="Warns when `/Users` sent a field neither read nor declared not-stored.",
        ),
    ],
    description=(
        "Today's account list: name, admin flag, disabled flag, last seen. Nothing "
        "from configuration or password policy beyond those two flags."
    ),
)
def jellyfin_users_raw(context: AssetExecutionContext, lake: LakeStorage):
    day = date.fromisoformat(context.partition_key)
    base_url = os.environ.get("JELLYFIN_URL", "")
    api_key = os.environ.get("JELLYFIN_API_KEY", "")
    if not base_url or not api_key:
        raise ValueError("JELLYFIN_URL and JELLYFIN_API_KEY are required")

    raw_users = jellyfin_source.fetch_users(base_url, api_key)
    if not raw_users:
        raise ValueError(
            f"Jellyfin returned no users for {day}. An empty account list is an "
            "unreachable server, not a real state -- refusing to write it."
        )
    rows, unmapped = jellyfin_source.user_rows(raw_users, day)
    projected, _more_unmapped = project(rows, _USERS_SCHEMA)

    prefix = f"{USERS_PREFIX}/dt={day.isoformat()}"
    # Replaced, not merged: a snapshot describes the account list at a moment, and an
    # account removed from it should be absent rather than preserved.
    lake.delete_prefix(prefix)
    written = lake.write_table(
        f"{prefix}/data.parquet", pa.Table.from_pylist(projected, schema=_USERS_SCHEMA)
    )

    context.log.info("dt=%s %d accounts", day, len(projected))
    if unmapped:
        context.log.warning(
            "dt=%s /Users sent fields the schema does not name: %s",
            day, ", ".join(sorted(unmapped)),
        )

    yield Output(
        {"accounts": len(projected)},
        metadata={
            "accounts": len(projected),
            "administrators": sum(1 for r in rows if r.get("is_administrator")),
            "disabled": sum(1 for r in rows if r.get("is_disabled")),
            "bytes_written": written,
            "unmapped_fields": MetadataValue.text(", ".join(sorted(unmapped)) or "none"),
        },
    )

    yield AssetCheckResult(
        check_name=CHECK_USERS_NO_UNMAPPED,
        passed=not unmapped,
        severity=AssetCheckSeverity.WARN,
        metadata={"fields": MetadataValue.text(", ".join(sorted(unmapped)) or "none")},
    )


# --------------------------------------------------------------------------------
# the search log: the AI Search plugin's own `/AiSearch/SearchLog`, since AiSearch/1.2.0.0
# --------------------------------------------------------------------------------
#
# Hourly, like playback, and for the same reason: a question about tonight's searches
# should not wait for a job that runs after midnight. Unlike playback there is no
# history to backfill and no `_history_raw` counterpart -- the plugin only ever keeps
# `retentionDays` (7 by default) of entries, and nothing existed on the server before
# this version shipped, so every earlier hourly partition is simply empty rather than
# unfilled. Collection starts at the hour the AI Search plugin began logging on the
# server: 2026-09-18 23:05 UTC, so the hour 2026-09-18-23:00 contains real entries
# that earlier hourly partitions do not.
#
# Two raw datasets per partition, one asset, the same shape `jellyfin_library_raw`
# uses for titles and genres: a search has many results, and flattening them into the
# search row would mean a delimited string or result_1/result_2/result_3.
SEARCHES_START = "2026-09-18-23:00"
searches_partitions = HourlyPartitionsDefinition(start_date=SEARCHES_START, end_offset=1)

SEARCHES_PREFIX = layout.prefix("jellyfin_searches")
SEARCH_RESULTS_PREFIX = layout.prefix("jellyfin_search_results")

_SEARCH_SCHEMA = pa.schema(
    [
        ("partition_hour", pa.timestamp("us", tz="UTC")),
        ("dt", pa.date32()),
        ("_extracted_at", pa.timestamp("us", tz="UTC")),
        ("id", pa.int64()),
        ("searched_at", pa.timestamp("us", tz="UTC")),
        ("kind", pa.string()),
        ("endpoint", pa.string()),
        ("method", pa.string()),
        ("status_code", pa.int32()),
        ("duration_ms", pa.int64()),
        ("search_term", pa.string()),
        ("user_id", pa.string()),
        ("user_name", pa.string()),
        ("is_api_key", pa.bool_()),
        ("client", pa.string()),
        ("client_version", pa.string()),
        ("device", pa.string()),
        ("device_id", pa.string()),
        # Raw, alongside its redacted counterparts below -- see the 2026-09-14
        # decision in homelab_datalake.privacy, which this pipeline follows exactly
        # the way raw.npm_access does.
        ("remote_address", pa.string()),
        ("client_hash", pa.string()),
        ("client_network", pa.string()),
        ("client_trust", pa.string()),
        ("user_agent", pa.string()),
        ("parameters", pa.string()),
        ("parent_id", pa.string()),
        ("parent_name", pa.string()),
        ("result_count", pa.int32()),
        ("total_record_count", pa.int32()),
        ("results_logged", pa.int32()),
        ("semantic_enabled", pa.bool_()),
        ("semantic_ran", pa.bool_()),
        ("semantic_skipped_reason", pa.string()),
        ("semantic_mode", pa.string()),
        ("semantic_duration_ms", pa.int64()),
        ("semantic_raw_hits", pa.int32()),
        ("semantic_matches", pa.int32()),
        ("semantic_error", pa.string()),
        ("mode", pa.string()),
        ("answer", pa.string()),
        ("_unmapped", pa.string()),
    ]
)

_SEARCH_RESULT_SCHEMA = pa.schema(
    [
        ("partition_hour", pa.timestamp("us", tz="UTC")),
        ("dt", pa.date32()),
        ("_extracted_at", pa.timestamp("us", tz="UTC")),
        ("search_id", pa.int64()),
        ("searched_at", pa.timestamp("us", tz="UTC")),
        ("position", pa.int32()),
        ("item_id", pa.string()),
        ("name", pa.string()),
        ("type", pa.string()),
        ("year", pa.int32()),
        ("series_name", pa.string()),
        ("season_number", pa.int32()),
        ("episode_number", pa.int32()),
        ("semantic", pa.bool_()),
        ("semantic_score", pa.float64()),
        ("semantic_rank", pa.int32()),
        ("reason", pa.string()),
        ("_unmapped", pa.string()),
    ]
)

CHECK_SEARCHES_RECONCILED = "searches_match_the_plugins_own_count"
CHECK_SEARCH_LOGGING_ENABLED = "search_logging_enabled_on_the_server"
CHECK_SEARCHES_NO_UNMAPPED = "no_unmapped_fields"


def _search_entry_key(row: dict):
    return row.get("id")


def _search_result_key(row: dict):
    search_id, position = row.get("search_id"), row.get("position")
    if search_id is None or position is None:
        return None
    return (search_id, position)


def _search_row_is_newer(candidate: dict, incumbent: dict) -> bool:
    new_at, old_at = candidate.get("_extracted_at"), incumbent.get("_extracted_at")
    if new_at is None:
        return False
    return old_at is None or new_at > old_at


def _merge_keyed(existing: list[dict], incoming: list[dict], schema: pa.Schema, key_fn) -> tuple[list[dict], int]:
    """Union two reads of one hour, newest `_extracted_at` per `key_fn(row)`.

    Same shape as `_merge_playback`, generalised over the key function because this
    asset merges two differently-keyed objects out of one partition window -- entries
    by `id`, results by `(search_id, position)` -- rather than the one composite key
    playback uses. The reason to merge rather than replace is the same one
    `jellyfin_playback_raw` documents: entries reach the log through an async queue,
    so a read that runs at the top of the hour can legitimately miss one that a later
    re-read of the same hour sees.
    """
    names = [f.name for f in schema]
    incoming_keys = {key_fn(row) for row in incoming}
    merged: dict = {}

    for row in list(existing) + list(incoming):
        normalised = {name: row.get(name) for name in names}
        key = key_fn(normalised)
        if key is None:
            continue
        incumbent = merged.get(key)
        if incumbent is None or _search_row_is_newer(normalised, incumbent):
            merged[key] = normalised

    retained_only_in_lake = sum(1 for key in merged if key not in incoming_keys)
    return list(merged.values()), retained_only_in_lake


@asset(
    partitions_def=searches_partitions,
    group_name="jellyfin",
    compute_kind="python",
    retry_policy=RetryPolicy(max_retries=3, delay=15),
    check_specs=[
        AssetCheckSpec(
            name=CHECK_SEARCHES_RECONCILED,
            asset="jellyfin_searches_raw",
            description=(
                "Fails when the entries this run wrote for its own hour do not "
                "cover every entry the plugin offered for that hour, or when the "
                "result rows written for those entries do not sum to their own "
                "resultsLogged. Both sides come from the same read, so a mismatch "
                "means the write or the merge dropped or duplicated something -- not "
                "that a request is still queued, which is invisible to both sides "
                "equally and only shows up once a later run re-reads the hour."
            ),
        ),
        AssetCheckSpec(
            name=CHECK_SEARCH_LOGGING_ENABLED,
            asset="jellyfin_searches_raw",
            description=(
                "Warns when the plugin reports search logging turned off on the "
                "server. Not an ingest failure -- the endpoint still answers, with "
                "an empty log -- but a warehouse silently going quiet about search "
                "activity is worth surfacing rather than discovering by absence."
            ),
        ),
        AssetCheckSpec(
            name=CHECK_SEARCHES_NO_UNMAPPED,
            asset="jellyfin_searches_raw",
            description=(
                "Warns when the plugin sent a field nothing here reads -- on the "
                "entry itself, on its nested semantic block, or on one of its "
                "results. The value is kept in _unmapped rather than dropped; this "
                "is the prompt to give it a column."
            ),
        ),
    ],
    description=(
        "One hour of the AI Search plugin's search log: every /Items, "
        "/Search/Hints, /Persons and /Artists request Jellyfin itself served, plus "
        "the plugin's own AI popup searches. Merged into the partition, never "
        "replaced -- see the module note above on why a later read of the same "
        "hour can add rows a first read could not see."
    ),
)
def jellyfin_searches_raw(context: AssetExecutionContext, lake: LakeStorage):
    start, end = context.partition_time_window

    base_url = os.environ.get("JELLYFIN_URL", "")
    api_key = os.environ.get("JELLYFIN_API_KEY", "")
    if not base_url or not api_key:
        raise ValueError("JELLYFIN_URL and JELLYFIN_API_KEY are required")
    salt = os.environ.get("CLIENT_IP_HASH_SALT", "")
    if not salt:
        # Failing here is deliberate, the same guard npm_access_raw runs -- see
        # _require_salt there. Defaulting to an empty salt would write reversible
        # hashes of real addresses, silently.
        raise ValueError(
            "CLIENT_IP_HASH_SALT is not set. Refusing to run rather than write "
            "reversible client hashes. Generate one with: openssl rand -hex 32"
        )

    parsed = jellyfin_source.search_log_window(start, end, base_url, api_key, salt)
    offered_entries = parsed.entries
    offered_results = parsed.results

    extracted_at = datetime.now(UTC)
    for row in offered_entries:
        row["partition_hour"] = start
        row["dt"] = row["searched_at"].date() if row["searched_at"] else start.date()
        row["_extracted_at"] = extracted_at
    for row in offered_results:
        row["partition_hour"] = start
        row["dt"] = row["searched_at"].date() if row["searched_at"] else start.date()
        row["_extracted_at"] = extracted_at

    projected_entries, _unmapped_entries = project(offered_entries, _SEARCH_SCHEMA)
    projected_results, _unmapped_results = project(offered_results, _SEARCH_RESULT_SCHEMA)

    entries_prefix = f"{SEARCHES_PREFIX}/partition_hour={start:%Y-%m-%dT%H:00:00}"
    entries_key = f"{entries_prefix}/data.parquet"
    existing_entries = _read_raw_rows(lake, entries_key, _SEARCH_SCHEMA)
    merged_entries, retained_entries = _merge_keyed(
        existing_entries, projected_entries, _SEARCH_SCHEMA, _search_entry_key
    )
    lake.delete_prefix(entries_prefix)
    written_entries = lake.write_table(
        entries_key, pa.Table.from_pylist(merged_entries, schema=_SEARCH_SCHEMA)
    )

    results_prefix = f"{SEARCH_RESULTS_PREFIX}/partition_hour={start:%Y-%m-%dT%H:00:00}"
    results_key = f"{results_prefix}/data.parquet"
    existing_results = _read_raw_rows(lake, results_key, _SEARCH_RESULT_SCHEMA)
    merged_results, retained_results = _merge_keyed(
        existing_results, projected_results, _SEARCH_RESULT_SCHEMA, _search_result_key
    )
    lake.delete_prefix(results_prefix)
    written_results = lake.write_table(
        results_key, pa.Table.from_pylist(merged_results, schema=_SEARCH_RESULT_SCHEMA)
    )

    offered_ids = {row["id"] for row in offered_entries if row.get("id") is not None}
    merged_ids = {row.get("id") for row in merged_entries}
    expected_result_rows = sum(
        row.get("results_logged") or 0 for row in offered_entries if row.get("id") is not None
    )
    actual_result_rows = sum(1 for row in merged_results if row.get("search_id") in offered_ids)
    # A subset check, not equality: the merge can legitimately keep an entry this
    # run's own query no longer offers -- the same reason jellyfin_playback_raw's own
    # sessions_only_in_lake exists -- so what has to hold is that nothing this run
    # collected went missing, not that the partition holds nothing else.
    entries_reconciled = offered_ids <= merged_ids
    results_reconciled = actual_result_rows == expected_result_rows

    context.log.info(
        "hour=%s..%s %d searches offered by the plugin, %d in the partition "
        "(was %d, %d kept that the plugin no longer offers), %d result rows",
        start, end, len(offered_entries), len(merged_entries), len(existing_entries),
        retained_entries, len(merged_results),
    )

    unmapped = parsed.unmapped
    if unmapped:
        context.log.warning(
            "hour=%s..%s the search log sent fields the schema does not name: %s",
            start, end, ", ".join(sorted(unmapped)),
        )
    if parsed.logging_enabled is False:
        context.log.warning(
            "hour=%s..%s search logging is turned off on the server", start, end,
        )

    yield Output(
        {"searches": len(merged_entries), "results": len(merged_results)},
        metadata={
            "searches_offered_by_plugin": len(offered_entries),
            "searches": len(merged_entries),
            "searches_before_merge": len(existing_entries),
            "searches_only_in_lake": retained_entries,
            "results": len(merged_results),
            "results_before_merge": len(existing_results),
            "results_only_in_lake": retained_results,
            "logging_enabled": parsed.logging_enabled,
            "retention_days": parsed.retention_days,
            "oldest_timestamp_on_server": MetadataValue.text(
                str(parsed.oldest_timestamp) if parsed.oldest_timestamp else "unknown"
            ),
            "bytes_written": written_entries + written_results,
            "unmapped_fields": MetadataValue.text(", ".join(sorted(unmapped)) or "none"),
            "extracted_at": MetadataValue.text(str(extracted_at)),
        },
    )

    yield AssetCheckResult(
        check_name=CHECK_SEARCHES_RECONCILED,
        passed=entries_reconciled and results_reconciled,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "entries_written": len(merged_entries),
            "entries_offered": len(offered_entries),
            "result_rows_for_offered_entries": actual_result_rows,
            "results_logged_by_offered_entries": expected_result_rows,
        },
    )

    yield AssetCheckResult(
        check_name=CHECK_SEARCH_LOGGING_ENABLED,
        passed=parsed.logging_enabled is True,
        severity=AssetCheckSeverity.WARN,
        metadata={"logging_enabled": parsed.logging_enabled},
    )

    yield AssetCheckResult(
        check_name=CHECK_SEARCHES_NO_UNMAPPED,
        passed=not unmapped,
        severity=AssetCheckSeverity.WARN,
        metadata={"fields": MetadataValue.text(", ".join(sorted(unmapped)) or "none")},
    )


# jellyfin_searches_hourly_schedule only re-reads a 3-hour window (`current`, `-1h`,
# `-2h`). On 28 Nov 2026 a 3h50m DNS outage left 15:00 and 16:00 aged out of that window
# before connectivity returned. Mirroring `jellyfin_playback_recent_raw`, this asset
# sweeps a 48-hour window in one paged query and settles every hour in it, writing only
# hours that are missing or whose entries/results changed.
RECENT_SEARCHES_HOURS = 48

_SEARCH_CONTENT = [f.name for f in _SEARCH_SCHEMA if f.name != "_extracted_at"]
_SEARCH_RESULT_CONTENT = [f.name for f in _SEARCH_RESULT_SCHEMA if f.name != "_extracted_at"]


class RecentSearchesConfig(Config):
    hours_back: int = RECENT_SEARCHES_HOURS


def _search_content(rows: list[dict], key_fn, fields: list[str]) -> dict:
    return {
        key_fn(row): tuple(row.get(name) for name in fields)
        for row in rows
        if key_fn(row) is not None
    }


def _settle_search_hour(
    lake: LakeStorage,
    hour: datetime,
    entries: list[dict],
    results: list[dict],
    extracted_at: datetime,
) -> bool:
    """Merge one hour of a fresh search-log read into the lake, writing only if missing or changed."""
    stamped_entries = [
        {
            **row,
            "partition_hour": hour,
            "dt": row["searched_at"].date() if row.get("searched_at") else hour.date(),
            "_extracted_at": extracted_at,
        }
        for row in entries
    ]
    stamped_results = [
        {
            **row,
            "partition_hour": hour,
            "dt": row["searched_at"].date() if row.get("searched_at") else hour.date(),
            "_extracted_at": extracted_at,
        }
        for row in results
    ]
    projected_entries, _ = project(stamped_entries, _SEARCH_SCHEMA)
    projected_results, _ = project(stamped_results, _SEARCH_RESULT_SCHEMA)

    entries_prefix = f"{SEARCHES_PREFIX}/partition_hour={hour:%Y-%m-%dT%H:00:00}"
    entries_key = f"{entries_prefix}/data.parquet"
    results_prefix = f"{SEARCH_RESULTS_PREFIX}/partition_hour={hour:%Y-%m-%dT%H:00:00}"
    results_key = f"{results_prefix}/data.parquet"

    entries_exists = lake.holds_parquet(entries_prefix)
    results_exists = lake.holds_parquet(results_prefix)

    existing_entries = _read_raw_rows(lake, entries_key, _SEARCH_SCHEMA) if entries_exists else []
    merged_entries, _ = _merge_keyed(
        existing_entries, projected_entries, _SEARCH_SCHEMA, _search_entry_key
    )
    existing_results = _read_raw_rows(lake, results_key, _SEARCH_RESULT_SCHEMA) if results_exists else []
    merged_results, _ = _merge_keyed(
        existing_results, projected_results, _SEARCH_RESULT_SCHEMA, _search_result_key
    )

    changed = False
    if not entries_exists or (
        _search_content(merged_entries, _search_entry_key, _SEARCH_CONTENT)
        != _search_content(existing_entries, _search_entry_key, _SEARCH_CONTENT)
    ):
        lake.delete_prefix(entries_prefix)
        lake.write_table(entries_key, pa.Table.from_pylist(merged_entries, schema=_SEARCH_SCHEMA))
        changed = True

    if not results_exists or (
        _search_content(merged_results, _search_result_key, _SEARCH_RESULT_CONTENT)
        != _search_content(existing_results, _search_result_key, _SEARCH_RESULT_CONTENT)
    ):
        lake.delete_prefix(results_prefix)
        lake.write_table(
            results_key, pa.Table.from_pylist(merged_results, schema=_SEARCH_RESULT_SCHEMA)
        )
        changed = True

    return changed


@asset(
    group_name="jellyfin",
    compute_kind="python",
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    description=(
        "Re-reads the last `hours_back` hours (48 by default) of AI Search log entries in "
        "one paged query and merges them into jellyfin_searches_raw's hourly partitions, "
        "writing only hours that are missing or changed. Covers outages longer than the "
        "hourly schedule's 3-hour window."
    ),
)
def jellyfin_searches_recent_raw(
    context: AssetExecutionContext, config: RecentSearchesConfig, lake: LakeStorage
):
    if config.hours_back < 1:
        raise ValueError("hours_back must be at least 1")
    base_url = os.environ.get("JELLYFIN_URL", "")
    api_key = os.environ.get("JELLYFIN_API_KEY", "")
    if not base_url or not api_key:
        raise ValueError("JELLYFIN_URL and JELLYFIN_API_KEY are required")
    salt = os.environ.get("CLIENT_IP_HASH_SALT", "")
    if not salt:
        raise ValueError(
            "CLIENT_IP_HASH_SALT is not set. Refusing to run rather than write "
            "reversible client hashes. Generate one with: openssl rand -hex 32"
        )

    end = datetime.now(UTC)
    floor = datetime.fromisoformat(SEARCHES_START).replace(tzinfo=UTC)
    start = max(
        (end - timedelta(hours=config.hours_back)).replace(minute=0, second=0, microsecond=0),
        floor,
    )
    parsed = jellyfin_source.search_log_window(start, end, base_url, api_key, salt)
    extracted_at = datetime.now(UTC)

    entries_by_hour: dict[datetime, list[dict]] = {}
    for row in parsed.entries:
        if row.get("searched_at") is not None:
            entries_by_hour.setdefault(_playback_hour(row["searched_at"]), []).append(row)

    results_by_hour: dict[datetime, list[dict]] = {}
    for row in parsed.results:
        if row.get("searched_at") is not None:
            results_by_hour.setdefault(_playback_hour(row["searched_at"]), []).append(row)

    # Walk every hour in the window, including quiet hours with 0 searches, so an outage
    # never leaves missing partition objects behind.
    last_hour = end.replace(minute=0, second=0, microsecond=0)
    hours: list[datetime] = []
    cursor = start
    while cursor <= last_hour:
        hours.append(cursor)
        cursor += timedelta(hours=1)

    rewritten = [
        hour
        for hour in hours
        if _settle_search_hour(
            lake, hour, entries_by_hour.get(hour, []), results_by_hour.get(hour, []), extracted_at
        )
    ]
    context.log.info(
        "re-read %s .. %s: %d searches across %d hours, %d hours missing/changed and rewritten",
        start, end, len(parsed.entries), len(hours), len(rewritten),
    )
    yield Output(
        {"searches": len(parsed.entries), "hours_rewritten": len(rewritten)},
        metadata={
            "window_start": MetadataValue.text(start.isoformat()),
            "window_end": MetadataValue.text(end.isoformat()),
            "searches_read": len(parsed.entries),
            "hours_checked": len(hours),
            "hours_rewritten": len(rewritten),
            "rewritten": MetadataValue.text(", ".join(f"{h:%Y-%m-%dT%H}" for h in rewritten) or "none"),
        },
    )
