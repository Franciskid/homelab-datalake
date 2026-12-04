"""Dagster code location.

Two things worth noticing here, because they are the design and not boilerplate.

The schedules build *yesterday* at 03:00, after logrotate has moved. Building
today's partition on a schedule would produce a partial day that a later run would
have to correct, which is exactly the ambiguity daily partitions exist to remove.

The nightly sources land between 03:00 and 03:45, the hourly ones through each hour,
and `analytics_hourly` at :55 every hour turns them into marts and publishes the serving
copy. That last job is what makes the numbers
the MCP layer serves the same age as the data underneath -- before it existed the
sources refreshed nightly and the marts refreshed whenever somebody remembered to
run dbt, which is a way of being wrong that never announces itself.

The failure sensor reuses the notification channel homelab_camera already has,
rather than inventing one. Alerting on failure is on PLAN.md's checklist; a second
alerting stack to maintain is not.
"""

import datetime

from dagster import (
    AssetSelection,
    DagsterRunStatus,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    MultiPartitionKey,
    RunRequest,
    RunsFilter,
    ScheduleEvaluationContext,
    SensorEvaluationContext,
    SkipReason,
    define_asset_job,
    in_process_executor,
    load_assets_from_modules,
    run_failure_sensor,
    run_status_sensor,
    schedule,
    sensor,
)
from dagster_dbt import DbtCliResource

from homelab_datalake import alerting, build_report, orphans, serving
from homelab_datalake.alerting import alert_payload
from homelab_datalake.assets import (
    ai_platform,
    backup,
    camera,
    dbt_marts,
    infra_control,
    jellyfin,
    litellm_spend,
    npm_access,
    publish,
    tmdb,
    warehouse,
)
from homelab_datalake.assets.npm_access import HOSTS, npm_partitions
from homelab_datalake.parsing.ai_platform_registry import WINDOW_DAYS
from homelab_datalake.resources import LakeStorage, NpmLogSources

all_assets = load_assets_from_modules(
    [npm_access, litellm_spend, jellyfin, camera, tmdb, ai_platform, dbt_marts,
     warehouse, publish, backup]
)

# mcp_api_access_raw is excluded and gets its own job below, the same way
# camera_zones_raw is excluded from camera_daily_job: it shares the "npm" group
# because it lands in the same raw.npm_access table, but it has its own partitions
# definition (its own start date -- see npm_access.MCP_API_LOG_START), and a job
# cannot mix two partitions definitions under one `partitions_def=`.
npm_daily_job = define_asset_job(
    name="npm_daily",
    selection=AssetSelection.groups("npm") - AssetSelection.keys("mcp_api_access_raw"),
    partitions_def=npm_partitions,
    description="Land one day of NPM logs for one host.",
)

# The raw asset alone, for backfills that should not rebuild the warehouse per day.
npm_backfill_job = define_asset_job(
    name="npm_backfill",
    selection=AssetSelection.assets(npm_access.npm_access_raw),
    partitions_def=npm_partitions,
    executor_def=in_process_executor,
    tags={"datalake/queue": "partition_ingest", "dagster/max_runtime": "1800"},
    description=(
        "Raw landing only. Used for backfills: rebuilding the warehouse once at the "
        "end is far cheaper than once per day, and the result is identical."
    ),
)

mcp_api_daily_job = define_asset_job(
    name="mcp_api_daily",
    selection=AssetSelection.assets(npm_access.mcp_api_access_raw),
    partitions_def=npm_access.mcp_api_partitions,
    description="Land one day of mcp.ai.fraserv.fr's own access log.",
)


litellm_daily_job = define_asset_job(
    name="litellm_daily",
    selection=AssetSelection.groups("litellm"),
    partitions_def=litellm_spend.spend_partitions,
    description="Land one day of LiteLLM spend.",
)


@schedule(
    job=litellm_daily_job,
    cron_schedule="15 3 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description="Yesterday's LLM spend, at 03:15 UTC -- after the log partitions.",
)
def litellm_daily_schedule(context: ScheduleEvaluationContext):
    day = context.scheduled_execution_time.date() - datetime.timedelta(days=1)
    yield RunRequest(run_key=f"litellm-{day.isoformat()}", partition_key=day.isoformat())


# Playback, the activity log and the account list are excluded and get their own jobs
# below: each has its own partitions definition -- hourly for playback, its own start
# date for the other two -- and everything in one asset job has to share one, the same
# reason camera_zones_raw is split out of camera_daily_job.
# Snapshot tables (agents, applications, schedules, and every other config/entity
# table in the registry) get one asset per day, same shape as jellyfin_daily below:
# small enough to re-read whole, so there is nothing to re-extract later.
ai_platform_snapshot_job = define_asset_job(
    name="ai_platform_snapshot",
    selection=AssetSelection.assets(*ai_platform.snapshot_asset_keys),
    partitions_def=ai_platform.ai_platform_partitions,
    # One process and one queue shared with ai_platform_window and ai_platform_sweep:
    # datalake_ro has CONNECTION LIMIT 3, and spawning multiprocess workers for 31 tables
    # inside the 8 GB daemon container wastes GBs of Python RSS for queries that finish in
    # seconds sequentially.
    executor_def=in_process_executor,
    tags={"datalake/queue": "ai_platform", "dagster/max_runtime": "900"},
    description="Today's snapshot of every config/entity table in the AI platform's database.",
)


@schedule(
    job=ai_platform_snapshot_job,
    cron_schedule="0 5 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description=(
        "Today's snapshot of every AI-platform config/entity table at 05:00 UTC, "
        "after the existing 03:xx sources and the 03:55 analytics build."
    ),
)
def ai_platform_snapshot_schedule(context: ScheduleEvaluationContext):
    for key in ai_platform.snapshot_partition_keys(context.scheduled_execution_time):
        yield RunRequest(run_key=f"ai-platform-snapshot-{key}", partition_key=key)


# The edge decisions and the global settings, hourly, from fraserv-infra's infra-control,
# which owns them since the cutover (docs/control/transfer.md there, step 4). Until then
# this job snapshotted the AI platform's edge_blocks / edge_guard_state / edge_digest_seen
# hourly; those tables are frozen now and still land in the 05:00 snapshot above, as
# history. A decision made in the Infra tab is queryable here within the hour.
infra_control_edge_job = define_asset_job(
    name="infra_control_hourly",
    selection=AssetSelection.assets("infra_control_raw"),
    partitions_def=infra_control.infra_control_partitions,
    description="Today's snapshot of infra-control: edge decisions, settings, change log.",
)


@schedule(
    job=infra_control_edge_job,
    cron_schedule="35 * * * *",
    default_status=DefaultScheduleStatus.RUNNING,
    description="infra-control into the lake hourly at :35, ahead of analytics at :55.",
)
def infra_control_hourly_schedule(context: ScheduleEvaluationContext):
    now = context.scheduled_execution_time
    key = now.astimezone(datetime.UTC).date().isoformat()
    yield RunRequest(run_key=f"infra-control-{key}-{now:%H}", partition_key=key)


# Event-shaped tables (usage_events, runs, run_steps, messages, and so on) get a
# trailing re-extraction window: every tick re-fires the last WINDOW_DAYS partitions,
# each overwriting its own day idempotently, so a row that changed after it first
# landed -- a run completing, an approval being decided -- is picked up on its next
# re-run rather than frozen at its first-seen values. Same shape as
# camera_late_arrival_schedule below, at a window sized for this platform's own
# lifecycles rather than the camera's -- see ai_platform_registry.WINDOW_DAYS.
ai_platform_window_job = define_asset_job(
    name="ai_platform_window",
    selection=AssetSelection.assets(*ai_platform.window_asset_keys),
    partitions_def=ai_platform.ai_platform_partitions,
    # One partition at a time and in-process: without this, the 05:10 schedule launched
    # all seven trailing days concurrently with up to 8 multiprocess step workers each,
    # breaching datalake_ro's CONNECTION LIMIT 3 and hitting the daemon's 8 GB memory cap
    # every morning (23-27 Nov 2026) -- killing workers after messages_raw wrote and before
    # runs_raw did, which then broke analytics_hourly's referential integrity test all day.
    executor_def=in_process_executor,
    tags={"datalake/queue": "ai_platform", "dagster/max_runtime": "1800"},
    description="Re-extract one day of every event-shaped AI-platform table.",
)


@schedule(
    job=ai_platform_window_job,
    cron_schedule="10 5 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description=(
        f"Re-extracts the trailing {WINDOW_DAYS} days of every event-shaped "
        "AI-platform table at 05:10 UTC, so a row that changes within that window "
        "after it first lands -- a run completing, an approval being decided -- is "
        "corrected rather than left at its first-seen values. Idempotent: each "
        "day's re-run overwrites only that day's own partition."
    ),
)
def ai_platform_window_schedule(context: ScheduleEvaluationContext):
    for key in ai_platform.window_partition_keys(context.scheduled_execution_time):
        yield RunRequest(
            run_key=f"ai-platform-window-{key}-{context.scheduled_execution_time:%Y%m%d}",
            partition_key=key,
        )


# The trailing window only corrects a row for seven days, and that left real errors: runs
# showing `calling_model` long after Postgres said `failed`, 2,556 media items deleted
# upstream, and a row that moved to a later day still sitting in its old partition. Each
# re-read overwrites one day with what that day holds now, so all three clear themselves.
ai_platform_sweep_job = define_asset_job(
    name="ai_platform_sweep",
    selection=AssetSelection.assets(*ai_platform.sweep_asset_keys),
    partitions_def=ai_platform.ai_platform_partitions,
    # One at a time and in-process: shares the ai_platform queue with snapshot and window,
    # keeping datalake_ro within CONNECTION LIMIT 3 and RSS under a single Python process.
    # max_runtime: a sweep takes under a minute. One whose process died used to sit
    # STARTED forever, holding the queue's only slot; run monitoring now fails it.
    executor_def=in_process_executor,
    tags={"datalake/queue": "ai_platform", "dagster/max_runtime": "900"},
    description="Re-extract one older day of every AI-platform table that can change.",
)


@schedule(
    job=ai_platform_sweep_job,
    cron_schedule="30 5 * * 0",
    # RUNNING, not STOPPED: a new schedule nobody starts is how the failure sensor stayed
    # dead for months. Same reasoning as notify_on_failure below.
    default_status=DefaultScheduleStatus.RUNNING,
    description=(
        "Sundays at 05:30 UTC, re-reads every day older than the trailing window, one "
        "run per day. Idempotent: each run overwrites only its own partition."
    ),
)
def ai_platform_sweep_schedule(context: ScheduleEvaluationContext):
    for key in ai_platform.sweep_partition_keys(context.scheduled_execution_time):
        yield RunRequest(
            run_key=f"ai-platform-sweep-{key}-{context.scheduled_execution_time:%Y%m%d}",
            partition_key=key,
        )


ai_platform_coverage_job = define_asset_job(
    # Named distinctly from the asset it selects: `define_asset_job` derives an op
    # inside the implicit `__ASSET_JOB` with the asset's own name, and giving this
    # job the identical name collided with it -- "Conflicting definitions... Op/Graph
    # definition names must be unique within a repository."
    name="ai_platform_coverage",
    selection=AssetSelection.assets(ai_platform.ai_platform_registry_coverage),
    description="Check the registry against ai_platform's live schema.",
)


@schedule(
    job=ai_platform_coverage_job,
    cron_schedule="20 5 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description=(
        "Compares ai_platform_registry.REGISTRY against information_schema.tables at "
        "05:20 UTC, so a table the platform adds later is caught rather than simply "
        "never arriving."
    ),
)
def ai_platform_coverage_schedule(context: ScheduleEvaluationContext):
    yield RunRequest(run_key=f"ai-platform-coverage-{context.scheduled_execution_time:%Y-%m-%d}")


jellyfin_daily_job = define_asset_job(
    name="jellyfin_daily",
    selection=(
        AssetSelection.groups("jellyfin")
        - AssetSelection.assets(
            jellyfin.jellyfin_playback_raw, jellyfin.jellyfin_activity_raw,
            jellyfin.jellyfin_users_raw, jellyfin.jellyfin_library_items_raw,
            jellyfin.jellyfin_activity_history_raw,
            jellyfin.jellyfin_playback_history_raw,
            jellyfin.jellyfin_playback_recent_raw,
            jellyfin.jellyfin_searches_raw,
            jellyfin.jellyfin_searches_recent_raw,
        )
    ),
    partitions_def=jellyfin.library_partitions,
    description="Snapshot the movie library.",
)

jellyfin_library_items_job = define_asset_job(
    name="jellyfin_library_items",
    selection=AssetSelection.assets(jellyfin.jellyfin_library_items_raw),
    partitions_def=jellyfin.library_items_partitions,
    description="Snapshot today's series, seasons, episodes, box sets and other videos.",
)

# Unpartitioned, and deliberately without a schedule: this is a one-time load, run
# once by hand after ACTIVITY_START moved back to the log's real first day. See
# ACTIVITY_START's own comment in assets/jellyfin.py for why the history arrives
# this way instead of a 1,030-partition backfill of jellyfin_activity_job below.
jellyfin_activity_history_job = define_asset_job(
    name="jellyfin_activity_history",
    selection=AssetSelection.assets(jellyfin.jellyfin_activity_history_raw),
    description="One-time, one-pass load of the full activity log history.",
)

# Unpartitioned and deliberately without a schedule, for the same reason as the
# activity history job above: a one-time load, run once by hand. See PLAYBACK_START's
# own comment in assets/jellyfin.py for why the plugin's back catalogue arrives this
# way rather than through 13,700 partitions of jellyfin_playback_job below -- or
# through one range run over them, which would write every one of those sessions into
# a single hour's object.
jellyfin_playback_history_job = define_asset_job(
    name="jellyfin_playback_history",
    selection=AssetSelection.assets(jellyfin.jellyfin_playback_history_raw),
    description="One-time, one-pass load of the full Playback Reporting history.",
)

# Gives long sessions their final duration; see RECENT_PLAYBACK_HOURS in
# assets/jellyfin.py. Run it by hand with a larger `hours_back` to repair history.
jellyfin_playback_recent_job = define_asset_job(
    name="jellyfin_playback_recent",
    selection=AssetSelection.assets(jellyfin.jellyfin_playback_recent_raw),
    executor_def=in_process_executor,
    tags={"datalake/queue": "partition_ingest", "dagster/max_runtime": "1800"},
    description="Re-read the last 48 hours of Playback Reporting rows and settle every hour in them.",
)

# Backfills any search hours missed during an outage longer than the hourly schedule's
# 3-hour window; see RECENT_SEARCHES_HOURS in assets/jellyfin.py.
jellyfin_searches_recent_job = define_asset_job(
    name="jellyfin_searches_recent",
    selection=AssetSelection.assets(jellyfin.jellyfin_searches_recent_raw),
    executor_def=in_process_executor,
    tags={"datalake/queue": "partition_ingest", "dagster/max_runtime": "1800"},
    description="Re-read the last 48 hours of AI Search log entries and settle any missing or changed hours.",
)

jellyfin_playback_job = define_asset_job(
    name="jellyfin_playback",
    selection=AssetSelection.assets(jellyfin.jellyfin_playback_raw),
    partitions_def=jellyfin.playback_partitions,
    executor_def=in_process_executor,
    tags={"datalake/queue": "partition_ingest", "dagster/max_runtime": "1800"},
    description="Land one hour of Playback Reporting plugin rows.",
)

jellyfin_activity_job = define_asset_job(
    name="jellyfin_activity",
    selection=AssetSelection.assets(jellyfin.jellyfin_activity_raw),
    partitions_def=jellyfin.activity_partitions,
    description="Land one day of the server activity log.",
)

jellyfin_users_job = define_asset_job(
    name="jellyfin_users",
    selection=AssetSelection.assets(jellyfin.jellyfin_users_raw),
    partitions_def=jellyfin.users_partitions,
    description="Snapshot today's account list.",
)

jellyfin_searches_job = define_asset_job(
    name="jellyfin_searches",
    selection=AssetSelection.assets(jellyfin.jellyfin_searches_raw),
    partitions_def=jellyfin.searches_partitions,
    executor_def=in_process_executor,
    tags={"datalake/queue": "partition_ingest", "dagster/max_runtime": "1800"},
    description="Land one hour of the AI Search plugin's search log.",
)


@schedule(
    job=jellyfin_daily_job,
    cron_schedule="30 3 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description=(
        "Today's library at 03:30 UTC. Today, not yesterday: a snapshot describes the "
        "library now, and dating it yesterday would invent a past that never existed."
    ),
)
def jellyfin_daily_schedule(context: ScheduleEvaluationContext):
    day = context.scheduled_execution_time.date()
    yield RunRequest(run_key=f"jellyfin-{day.isoformat()}", partition_key=day.isoformat())


@schedule(
    job=jellyfin_library_items_job,
    cron_schedule="32 3 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description=(
        "Today's series, seasons, episodes, box sets and other videos, at 03:32 UTC, "
        "two minutes after the movie snapshot. Today's, not yesterday's, for the same "
        "reason the movie snapshot is: this describes the library now. Measured at "
        "16.9s for the roughly 16,600 non-movie items on this server -- see "
        "parsing/jellyfin.py for why (`People` is not requested) and for what the "
        "same read cost with it included (612.5s)."
    ),
)
def jellyfin_library_items_schedule(context: ScheduleEvaluationContext):
    day = context.scheduled_execution_time.date()
    yield RunRequest(run_key=f"jellyfin-library-items-{day.isoformat()}", partition_key=day.isoformat())


@schedule(
    job=jellyfin_playback_job,
    cron_schedule="5 * * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description=(
        "Every hour at five past, re-materialising the current hour plus the three "
        "before it -- one combined schedule rather than camera's two, because "
        "playback's own partition grain is already hourly, so the same tick that lands "
        "a fresh hour can also be the late-arrival re-read. Four hours because the "
        "plugin does not expose whether a session is still open: the longest measured "
        "on this server is Amadeus at 6,761 seconds (1h52m), and this doubles that "
        "with room to spare. Idempotent by construction -- jellyfin_playback_raw "
        "merges into a partition rather than replacing it."
    ),
)
def jellyfin_playback_hourly_schedule(context: ScheduleEvaluationContext):
    current_hour = context.scheduled_execution_time.replace(
        minute=0, second=0, microsecond=0
    )
    for back in range(4):
        hour = current_hour - datetime.timedelta(hours=back)
        yield RunRequest(
            run_key=f"jellyfin-playback-{hour:%Y-%m-%d-%H}-{context.scheduled_execution_time:%Y%m%d%H%M}",
            partition_key=hour.strftime("%Y-%m-%d-%H:%M"),
        )


@schedule(
    job=jellyfin_searches_recent_job,
    cron_schedule="25 */2 * * *",
    default_status=DefaultScheduleStatus.RUNNING,
    description=(
        "Every two hours at :25, re-read the last 48 hours of AI Search log entries and "
        "settle any missing or changed hours so outages longer than 3 hours leave no gap."
    ),
)
def jellyfin_searches_recent_schedule(context: ScheduleEvaluationContext):
    yield RunRequest(run_key=f"jellyfin-searches-recent-{context.scheduled_execution_time:%Y-%m-%dT%H}")


@schedule(
    job=jellyfin_playback_recent_job,
    cron_schedule="20 */2 * * *",
    # RUNNING: a schedule nobody starts is how a fix ships and never runs.
    default_status=DefaultScheduleStatus.RUNNING,
    description=(
        "Every two hours at :20, re-read the last 48 hours of playback so a session that "
        "ran longer than the hourly asset's three-hour re-read still lands with its real "
        "duration."
    ),
)
def jellyfin_playback_recent_schedule(context: ScheduleEvaluationContext):
    yield RunRequest(run_key=f"jellyfin-playback-recent-{context.scheduled_execution_time:%Y-%m-%dT%H}")


@schedule(
    job=jellyfin_activity_job,
    cron_schedule="35 3 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description="Yesterday's activity log at 03:35 UTC -- a log day has to be over first.",
)
def jellyfin_activity_schedule(context: ScheduleEvaluationContext):
    day = context.scheduled_execution_time.date() - datetime.timedelta(days=1)
    yield RunRequest(run_key=f"jellyfin-activity-{day.isoformat()}", partition_key=day.isoformat())


@schedule(
    job=jellyfin_users_job,
    cron_schedule="38 3 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description=(
        "Today's account list at 03:38 UTC. Today's, not yesterday's: an account list "
        "has no history at the API, so the only date this snapshot can honestly carry "
        "is the one it was taken on."
    ),
)
def jellyfin_users_schedule(context: ScheduleEvaluationContext):
    day = context.scheduled_execution_time.date()
    yield RunRequest(run_key=f"jellyfin-users-{day.isoformat()}", partition_key=day.isoformat())


@schedule(
    job=jellyfin_searches_job,
    cron_schedule="10 * * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description=(
        "Every hour at ten past, re-materialising the current hour plus the two "
        "before it. The plugin writes search log entries through an async queue, "
        "so an entry stamped a few seconds before the top of the hour can still "
        "reach disk just after it turns -- the re-read is what catches that. "
        "Idempotent by construction -- jellyfin_searches_raw merges into a "
        "partition rather than replacing it."
    ),
)
def jellyfin_searches_hourly_schedule(context: ScheduleEvaluationContext):
    current_hour = context.scheduled_execution_time.replace(
        minute=0, second=0, microsecond=0
    )
    for back in range(3):
        hour = current_hour - datetime.timedelta(hours=back)
        yield RunRequest(
            run_key=f"jellyfin-searches-{hour:%Y-%m-%d-%H}-{context.scheduled_execution_time:%Y%m%d%H%M}",
            partition_key=hour.strftime("%Y-%m-%d-%H:%M"),
        )


# Zones are excluded and get their own job below. Everything in a partitioned job has
# to share one partitions definition, and a zone snapshot cannot honestly carry the
# event partitions' start date -- see `camera.ZONE_START`.
camera_daily_job = define_asset_job(
    name="camera_daily",
    selection=AssetSelection.groups("camera") - AssetSelection.keys("camera_zones_raw"),
    partitions_def=camera.camera_partitions,
    tags={"datalake/queue": "partition_ingest", "dagster/max_runtime": "1800"},
    description=(
        "Land one day of camera events, clips, logs, coverage spans and annotations."
    ),
)

camera_zones_job = define_asset_job(
    name="camera_zones",
    selection=AssetSelection.keys("camera_zones_raw"),
    partitions_def=camera.zone_partitions,
    description="Snapshot today's attention-zone configuration.",
)


@schedule(
    job=camera_daily_job,
    cron_schedule="45 3 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description="Yesterday's camera events at 03:45 UTC.",
)
def camera_daily_schedule(context: ScheduleEvaluationContext):
    day = context.scheduled_execution_time.date() - datetime.timedelta(days=1)
    yield RunRequest(run_key=f"camera-{day.isoformat()}", partition_key=day.isoformat())


@schedule(
    job=camera_daily_job,
    cron_schedule="20 * * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description=(
        "Re-reads the last two days hourly, because vision analysis lands hours after "
        "the event. Without this the summaries and confidences for yesterday evening "
        "would not appear until the next nightly run. Idempotent by construction: the "
        "mart keeps the newest version of each event."
    ),
)
def camera_late_arrival_schedule(context: ScheduleEvaluationContext):
    today = context.scheduled_execution_time.date()
    for back in (0, 1):
        day = today - datetime.timedelta(days=back)
        yield RunRequest(
            run_key=f"camera-late-{day.isoformat()}-{context.scheduled_execution_time:%Y%m%d%H}",
            partition_key=day.isoformat(),
        )


@schedule(
    job=camera_zones_job,
    cron_schedule="40 3 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description=(
        "Today's zone configuration at 03:40 UTC, five minutes before the events that "
        "will be read against it. Today's, not yesterday's: the camera has no history "
        "for a zone, so the only date this snapshot can honestly carry is the one it "
        "was taken on."
    ),
)
def camera_zones_schedule(context: ScheduleEvaluationContext):
    day = context.scheduled_execution_time.date()
    yield RunRequest(run_key=f"camera-zones-{day.isoformat()}", partition_key=day.isoformat())


@schedule(
    job=npm_backfill_job,
    cron_schedule="0 3 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description="Yesterday's partition for every host, at 03:00 UTC.",
)
def npm_daily_schedule(context: ScheduleEvaluationContext):
    """One run per host, so a failure on one machine does not block the other."""
    day = context.scheduled_execution_time.date() - datetime.timedelta(days=1)
    for host in HOSTS:
        key = MultiPartitionKey({"date": day.isoformat(), "host": host})
        yield RunRequest(run_key=f"npm-{host}-{day.isoformat()}", partition_key=key)


@schedule(
    job=npm_backfill_job,
    cron_schedule="40 * * * *",
    default_status=DefaultScheduleStatus.RUNNING,
    description=(
        "Today's partition for every host, hourly at :40, so the edge-threat report "
        "and its auto-block run at most an hour behind the proxy instead of a day."
    ),
)
def npm_today_hourly_schedule(context: ScheduleEvaluationContext):
    """Re-land today's partition. Landing is a full rewrite of the day's object, so
    running it every hour converges on the same rows the 03:00 run writes tomorrow.
    The run key carries the hour, or Dagster would skip every run after the first."""
    now = context.scheduled_execution_time
    day = now.date()
    for host in HOSTS:
        key = MultiPartitionKey({"date": day.isoformat(), "host": host})
        yield RunRequest(run_key=f"npm-today-{host}-{now:%Y-%m-%dT%H}", partition_key=key)


@schedule(
    job=mcp_api_daily_job,
    cron_schedule="10 3 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description="Yesterday's mcp.ai access log at 03:10 UTC, ahead of the NPM partitions.",
)
def mcp_api_daily_schedule(context: ScheduleEvaluationContext):
    day = context.scheduled_execution_time.date() - datetime.timedelta(days=1)
    yield RunRequest(run_key=f"mcp-api-{day.isoformat()}", partition_key=day.isoformat())


# Everything downstream of the raw partitions: load the lake into DuckDB, build and
# test the dbt models, then publish the serving copy. One job rather than three, so
# there is no window in which the marts are newer than the warehouse or the serving
# copy is newer than the marts.
analytics_job = define_asset_job(
    name="analytics_hourly",
    # Not the backup: nothing here reads it, and with one step at a time it held the
    # whole run for about a minute every hour, listing 106k objects in two buckets.
    # It runs on its own, at :25 (lake_backup_hourly).
    selection=(AssetSelection.groups("warehouse") - AssetSelection.assets(backup.lake_backup))
    | AssetSelection.assets(dbt_marts.dbt_marts),
    # One at a time: an overrun used to meet the next hour's run on DuckDB's write lock,
    # and both failed. The next one now waits its turn. See run_queue in dagster.yaml.
    # max_runtime: 291 successful runs took at most 1,190 s. On 16 Nov 2026 a run whose
    # process had died stayed STARTED for five days, and every later run queued behind
    # it, because the queue allows one. Run monitoring (dagster.yaml) now fails a run
    # past 90 minutes, worker or no worker, and the next one starts.
    tags={"datalake/queue": "analytics", "dagster/max_runtime": "5400"},
    # One step at a time. Unbounded, a full rebuild ran its DuckDB-heavy steps side by
    # side and filled the host's memory. Measured under the 8 GB cap on 21 Nov 2026 at
    # two at a time, the two lake publishes together peaked at 7.5 GB, too close to the
    # cap with the hourly ingest jobs sharing the container. One at a time costs a few
    # minutes a run. See src/homelab_datalake/duck.py.
    config={"execution": {"config": {"multiprocess": {"max_concurrent": 1}}}},
    description=(
        "Reload the raw tables whose objects changed in the lake, build and test the dbt "
        "models downstream of them, publish the serving copy the MCP layer reads. "
        "Everything is rebuilt once a day and after any code change; to force it, run "
        "with the tag datalake/full_rebuild=true. See rebuild_state.py."
    ),
)


@schedule(
    job=analytics_job,
    cron_schedule="55 * * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description=(
        "Hourly at :55, after the last hourly source (finance, :50), so the marts are "
        "never more than an hour behind what landed. The nightly sources are done by "
        "03:45 and picked up at 03:55, which is also the day's full rebuild. The MCP "
        "reads the published serving copy, so an hourly rebuild never blocks a reader. "
        "Named analytics_daily until 27 Oct 2026; runs before that are under the old "
        "name in the run history."
    ),
)
def analytics_hourly_schedule(context: ScheduleEvaluationContext):
    yield RunRequest(run_key=f"analytics-{context.scheduled_execution_time:%Y-%m-%dT%H}")


lake_backup_job = define_asset_job(
    name="lake_backup_hourly",
    selection=AssetSelection.assets(backup.lake_backup),
    executor_def=in_process_executor,
    tags={"datalake/queue": "backup", "dagster/max_runtime": "3600"},
    description="Mirror raw/ into the backup bucket. Server-side copies of what is new.",
)


@schedule(
    job=lake_backup_job,
    cron_schedule="25 * * * *",
    default_status=DefaultScheduleStatus.RUNNING,
    description=(
        "Hourly at :25, away from analytics_hourly at :55. Until 4 Dec 2026 it was the "
        "first step of that job, which waited on it."
    ),
)
def lake_backup_schedule(context: ScheduleEvaluationContext):
    yield RunRequest(run_key=f"lake-backup-{context.scheduled_execution_time:%Y-%m-%dT%H}")


@run_failure_sensor(
    description="Opens an incident on the AI platform when a run fails.",
    # RUNNING, not STOPPED.
    #
    # This was STOPPED by default and nobody ever started it, so it was dead twice
    # over: no webhook *and* not running. The cost was measured. On 29 Aug 2026 the
    # LiteLLM ingest failed because its Postgres network had gone, and the camera
    # late-arrival schedule failed every hour for eighteen hours. Both were found by
    # reading run records by hand, two days later.
    #
    # A sensor that only writes to a log is worth little; a sensor that is switched
    # off is worth nothing. Starting by default costs one tick per failed run, and the
    # tick itself is the record -- it is visible in the Dagster UI beside the run,
    # which is where somebody looking at a red asset already is.
    #
    # It was still not enough. The sensor ran, and it had no webhook to deliver to, so
    # it logged -- and analytics_daily (this job's name then) failed every night from
    # 4 to 11 Sep 2026 while the serving copy every reader depends on stayed frozen at 2 Sep. Eight
    # days, into a log nobody reads. Failures now go to the AI platform, which is
    # where incidents already live and where something actually looks at them.
    default_status=DefaultSensorStatus.RUNNING,
)
def notify_on_failure(context):
    """Reports a failed run, and opens an incident if the platform is configured.

    Logging loudly and doing nothing is better than a sensor that raises on every
    failure -- that turns one broken run into two, and buries the original error.
    """
    run = context.dagster_run
    # The job and the partition, not only the exception text. Diagnosing the two
    # August failures meant going back to the run records to find out *which*
    # partition of which job had died; the message should carry that already.
    partition = run.tags.get("dagster/partition") or "-"
    message = (
        f"homelab-datalake run failed: job={run.job_name} partition={partition} "
        f"run_id={run.run_id} -- {context.failure_event.message}"
    )

    detail = context.failure_event.message or ""
    if run.job_name == "analytics_hourly":
        # The run's own message only names the step that failed. The report names
        # what actually broke, and says the rest was published.
        report = build_report.read(run.run_id)
        if report["failures"]:
            detail = build_report.summary(report)
    payload = alert_payload(
        job_name=run.job_name,
        partition=partition,
        run_id=run.run_id,
        detail=detail,
    )
    if alerting.deliver(payload, context.log):
        context.log.info("opened a platform incident for %s/%s: %s", run.job_name, partition, message)


@run_status_sensor(
    run_status=DagsterRunStatus.SUCCESS,
    monitored_jobs=[analytics_job],
    default_status=DefaultSensorStatus.RUNNING,
    description="Resolves the analytics_hourly incidents once a run succeeds again.",
)
def resolve_on_recovery(context):
    """Nothing ever resolved these before: the 14 Nov 2026 incident was still open a
    week later. The platform ignores a resolve for a fingerprint with nothing open."""
    today = datetime.datetime.now(datetime.UTC).date()
    alerting.deliver(
        alerting.resolved_payload(alerting.recovery_fingerprints("analytics_hourly", "-", today)),
        context.log,
    )


@sensor(
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus.RUNNING,
    description="Fails runs whose process died with the container (a deploy or a crash) right away.",
)
def fail_orphaned_runs(context: SensorEvaluationContext):
    """See orphans.py. Marking the run failed is what lets the queue move on, and it
    goes through notify_on_failure like any other failed run."""
    started_at = orphans.container_started_at()
    if started_at is None:
        return SkipReason("not running in the daemon container")
    records = context.instance.get_run_records(
        RunsFilter(statuses=[DagsterRunStatus.STARTED, DagsterRunStatus.STARTING])
    )
    dead = orphans.orphaned(records, started_at)
    when = datetime.datetime.fromtimestamp(started_at, datetime.UTC).isoformat()
    for record in dead:
        context.instance.report_run_failed(
            record.dagster_run,
            f"Its process died with the datalake container, which restarted at {when}.",
        )
    if not dead:
        return SkipReason("no orphaned runs")
    return SkipReason(f"failed {len(dead)} orphaned run(s): {[r.dagster_run.run_id for r in dead]}")


@sensor(
    minimum_interval_seconds=600,
    default_status=DefaultSensorStatus.RUNNING,
    description=(
        "Alerts when the serving copy every reader uses has not been published for "
        f"{alerting.STALE_AFTER_HOURS} hours, whatever the cause, and again every day it stays so."
    ),
)
def serving_freshness(context: SensorEvaluationContext):
    """The alert that was missing from 16 to 21 Nov 2026: nothing failed, runs only
    queued behind a dead one, and the warehouse froze without a word.

    The cursor holds the days already alerted, so each stale day notifies once, and
    recovery resolves exactly those.
    """
    import json

    now = datetime.datetime.now(datetime.UTC)
    alerted: list[str] = json.loads(context.cursor) if context.cursor else []
    last = serving.published_at()
    stale = last is None or now - last > datetime.timedelta(hours=alerting.STALE_AFTER_HOURS)

    if not stale:
        if alerted:
            fingerprints = [alerting.stale_fingerprint(datetime.date.fromisoformat(d)) for d in alerted]
            if alerting.deliver(alerting.resolved_payload(fingerprints, now), context.log):
                context.update_cursor(json.dumps([]))
        return SkipReason(f"serving copy published {last.isoformat()}")

    day = now.date().isoformat()
    if day in alerted:
        return SkipReason(f"stale since {last}; already alerted today")
    queued = context.instance.get_runs_count(
        RunsFilter(job_name="analytics_hourly", statuses=[DagsterRunStatus.QUEUED])
    )
    running = context.instance.get_run_records(
        RunsFilter(job_name="analytics_hourly", statuses=[DagsterRunStatus.STARTED]), limit=1
    )
    failed = context.instance.get_run_records(
        RunsFilter(job_name="analytics_hourly", statuses=[DagsterRunStatus.FAILURE]), limit=1
    )
    detail = f"{queued} analytics_hourly run(s) queued."
    if running:
        started = running[0].start_time
        detail += (
            f" Run {running[0].dagster_run.run_id} has been STARTED since "
            f"{datetime.datetime.fromtimestamp(started, datetime.UTC).isoformat() if started else '?'}."
        )
    if failed:
        detail += f" Last failed run: {failed[0].dagster_run.run_id}."
    if alerting.deliver(alerting.stale_payload(day=now.date(), last_publish=last, detail=detail, now=now), context.log):
        context.update_cursor(json.dumps([*alerted, day]))
    return SkipReason(f"stale since {last}; alerted")


defs = Definitions(
    assets=all_assets,
    jobs=[npm_daily_job, npm_backfill_job, mcp_api_daily_job, litellm_daily_job,
          ai_platform_snapshot_job, infra_control_edge_job, ai_platform_window_job, ai_platform_sweep_job,
          ai_platform_coverage_job,
          jellyfin_daily_job, jellyfin_library_items_job, jellyfin_playback_job,
          jellyfin_playback_history_job, jellyfin_playback_recent_job, jellyfin_activity_job,
          jellyfin_activity_history_job, jellyfin_users_job, jellyfin_searches_job,
          jellyfin_searches_recent_job,
          camera_daily_job, camera_zones_job, analytics_job, lake_backup_job],
    schedules=[npm_today_hourly_schedule, infra_control_hourly_schedule, npm_daily_schedule, mcp_api_daily_schedule, litellm_daily_schedule,
               ai_platform_snapshot_schedule, ai_platform_window_schedule,
               ai_platform_sweep_schedule,
               ai_platform_coverage_schedule, jellyfin_daily_schedule,
               jellyfin_library_items_schedule, jellyfin_playback_hourly_schedule,
               jellyfin_playback_recent_schedule,
               jellyfin_activity_schedule, jellyfin_users_schedule,
               jellyfin_searches_hourly_schedule, jellyfin_searches_recent_schedule, camera_daily_schedule,
               camera_late_arrival_schedule, camera_zones_schedule, analytics_hourly_schedule,
               lake_backup_schedule],
    sensors=[notify_on_failure, resolve_on_recovery, serving_freshness, fail_orphaned_runs],
    resources={
        "lake": LakeStorage.from_env(),
        "npm_logs": NpmLogSources.from_env(),
        "dbt": DbtCliResource(project_dir=dbt_marts.dbt_project),
    },
)


# --------------------------------------------------------------------------------
# Sources added 2026-09-15: the Prometheus stream, the status page, Radarr, Sonarr and
# Jellyseerr, fraserv's host logs, Keycloak sign-ins. See docs/METRICS_STREAMING_PLAN.md.
#
# Merged in as a second Definitions rather than written into the lists above, so the
# sources other branches add there do not collide with these lines.
# --------------------------------------------------------------------------------

from homelab_datalake.assets import (  # noqa: E402
    host_logs,
    keycloak,
    media_pipeline,
    prometheus,
    status_page,
)

_added_sources = (prometheus, status_page, media_pipeline, host_logs, keycloak, infra_control)

defs = Definitions.merge(
    defs,
    Definitions(
        assets=[a for module in _added_sources for a in module.ASSETS],
        jobs=[j for module in _added_sources for j in module.JOBS],
        schedules=[s for module in _added_sources for s in module.SCHEDULES],
        sensors=prometheus.SENSORS,
    ),
)


# --------------------------------------------------------------------------------
# Finance, added 2026-09-29: the banking tracker's ledger. Merged separately for the same
# reason as the block above.
# --------------------------------------------------------------------------------

from homelab_datalake.assets import finance  # noqa: E402

defs = Definitions.merge(
    defs,
    Definitions(assets=finance.ASSETS, jobs=finance.JOBS, schedules=finance.SCHEDULES),
)


# --------------------------------------------------------------------------------
# Official statistics, added 2026-11-14: Eurostat and the SSMSI for politico.fraserv.fr.
# Merged separately for the same reason as the blocks above.
# --------------------------------------------------------------------------------

from homelab_datalake.assets import official_statistics  # noqa: E402

defs = Definitions.merge(
    defs,
    Definitions(assets=official_statistics.ASSETS, jobs=official_statistics.JOBS,
                schedules=official_statistics.SCHEDULES),
)

# --------------------------------------------------------------------------------
# First names, added 2026-11-17: the Insee's Fichier des prénoms, cut for politico.fraserv.fr (assets/first_names.py).
# --------------------------------------------------------------------------------

from homelab_datalake.assets import first_names  # noqa: E402

defs = Definitions.merge(
    defs,
    Definitions(assets=first_names.ASSETS, jobs=first_names.JOBS, schedules=first_names.SCHEDULES),
)

# Indicators by département for « Croiser deux chiffres », added 2026-11-17 (assets/department_indicators.py).
from homelab_datalake.assets import department_indicators  # noqa: E402

defs = Definitions.merge(
    defs,
    Definitions(assets=department_indicators.ASSETS, jobs=department_indicators.JOBS, schedules=department_indicators.SCHEDULES),
)

# --------------------------------------------------------------------------------
# Poll ingestion, added 2026-11-15: the latest voting-intention polls for politico.fraserv.fr,
# discovered, read and validated every morning (assets/polls_ingestion.py).
# --------------------------------------------------------------------------------

from homelab_datalake.assets import polls_ingestion  # noqa: E402

defs = Definitions.merge(
    defs,
    Definitions(assets=polls_ingestion.ASSETS, jobs=polls_ingestion.JOBS, schedules=polls_ingestion.SCHEDULES),
)

# --------------------------------------------------------------------------------
# Positions collection, added 2026-11-15: the candidates' statements, votes and programmes, collected on a schedule for
# politico.fraserv.fr's positions pipeline and exported as deltas for the Mac (assets/positions_collection.py).
# --------------------------------------------------------------------------------

from homelab_datalake.assets import positions_collection  # noqa: E402

defs = Definitions.merge(
    defs,
    Definitions(assets=positions_collection.ASSETS, jobs=positions_collection.JOBS, schedules=positions_collection.SCHEDULES),
)
