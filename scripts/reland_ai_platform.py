"""Re-land AI-platform tables for a range of days, in this process, one partition at a time.

For a change to how a table lands -- a derived column added, a value now offloaded --
that the landed history should have too, without waiting for the Sunday sweep (which
also skips the tables with objects behind their rows). It runs the same asset code a
scheduled run does, so what it writes is what a run would write, one partition and one
Postgres connection at a time, within datalake_ro's CONNECTION LIMIT 3.

Run it inside the daemon container, which has the lake and Postgres settings:

    docker exec datalake-daemon python /app/scripts/reland_ai_platform.py \\
        run_steps messages runs email_sends --start 2026-06-15

Every check result is printed; the script exits non-zero if any failed.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, date, datetime, timedelta

from dagster import AssetCheckResult, Output, build_asset_context

from homelab_datalake.assets.ai_platform import AI_PLATFORM_START, ai_platform_asset_by_table
from homelab_datalake.resources import LakeStorage


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("tables", nargs="+", help="registry names, e.g. run_steps messages")
    parser.add_argument("--start", default=AI_PLATFORM_START)
    parser.add_argument("--end", default=datetime.now(UTC).date().isoformat())
    args = parser.parse_args(argv)

    assets = {}
    for table in args.tables:
        asset = ai_platform_asset_by_table.get(f"platform_{table}")
        if asset is None:
            parser.error(f"no such AI-platform table: {table}")
        assets[table] = asset

    lake = LakeStorage.from_env()
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    failed = 0
    for table, asset in assets.items():
        rows = oversized = 0
        day = start
        while day <= end:
            events = list(asset(build_asset_context(partition_key=day.isoformat()), lake))
            output = next(e for e in events if isinstance(e, Output))
            rows += output.metadata["rows_extracted"].value
            oversized += output.metadata["oversized_values"].value
            for check in (e for e in events if isinstance(e, AssetCheckResult)):
                if not check.passed:
                    failed += 1
                    print(f"FAILED {table} {day} {check.check_name}: {check.metadata}", flush=True)
            day += timedelta(days=1)
        print(f"{table}: {start}..{end}, {rows} rows, {oversized} oversized values offloaded", flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
