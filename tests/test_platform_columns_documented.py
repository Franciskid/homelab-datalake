"""Every column the AI-platform landing adds is documented before it reaches production.

dbt's assert_every_column_is_documented reads the built warehouse, so it only runs on
the real hourly build. On 4 Dec 2026 the new `oversized` column reached production
undescribed on 14 sources and 3 staging models, and that test failed the first run.
These tests make the same check in CI, from the registry and the staging SQL.
"""

import re
from pathlib import Path

import duckdb
import pytest
import yaml

from homelab_datalake.assets.warehouse import empty_table_ddl
from homelab_datalake.parsing.ai_platform_registry import REGISTRY
from homelab_datalake.parsing.ai_platform_types import arrow_schema_for

DBT = Path(__file__).resolve().parents[1] / "dbt"
STAGING = DBT / "models" / "staging"


def _described(kind: str) -> dict[str, set[str]]:
    """Documented column names per source table ('sources') or per model ('models')."""
    out: dict[str, set[str]] = {}
    for path in (DBT / "models").rglob("*.yml"):
        doc = yaml.safe_load(path.read_text()) or {}
        if kind == "sources":
            entries = [t for s in doc.get("sources") or [] for t in s.get("tables") or []]
        else:
            entries = doc.get("models") or []
        for entry in entries:
            out[entry["name"]] = {
                c["name"] for c in entry.get("columns") or [] if str(c.get("description") or "").strip()
            }
    return out


SOURCES = _described("sources")
DECLARED = [spec for spec in REGISTRY if f"platform_{spec.name}" in SOURCES]


@pytest.mark.parametrize("spec", DECLARED, ids=lambda s: s.name)
def test_every_landed_column_of_a_declared_source_is_described(spec):
    landed = {field.name for field in arrow_schema_for(spec)}
    missing = sorted(landed - SOURCES[f"platform_{spec.name}"])
    assert not missing, f"platform_{spec.name}: describe {missing} in dbt/models/staging/_sources.yml"


STAGING_MODELS = sorted(STAGING.glob("stg_ai_platform_*.sql"))


@pytest.mark.parametrize("model", STAGING_MODELS, ids=lambda p: p.stem)
def test_every_column_a_platform_staging_model_produces_is_described(model):
    con = duckdb.connect()
    con.execute("CREATE SCHEMA raw")
    for spec in DECLARED:
        con.execute(empty_table_ddl(f"raw.platform_{spec.name}", arrow_schema_for(spec)))
    sql = re.sub(r"\{\{\s*source\('raw',\s*'([a-z_0-9]+)'\)\s*\}\}", r"raw.\1", model.read_text())
    con.execute(f"CREATE VIEW m AS {sql}")
    produced = [row[0] for row in con.execute("DESCRIBE m").fetchall()]
    missing = sorted(set(produced) - _described("models").get(model.stem, set()))
    assert not missing, f"{model.stem}: describe {missing} in dbt/models/staging/_staging.yml"
