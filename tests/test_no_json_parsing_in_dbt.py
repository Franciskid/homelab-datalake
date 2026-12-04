"""No dbt model parses JSON, except bounded values named here.

The 1-4 Dec 2026 freeze was a model parsing a 32.5 MB tool payload ten times. Parsing
JSON in DuckDB costs about eight times the document, and a platform value has no size
bound, so the rule is structural rather than a size check: fields are read out of a
platform JSON column as it lands (parsing/derived.py) and models only carry the value.

Building JSON (to_json, json_object) is fine: its size follows from columns that are
already in memory. Reading it is what this file forbids.
"""

import re
from pathlib import Path

MODELS = Path(__file__).resolve().parents[1] / "dbt" / "models"

PARSING_FUNCTIONS = (
    "json", "json_extract", "json_extract_string", "json_extract_path",
    "json_extract_path_text", "json_value", "json_exists", "json_valid", "json_type",
    "json_array_length", "json_keys", "json_structure", "json_transform",
    "json_transform_strict", "from_json", "from_json_strict", "json_contains",
    "json_each", "json_tree", "read_json", "read_json_auto", "read_json_objects",
)
CALL = re.compile(r"\b(" + "|".join(PARSING_FUNCTIONS) + r")\s*\(\s*([A-Za-z_][\w.]*)?", re.IGNORECASE)
CAST = re.compile(r"::\s*json\b|\bas\s+json\s*\)|->>|->\s*'\$", re.IGNORECASE)

# Bounded by construction, so safe to parse.
WHOLE_FILE_ALLOWED = {
    # Parses DATALAKE_MANAGED_ORIGINS_JSON, a configuration string the operator writes.
    "intermediate/int_managed_origin_addresses.sql",
}
# The landing's own note of which values were offloaded: a few hundred bytes at most.
BOUNDED_COLUMNS = {"oversized"}


def _code(sql: str) -> str:
    sql = re.sub(r"/\*.*?\*/", " ", sql, flags=re.DOTALL)
    return re.sub(r"--[^\n]*", " ", sql)


def _violations(relative: str, sql: str) -> list[str]:
    if relative in WHOLE_FILE_ALLOWED:
        return []
    code = _code(sql)
    found = [
        f"{relative}: {match.group(0).strip()}"
        for match in CALL.finditer(code)
        if (match.group(2) or "").split(".")[-1].lower() not in BOUNDED_COLUMNS
    ]
    found += [f"{relative}: {match.group(0).strip()}" for match in CAST.finditer(code)]
    return found


def test_no_model_parses_json():
    violations = [
        violation
        for path in sorted(MODELS.rglob("*.sql"))
        for violation in _violations(str(path.relative_to(MODELS)), path.read_text())
    ]
    assert not violations, (
        "These models parse JSON in DuckDB, which runs a value of any size through the "
        "build's memory cap. Derive the field at landing instead "
        "(parsing/derived.py, TableSpec.derived):\n" + "\n".join(violations)
    )


def test_the_guard_catches_what_broke_the_lake():
    """The 1 Dec 2026 model, as it was, fails this check -- and the forms it allows pass."""
    assert _violations("marts/x.sql", "select json_extract_string(s.payload, '$.tool') from s")
    assert _violations("marts/x.sql", "select json_extract(payload, ['$.a', '$.b']) from s")
    assert _violations("marts/x.sql", "select payload::json from s")
    assert _violations("marts/x.sql", "select cast(payload as JSON) from s")
    assert _violations("marts/x.sql", "select payload->>'$.tool' from s")
    assert _violations("marts/x.sql", "select json_array_length(recipients) from s")
    assert not _violations("marts/x.sql", "select to_json(array_agg(json_object('a', a))) from s")
    assert not _violations("marts/x.sql", "select json_extract_string(m.oversized, '$.content.chars') from m")
    assert not _violations("marts/x.sql", "select list_filter(l, x -> x <> '') from s -- json_extract(payload)")
