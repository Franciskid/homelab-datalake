"""Fields picked out of a platform JSON column while the row lands, in Python.

**The warehouse never parses a platform JSON column.** A JSON value from the AI
platform has no size bound worth the name -- Postgres allows a jsonb value up to
255 MB, and the platform keeps every tool result whole -- and DuckDB needs about
eight times a document's size to parse it. A 32.5 MB query_dataset result on 30 Nov
2026, parsed once per column by fct_agent_tool_call, took the 2 GB dbt build down
every hour from 1 to 4 Dec. Parsing it once only moved the line: at 120 MB a single
parse fails too (measured, 4 Dec 2026). Carrying a 250 MB value through DuckDB --
copying it, writing and reading Parquet, sorting rows that hold it -- is fine. Only
parsing it is not.

Here the value is already decoded: psycopg hands a jsonb column back as a `dict` or
`list`, so picking a field out costs a dictionary lookup, whatever the document's
size. The fields a model needs land as plain columns beside the original, which still
lands whole and unchanged. `tests/test_no_json_parsing_in_dbt.py` keeps the models
from parsing it again.

Each rule mirrors the DuckDB expression it replaces, so the marts hold what they held:

* `text`        -- `coalesce(json_extract_string(col, '$.k1'), ...)`: the first key
                   present with a non-null value; a string as itself, anything else
                   as its JSON text.
* `json`        -- `json_extract(col, '$.k')`: the value's JSON text, NULL when the
                   key is absent.
* `integer`     -- `try_cast(json_extract(col, '$.k') as bigint)`.
* `array_length`-- `case when json_type(col) = 'ARRAY' then json_array_length(col)
                   else 0 end`.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

RULES = ("text", "json", "integer", "array_length")


@dataclass(frozen=True)
class DerivedColumn:
    """A column computed from `source` as the row lands, beside it, not instead of it."""

    name: str
    source: str
    rule: str
    keys: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.rule not in RULES:
            raise ValueError(f"{self.name}: rule must be one of {RULES}")
        if self.rule == "array_length" and self.keys:
            raise ValueError(f"{self.name}: array_length reads the whole column, not a key")
        if self.rule in ("json", "integer") and len(self.keys) != 1:
            raise ValueError(f"{self.name}: rule {self.rule!r} takes exactly one key")
        if self.rule == "text" and not self.keys:
            raise ValueError(f"{self.name}: rule 'text' needs at least one key")

    @property
    def arrow_type_name(self) -> str:
        return "int64" if self.rule in ("integer", "array_length") else "string"


def dumps(value: Any) -> str:
    """JSON text the way DuckDB's json_extract wrote it: minified, characters unescaped."""
    return json.dumps(value, default=str, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _decoded(value: Any) -> Any:
    """The column as Python. A text column holding JSON is decoded; anything else
    that is not JSON reads as absent, which is what DuckDB's functions return for it."""
    if isinstance(value, (dict, list)) or value is None:
        return value
    if isinstance(value, (str, bytes)):
        try:
            return json.loads(value)
        except ValueError:
            return None
    return None


def _as_bigint(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return round(value) if value == value and abs(value) < 2**63 else None
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            return None
    return None


def derive(column: DerivedColumn, raw_value: Any) -> Any:
    value = _decoded(raw_value)
    if column.rule == "array_length":
        return len(value) if isinstance(value, list) else 0
    if not isinstance(value, dict):
        return None
    if column.rule == "text":
        for key in column.keys:
            found = value.get(key)
            if found is not None:
                return found if isinstance(found, str) else dumps(found)
        return None
    key = column.keys[0]
    if column.rule == "json":
        return dumps(value[key]) if key in value else None
    return _as_bigint(value.get(key))
