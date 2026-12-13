"""Guard for SQL written by an LLM: one read-only SELECT over an allow-list of tables, always limited.

This is defence in depth, not the main control. The main control is the identity the query runs as:
in production the agent's principal has SELECT on the allowed gold tables and nothing else.
"""

from __future__ import annotations

import re

FORBIDDEN = re.compile(
    r"\b(insert|update|delete|merge|drop|create|alter|grant|revoke|truncate|copy|call|use|set|"
    r"optimize|vacuum|refresh|msck|describe|show|load|cache|uncache|reset|restore|clone)\b",
    re.IGNORECASE,
)
TABLE_REF = re.compile(r"\b(?:from|join)\s+([`\w.]+)", re.IGNORECASE)
CTE_NAME = re.compile(r"(?:\bwith|,)\s*(\w+)\s+as\s*\(", re.IGNORECASE)
# Functions whose syntax contains FROM but no table: EXTRACT(DAY FROM d), TRIM(x FROM y), ...
FROM_FUNCS = re.compile(r"\b(?:extract|trim|substring|overlay|position)\s*\([^()]*\)", re.IGNORECASE)


class UnsafeSQL(ValueError):
    """The statement is not a single read-only SELECT over allowed tables."""


def guard_select(sql: str, allowed_tables: set[str], max_rows: int = 100) -> str:
    """Return a safe, row-limited version of `sql` or raise UnsafeSQL.

    Rules: one statement; starts with SELECT or WITH; no DDL/DML/admin keywords; every FROM/JOIN
    target is an allowed short table name (or a CTE defined in the query); results capped at max_rows.
    """
    text = sql.strip().rstrip(";").strip()
    if not text:
        raise UnsafeSQL("empty query")
    if ";" in text:
        raise UnsafeSQL("only one statement is allowed")
    if not re.match(r"^(select|with)\b", text, re.IGNORECASE):
        raise UnsafeSQL("only SELECT queries are allowed")
    bad = FORBIDDEN.search(text)
    if bad:
        raise UnsafeSQL(f"keyword not allowed: {bad.group(1).upper()}")

    ctes = {name.lower() for name in CTE_NAME.findall(text)}
    allowed = {t.lower() for t in allowed_tables}
    for ref in TABLE_REF.findall(FROM_FUNCS.sub(" ", text)):
        name = ref.strip("`").lower()
        if name.startswith("("):
            continue
        if "." in name:
            raise UnsafeSQL(f"use short table names only, got {ref}")
        if name not in allowed and name not in ctes:
            raise UnsafeSQL(f"table not allowed: {ref}. Allowed: {', '.join(sorted(allowed))}")

    return f"SELECT * FROM ({text}) AS q LIMIT {int(max_rows)}"
