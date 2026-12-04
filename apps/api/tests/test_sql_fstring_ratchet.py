"""Ratchet: no new f-string ``.execute()`` sites.

DataFlow interpolates SQL through the canonical helpers (``quote_sql_identifier``,
``quote_table_ref``, bind params). A raw ``.execute(f"...{expr}...")`` call can
still be legitimate for already-quoted identifiers, but every new one is a fresh
injection surface that must be justified. The suite may only shrink from the
measured baseline — fix a site and the budget grows tighter.
"""

from __future__ import annotations

import pathlib
import re

BASELINE = 577

_PATTERN = re.compile(r"\.execute\(\s*f['\"]")
_ROOTS = ("services", "connectors", "src", "routers")


def _count_sites() -> tuple[int, dict[str, int]]:
    api = pathlib.Path(__file__).resolve().parents[1]
    per_file: dict[str, int] = {}
    for root in _ROOTS:
        for path in sorted((api / root).rglob("*.py")):
            n = len(_PATTERN.findall(path.read_text(errors="replace")))
            if n:
                per_file[str(path.relative_to(api))] = n
    return sum(per_file.values()), per_file


def test_no_new_fstring_execute_sites() -> None:
    total, per_file = _count_sites()
    assert total <= BASELINE, (
        f"f-string .execute() count grew {BASELINE} -> {total}; interpolate "
        "identifiers via quote_sql_identifier/quote_table_ref or bind params "
        f"instead. Offenders: {per_file}"
    )


# The same surface one step removed: an f-string statement assigned to a name
# (or returned) and executed later. Moving ``.execute(f"...")`` into a variable
# does not make it safer; values belong in bind parameters either way.
STATEMENT_BASELINE = 243

_STATEMENT = re.compile(
    r"(?:=|\breturn)\s*\(?\s*(?:#[^\n]*\n\s*)?f[\"'](?:SELECT|INSERT|UPDATE|DELETE|MERGE|WITH)\b"
)


def test_no_new_fstring_sql_statements() -> None:
    api = pathlib.Path(__file__).resolve().parents[1]
    per_file: dict[str, int] = {}
    for root in _ROOTS:
        for path in sorted((api / root).rglob("*.py")):
            n = len(_STATEMENT.findall(path.read_text(errors="replace")))
            if n:
                per_file[str(path.relative_to(api))] = n
    total = sum(per_file.values())
    assert total <= STATEMENT_BASELINE, (
        f"f-string SQL statements grew {STATEMENT_BASELINE} -> {total}; compose quoted "
        f"identifiers with bound values (copy_incremental.bind_statement) instead. Offenders: {per_file}"
    )


def test_the_statement_ratchet_sees_a_relocated_statement() -> None:
    sample = 'sql = (  # nosec\n    f"SELECT {cols} FROM {t} WHERE x = \'{v}\'"\n)\nreturn f"INSERT INTO {t}"\n'
    assert len(_STATEMENT.findall(sample)) == 2
