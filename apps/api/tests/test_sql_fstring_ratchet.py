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

import pytest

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


# The same surface in the other spellings a statement takes (LOW-2). Each form
# keeps its own count, so a site moved from one spelling to another (a
# relocated ``.execute(f"...")`` re-typed as ``text(f"...")``) shows up as a
# growth of the form it moved to. Each baseline is the count measured at
# 9dab6eec1 (equal on 4d8cb9da4); they may only shrink.
_VERBS = r"(?:SELECT|INSERT|UPDATE|DELETE|MERGE|WITH)"
FORMS: dict[str, tuple[int, re.Pattern[str]]] = {
    # f"""SELECT ... / rf'''\n  WITH ...: a multi-line statement.
    "triple_quoted": (16, re.compile(r"\b(?:[rR][fF]|[fF][rR]?)(?:\"\"\"|''')\s*" + _VERBS + r"\b", re.I)),
    # f"select ... from" / f"insert into" / ...: the lower-case spelling.
    "lowercase_verb": (0, re.compile(
        r"\bf[\"']\s*(?:select\b[^\"'\n]*\bfrom\b|insert\s+into\b|update\s+\S+\s+set\b|"
        r"delete\s+from\b|merge\s+into\b|with\s+\w+\s+as\s*\()"
    )),
    "text_fstring": (125, re.compile(r"\btext\(\s*f[\"']")),
    "exec_driver_sql_fstring": (13, re.compile(r"\.exec_driver_sql\(\s*f[\"']")),
    "executemany_fstring": (6, re.compile(r"\.executemany\(\s*f[\"']")),
    # .execute("..." + x) / .execute(sql + " WHERE ..."): concatenation.
    "execute_concat": (11, re.compile(
        r"\.execute(?:many)?\(\s*(?:[rRfFbB]{0,2}\"[^\"\n]*\"|[rRfFbB]{0,2}'[^'\n]*'|[\w.]+)\s*\+"
    )),
    # sql += f" WHERE {col} = ..." / f" AND ...": a predicate built up in pieces.
    "fragment_append": (6, re.compile(r"\+=\s*f[\"']\s*(?:WHERE|AND)\b", re.I)),
}

_FORM_SAMPLES = {
    "triple_quoted": 'q = f"""\n    SELECT {cols} FROM {t}\n"""\n',
    "lowercase_verb": 'sql = f"select {cols} from {t} where x = {v}"\n',
    "text_fstring": 'conn.execute(sa.text(f"DELETE FROM {t}"))\n',
    "exec_driver_sql_fstring": 'conn.exec_driver_sql(f"DROP TABLE {t}")\n',
    "executemany_fstring": 'cur.executemany(f"INSERT INTO {t} VALUES (?)", rows)\n',
    "execute_concat": 'cur.execute("SELECT * FROM " + table)\ncur.execute(sql + " WHERE id = 1")\n',
    "fragment_append": 'sql += f" WHERE {col} = {v}"\nsql += f" and {c} IS NULL"\n',
}
_FORM_HITS = {"execute_concat": 2, "fragment_append": 2}


def _count_form(rx: re.Pattern[str]) -> tuple[int, dict[str, int]]:
    api = pathlib.Path(__file__).resolve().parents[1]
    per_file: dict[str, int] = {}
    for root in _ROOTS:
        for path in sorted((api / root).rglob("*.py")):
            n = len(rx.findall(path.read_text(errors="replace")))
            if n:
                per_file[str(path.relative_to(api))] = n
    return sum(per_file.values()), per_file


@pytest.mark.parametrize("form", sorted(FORMS))
def test_no_new_sql_statement_spellings(form: str) -> None:
    baseline, rx = FORMS[form]
    total, per_file = _count_form(rx)
    assert total <= baseline, (
        f"{form} SQL sites grew {baseline} -> {total}; compose quoted identifiers with "
        f"bound values (copy_incremental.bind_statement) instead. Offenders: {per_file}"
    )


@pytest.mark.parametrize("form", sorted(FORMS))
def test_each_statement_form_is_seen(form: str) -> None:
    _baseline, rx = FORMS[form]
    assert len(rx.findall(_FORM_SAMPLES[form])) == _FORM_HITS.get(form, 1)
    # Prose is not a statement: the forms stay specific to SQL.
    prose = 'msg = f"update on {db} changed the key"\nlog(f"with {n} rows")\nx = a + b\n'
    assert not rx.findall(prose)
