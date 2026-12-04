"""Character set and collation equality of a planned column vs the live one.

A ``COLLATE`` clause is not spelling. It is the column's equality contract
(case and accent folding, D205) and, on MySQL/MariaDB, its character set
(``latin1_swedish_ci`` is latin1, ``utf8mb3_general_ci`` cannot hold an
emoji). Stripping it made a destination someone moved from ``utf8mb4_bin`` to
``latin1_swedish_ci`` compare equal to the plan (review of PR #448).

The plan's column DDL carries no collation (the Decision Artifact drops it),
so a bare planned string column means: the plan's character set (MySQL:
``utf8mb4``, Datawrap's create charset) at either the database default
collation, or the case- and accent-sensitive collation Datawrap's own CREATE
stamps for a case-sensitive source (``utf8mb4_bin``, ``Latin1_General_BIN``).
A different character set, or a collation that folds case or accents, is a
different column. When the plan names a collation, the live one must be in
the same character set and sensitivity class (MySQL) or carry the same name
(other engines). A live column at the database default compared with a plan
that names a collation is unknown, so it does not match.

Real MySQL/MariaDB introspection spells these as (checked on MariaDB 10.11):
``VARCHAR(10) CHARACTER SET utf8mb4`` (database default),
``VARCHAR(10) COLLATE utf8mb4_bin`` / ``COLLATE latin1_swedish_ci`` (any
other collation, no CHARACTER SET), and, for a key column at the default,
``VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

_COLLATE_RE = re.compile(
    r"\s+COLLATE\s+(\"[^\"]+\"|`[^`]+`|'[^']+'|[^\s]+)(\s+NONDETERMINISTIC\b)?",
    re.IGNORECASE,
)
_CHARSET_RE = re.compile(
    r"\s+(?:CHARACTER\s+SET|CHARSET)\s+[\"'`]?([A-Za-z0-9_]+)[\"'`]?",
    re.IGNORECASE,
)
#: MySQL charset aliases (``utf8`` has meant ``utf8mb3`` since 8.0).
_CHARSET_ALIAS = {"utf8": "utf8mb3"}
#: The character set Datawrap creates MySQL/MariaDB text columns in.
_MYSQL_PLAN_CHARSET = "utf8mb4"


@dataclass(frozen=True)
class TextAttributes:
    """A column type split into its base and its character attributes."""

    base: str
    charset: str
    collation: str
    nondeterministic: bool
    tail: str
    charset_spelled: str = ""


def split_text_attributes(type_sql: str | None) -> TextAttributes:
    """``VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin`` → its parts.

    ``collation`` keeps the original spelling (unquoted); ``tail`` is the
    attribute text exactly as written, for a caller that re-emits it.
    """
    text = str(type_sql or "").strip()
    charset_m = _CHARSET_RE.search(text)
    collate_m = _COLLATE_RE.search(text)
    starts = [m.start() for m in (charset_m, collate_m) if m]
    tail = text[min(starts):].strip() if starts else ""
    base = _COLLATE_RE.sub("", _CHARSET_RE.sub("", text)).strip()
    collation = ""
    if collate_m:
        collation = collate_m.group(1).strip().strip("\"`'")
    charset = charset_m.group(1).lower() if charset_m else ""
    return TextAttributes(
        base=base,
        charset=_CHARSET_ALIAS.get(charset, charset),
        collation=collation,
        nondeterministic=bool(collate_m and collate_m.group(2)),
        tail=tail,
        charset_spelled=charset_m.group(1) if charset_m else "",
    )


def text_attributes_ddl(attrs: TextAttributes, dest_db: str = "") -> str:
    """The CHARACTER SET / COLLATE clauses to re-emit, in their original spelling.

    ``NONDETERMINISTIC`` is how PostgreSQL introspection marks the collation,
    not DDL, so it is left off; a PostgreSQL collation name is quoted
    (``"en-x-icu"`` is case-sensitive and not a bare identifier).
    """
    from services.dest_dialect_facts import _normalize_dest_db

    parts: list[str] = []
    if attrs.charset_spelled:
        parts.append(f"CHARACTER SET {attrs.charset_spelled}")
    if attrs.collation:
        name = attrs.collation
        if _normalize_dest_db(dest_db) == "postgresql":
            name = '"' + name.replace('"', "") + '"'
        parts.append(f"COLLATE {name}")
    return " ".join(parts)


def _is_mysql(dest_db: str) -> bool:
    from services.dest_dialect_facts import _normalize_dest_db

    return _normalize_dest_db(dest_db) in {"mysql", "mariadb"}


def mysql_charset(attrs: TextAttributes) -> str:
    """The stated charset, else the one a MySQL collation name starts with."""
    if attrs.charset:
        return attrs.charset
    if attrs.collation:
        head = attrs.collation.split("_", 1)[0].lower()
        return _CHARSET_ALIAS.get(head, head)
    return ""


def sensitivity_class(attrs: TextAttributes) -> tuple[bool, bool]:
    """``(folds_case, folds_accents)`` of the stated collation."""
    from services.type_system import (
        is_accent_insensitive_collation,
        is_case_insensitive_collation,
    )

    if not attrs.collation:
        return (False, False)
    spelled = f"TEXT COLLATE {attrs.collation}"
    folds_case = attrs.nondeterministic or is_case_insensitive_collation(spelled)
    return (bool(folds_case), bool(is_accent_insensitive_collation(spelled)))


def text_attributes_match(planned: str | None, live: str | None, dest_db: str = "") -> bool:
    """True when ``live`` holds the plan's character set and equality.

    Only the character attributes are judged here; the base type is the
    caller's (``_carrier_tokens``) comparison.
    """
    want = split_text_attributes(planned)
    have = split_text_attributes(live)
    mysql = _is_mysql(dest_db)
    if mysql:
        want_cs = mysql_charset(want) or _MYSQL_PLAN_CHARSET
        have_cs = mysql_charset(have) or _MYSQL_PLAN_CHARSET
        if want_cs != have_cs:
            return False
    elif want.charset and have.charset and want.charset != have.charset:
        return False
    if not want.collation and not have.collation:
        return True
    if not have.collation:
        # The live column is at the database default; the plan named one.
        return False
    if not want.collation:
        # Datawrap's own create stamps only the sensitive collation on a
        # column whose plan reads bare; a folding one was put there by
        # someone else and merges keys the source kept apart (D205).
        return sensitivity_class(have) == (False, False)
    if mysql:
        return sensitivity_class(want) == sensitivity_class(have)
    return want.collation.casefold() == have.collation.casefold()


__all__ = [
    "TextAttributes",
    "mysql_charset",
    "sensitivity_class",
    "split_text_attributes",
    "text_attributes_ddl",
    "text_attributes_match",
]
