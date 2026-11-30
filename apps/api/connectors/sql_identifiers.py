"""Dialect-aware SQL identifier sanitization and quoting.

Canonical helpers for SELECT/FROM clauses. Values must still use bind parameters;
only identifiers go through these functions.
"""

from __future__ import annotations

import re

_IDENT_RE = re.compile(r"[^a-zA-Z0-9_]")


_PLAIN_SQL_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
#: A Google Cloud project ID: 6-30 lowercase letters, digits and hyphens,
#: starting with a letter and not ending with a hyphen, optionally under a
#: legacy domain scope (``example.com:my-project``). See
#: https://cloud.google.com/resource-manager/docs/creating-managing-projects
_GCP_PROJECT_ID = re.compile(r"^(?:[a-z0-9][a-z0-9.-]{0,61}[a-z0-9]:)?[a-z][a-z0-9-]{4,28}[a-z0-9]$")


def unsafe_sql_identifier_reason(name: str) -> str | None:
    """Refuse a destination name the writer would silently rename.

    A quote or comment in the table name does not inject (the writer
    replaces illegal characters), but the plan, preview, and job kept the
    raw string while the table was created under a different spelling
    (R4-D10). Case-only differences are legal unquoted SQL and are allowed.
    """
    raw = (name or "").strip()
    if not raw:
        return None
    parts = [part for part in raw.split(".") if part]
    if parts and all(_PLAIN_SQL_IDENT.fullmatch(part) for part in parts):
        return None
    shown = sanitize_identifier(raw.replace(".", "_"))
    return (
        f"Destination name {raw!r} is not a plain SQL identifier. "
        f"The writer would store it as {shown!r}. "
        "Use that spelling, or a name of letters, digits, and underscores."
    )


def unsafe_destination_identifier_reason(dest_type: str, name: str) -> str | None:
    """SQL catalogs only. Object keys and document names keep their own rules."""
    from services.db_type_utils import NO_RELATIONAL_DDL_DESTS, normalize_dest_kind
    from services.type_system import destination_is_file_export

    kind = normalize_dest_kind(dest_type)
    if not kind:
        return None
    if destination_is_file_export(kind) or kind in NO_RELATIONAL_DDL_DESTS:
        return None
    if kind in {"mongodb", "dynamodb", "redis", "elasticsearch", "opensearch", "kafka"}:
        return None
    return unsafe_sql_identifier_reason(name)


def sanitize_identifier(name: str, preserve_case: bool = False, *, max_len: int = 63) -> str:
    """Make an identifier legal without making two distinct names one.

    Only characters that are actually illegal are replaced. Runs of underscores
    and trailing underscores are legal in every dialect we write to, and
    normalizing them away was not cosmetic: it merged distinct columns.
    ``first__name`` and ``first_name`` both became ``first_name``, so one source
    column silently overwrote the other in the destination, and ``value_`` and
    ``value`` collided the same way.

    It also renamed data that needed no renaming. Every Salesforce custom field
    ends in ``__c``, so ``ExternalKey__c`` landed as ``ExternalKey_c`` — the
    values transferred, but under a column name the source never had, which is
    enough for a checksum to disagree with a transfer that in fact moved every
    row correctly.
    """
    cleaned = (name or "").strip() if preserve_case else (name or "").strip().lower()
    # D55: a letter with an accent is that letter, not an illegal character.
    # ``Café`` became ``Caf_`` (and ``Straße`` ``Stra_e``); transliterating
    # keeps the name readable. Characters with no Latin spelling still become
    # ``_`` as before.
    s = _IDENT_RE.sub("_", transliterate_identifier(cleaned))
    if not s or s[0].isdigit():
        s = f"col_{s or 'field'}"
    return s[:max_len]


#: Latin letters NFKD does not decompose into an ASCII base.
_LATIN_EXTRA = {
    "ß": "ss", "ẞ": "SS", "æ": "ae", "Æ": "AE", "œ": "oe", "Œ": "OE",
    "ø": "o", "Ø": "O", "ł": "l", "Ł": "L", "đ": "d", "Đ": "D",
    "ð": "d", "Ð": "D", "þ": "th", "Þ": "TH", "ı": "i", "ħ": "h", "Ħ": "H",
}


def transliterate_identifier(name: str) -> str:
    """Accented Latin letters to their ASCII spelling; everything else untouched."""
    import unicodedata

    out: list[str] = []
    for ch in name or "":
        if ch.isascii():
            out.append(ch)
            continue
        if ch in _LATIN_EXTRA:
            out.append(_LATIN_EXTRA[ch])
            continue
        base = "".join(
            c for c in unicodedata.normalize("NFKD", ch) if not unicodedata.combining(c)
        )
        out.append(base if base and base.isascii() and base.isalnum() else ch)
    return "".join(out)


def legacy_sanitized_identifier(name: str, preserve_case: bool = False, *, max_len: int = 63) -> str:
    """The spelling writers used before transliteration (``Café`` -> ``Caf_``).

    Tables DataFlow created then still hold it, so a rerun must recognise it
    as the same column (D55).
    """
    cleaned = (name or "").strip() if preserve_case else (name or "").strip().lower()
    s = _IDENT_RE.sub("_", cleaned)
    if not s or s[0].isdigit():
        s = f"col_{s or 'field'}"
    return s[:max_len]


def sanitized_spellings(name: str) -> set[str]:
    """Lower-cased destination spellings a source name may already have."""
    return {
        sanitize_identifier(name).lower(),
        legacy_sanitized_identifier(name).lower(),
    }


#: Engines whose column names compare case-insensitively, so ``ID`` and ``id``
#: are one column even when both are quoted.
_CASE_INSENSITIVE_COLUMN_ENGINES = frozenset(
    {"mysql", "mariadb", "sqlite", "sqlserver", "mssql"}
)


def sanitized_name_collisions(
    names: list[str], dest_kind: str = ""
) -> list[tuple[str, list[str]]]:
    """Distinct names that sanitise to one destination identifier (D54).

    ``First Name`` and ``First-Name`` both become ``First_Name``; the writer
    then emits the column twice and the driver reports "specified more than
    once" after DDL has run. Returns ``[(identifier, [originals...])]``.
    """
    fold = (dest_kind or "").strip().lower() in _CASE_INSENSITIVE_COLUMN_ENGINES
    groups: dict[str, list[str]] = {}
    for raw in names:
        name = str(raw or "").strip()
        if not name:
            continue
        ident = sanitize_identifier(name, preserve_case=True)
        key = ident.casefold() if fold else ident
        bucket = groups.setdefault(key, [])
        if name not in bucket:
            bucket.append(name)
    return [(key, originals) for key, originals in groups.items() if len(originals) > 1]


def snowflake_fold_identifier(name: str) -> str:
    """Fold Snowflake identifiers the way unquoted SQL does (UPPER).

    Prefer ``services.dialect_profiles.fold_identifier("snowflake", name)`` for
    new code — this wrapper remains for existing Snowflake call sites.
    """
    try:
        from services.dialect_profiles import fold_identifier

        return fold_identifier("snowflake", name)
    except Exception:
        raw = (name or "").strip()
        if not raw:
            return raw
        if raw != raw.upper() and raw != raw.lower():
            return raw
        return raw.upper()


def require_safe_identifier(
    name: str,
    *,
    preserve_case: bool = False,
    max_len: int = 63,
    allow_raw: bool = False,
) -> str:
    """Sanitize and reject empty identifiers.

    When ``allow_raw`` is True, only strip/length-check (for warehouses that
    preserve mixed-case quoted names after sanitize would destroy meaning).
    Prefer sanitize for untrusted input.
    """
    raw = (name or "").strip()
    if not raw:
        raise ValueError("SQL identifier is empty")
    if allow_raw:
        if len(raw) > max_len:
            raise ValueError(f"SQL identifier exceeds {max_len} characters")
        if any(c in raw for c in ("\x00", "\n", "\r", ";")):
            raise ValueError("SQL identifier contains forbidden characters")
        return raw
    s = sanitize_identifier(raw, preserve_case=preserve_case, max_len=max_len)
    if not s:
        raise ValueError("SQL identifier is empty after sanitization")
    return s


def _verbatim_quoted_identifier(name: str) -> bool:
    """True when quoting this spelling is safe and must not rename it.

    A space is legal inside every quoted identifier we emit. Replacing it
    with an underscore addresses a different table, so a source named
    ``Order Details`` could not be sampled or transferred (DEF-C-047).
    A quote, semicolon or other mark still goes through the injection
    sanitizer: those are not part of a name we will paste verbatim.
    """
    if not name or name[0].isdigit() or name != name.strip():
        return False
    return all(ch.isalnum() or ch in {"_", " "} for ch in name)


def catalog_identifier(
    name: str,
    *,
    preserve_case: bool = False,
    max_len: int = 63,
    sanitize: bool = True,
) -> str:
    """The identifier to place inside quotes.

    ``sanitize`` still strips injection payloads. A name whose only unusual
    character is a space is kept, because the quotes make the space legal.
    """
    if not sanitize:
        return require_safe_identifier(name, allow_raw=True, max_len=max_len)
    raw = (name or "").strip()
    if _verbatim_quoted_identifier(raw):
        # A space is only legal when the object was created quoted, so the
        # stored case is the name. Lowercasing it looks up a different table.
        kept = raw if preserve_case or " " in raw else raw.lower()
        return kept[:max_len]
    return require_safe_identifier(
        name, preserve_case=preserve_case, max_len=max_len
    )


def quote_sql_identifier(name: str, quote_char: str = '"') -> str:
    """Quote a SQL identifier and escape embedded quote characters.

    T-SQL brackets are asymmetric: passing ``"["`` used to emit ``[col[``,
    which is not valid SQL anywhere. Only the closing bracket needs doubling.
    ``quote_table_ref`` already handled this for table names; column quoting
    did not, so the two disagreed for SQL Server.
    """
    if quote_char == "[":
        escaped = str(name).replace("]", "]]")
        return f"[{escaped}]"
    escaped = str(name).replace(quote_char, quote_char + quote_char)
    return f"{quote_char}{escaped}{quote_char}"


def rename_table_sql(old: str, new: str, quote_char: str = '"') -> str:
    """``ALTER TABLE <old> RENAME TO <new>`` with both names quoted and escaped."""
    return f"ALTER TABLE {quote_sql_identifier(old, quote_char)} RENAME TO {quote_sql_identifier(new, quote_char)}"


def drop_table_if_exists_sql(name: str, quote_char: str = '"') -> str:
    """``DROP TABLE IF EXISTS <name>`` with the name quoted and escaped."""
    return f"DROP TABLE IF EXISTS {quote_sql_identifier(name, quote_char)}"


def use_warehouse_sql(name: str) -> str:
    """Snowflake ``USE WAREHOUSE <name>`` with the name quoted and escaped."""
    return f"USE WAREHOUSE {quote_sql_identifier(name, chr(34))}"


def quote_column_list(columns: list[str] | None, *, quote_char: str = '"') -> str:
    if not columns:
        return "*"
    return ", ".join(quote_sql_identifier(c, quote_char) for c in columns)


def _unquote_sql_ident(part: str) -> str:
    """Strip one layer of SQL identifier quotes, including doubled escapes."""
    raw = (part or "").strip()
    if len(raw) >= 2:
        if raw[0] == '"' and raw[-1] == '"':
            return raw[1:-1].replace('""', '"')
        if raw[0] == "`" and raw[-1] == "`":
            return raw[1:-1].replace("``", "`")
        if raw[0] == "[" and raw[-1] == "]":
            return raw[1:-1].replace("]]", "]")
    return raw


def _ident_parts(name: str) -> list[str]:
    """Split ``schema.table`` on dots that are not inside quotes."""
    parts: list[str] = []
    buf: list[str] = []
    quote: str | None = None
    i = 0
    n = len(name)
    while i < n:
        ch = name[i]
        if quote is None:
            if ch in {'"', "`"}:
                quote = ch
                buf.append(ch)
            elif ch == "[":
                quote = "]"
                buf.append(ch)
            elif ch == ".":
                part = "".join(buf).strip()
                if part:
                    parts.append(part)
                buf = []
            else:
                buf.append(ch)
            i += 1
            continue
        buf.append(ch)
        closer = quote
        if ch == closer:
            nxt = name[i + 1] if i + 1 < n else ""
            if closer == "]" and nxt == "]":
                buf.append(nxt)
                i += 2
                continue
            if closer in {'"', "`"} and nxt == closer:
                buf.append(nxt)
                i += 2
                continue
            quote = None
        i += 1
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def split_qualified_table(
    table: str,
    schema: str | None = None,
) -> tuple[str | None, str]:
    """Return ``(schema, table)`` without double-prefixing a qualified name.

    Studio and schedules often store ``public.case_a_src`` while the connector
    already has ``schema=public``. Callers that then do
    ``sa.table(table, schema=schema)`` or ``quote_table_ref(table, schema)``
    addressed ``public."public.case_a_src"`` — a relation that does not exist —
    so uniqueness and collision probes failed closed on a table the operator
    had already chosen.

    A quoted identifier that contains a dot (``"foo.bar"``) is one name and is
    not split. Unquoted ``schema.table`` (and ``catalog.schema.table``) yields
    the last segment as the table and the preceding segment as the schema.
    The table's own qualifier wins over ``schema`` when both are set.
    """
    fallback = (schema or "").strip() or None
    raw = (table or "").strip()
    if not raw:
        return fallback, raw
    parts = _ident_parts(raw)
    if len(parts) <= 1:
        return fallback, _unquote_sql_ident(parts[0] if parts else raw)
    tbl = _unquote_sql_ident(parts[-1])
    sch = _unquote_sql_ident(parts[-2])
    return sch or fallback, tbl


def pg_regclass_literal(schema: str | None, table: str) -> str:
    """Literal passed to ``to_regclass`` for an existence probe.

    ``to_regclass('public.Mixed_Case')`` folds the unquoted identifier to
    lowercase and returns NULL for a table stored as ``"Mixed_Case"`` — the
    caller then concludes the destination is absent, issues CREATE TABLE, and
    fails ``relation already exists`` (QA MX3-06). Both segments must be
    double-quoted with embedded quotes escaped.
    """
    def _seg(name: str) -> str:
        return '"' + str(name or "").replace('"', '""') + '"'

    sch, tbl = split_qualified_table(table, schema)
    if sch:
        return f"{_seg(sch)}.{_seg(tbl)}"
    return _seg(tbl)


_BIGQUERY_TABLE_NAME_CATEGORIES = frozenset({"Lu", "Ll", "Lt", "Lm", "Lo", "Mn", "Mc", "Me", "Nd", "Nl", "No", "Pc", "Pd", "Zs"})


def bigquery_table_name_is_legal(name: str) -> bool:
    """BigQuery's table-naming rule: 1..1024 UTF-8 bytes of Unicode letters (L),
    marks (M), numbers (N), connectors (Pc, e.g. ``_``), dashes (Pd, e.g. ``-``)
    and spaces (Zs). cloud.google.com/bigquery/docs/tables#table_naming

    Backticks, dots, quotes and control characters are outside every one of
    those categories, so a legal name is inert inside a backtick-quoted path.
    """
    import unicodedata

    text = str(name or "")
    if not text or len(text.encode("utf-8")) > 1024:
        return False
    return all(unicodedata.category(ch) in _BIGQUERY_TABLE_NAME_CATEGORIES for ch in text)


def quote_table_ref(
    table: str,
    schema: str | None = None,
    *,
    dialect: str = "ansi",
    project: str | None = None,
    dataset: str | None = None,
    sanitize: bool = True,
    preserve_case: bool = False,
) -> str:
    """Build a dialect-aware quoted table reference for FROM clauses.

    ``dialect``: ansi | postgresql | snowflake | sqlite | duckdb | mysql | bigquery
    """
    schema, table = split_qualified_table(table, schema)
    dialect = (dialect or "ansi").lower()
    try:
        from services.dialect_profiles import normalize_driver

        dialect = normalize_driver(dialect) or dialect
    except Exception:
        pass
    if dialect in ("mysql", "mariadb", "clickhouse", "databricks"):
        q = "`"
        tbl = catalog_identifier(table, preserve_case=True, max_len=64, sanitize=sanitize)
        if schema:
            sch = catalog_identifier(schema, preserve_case=True, max_len=64, sanitize=sanitize)
            return f"{quote_sql_identifier(sch, q)}.{quote_sql_identifier(tbl, q)}"
        return quote_sql_identifier(tbl, q)

    if dialect in ("sqlserver", "mssql"):
        # SQL Server: [schema].[table]
        def _bracket(ident: str) -> str:
            safe = catalog_identifier(ident, preserve_case=True, max_len=128, sanitize=sanitize)
            return f"[{safe.replace(']', ']]')}]"

        if schema:
            return f"{_bracket(schema)}.{_bracket(table)}"
        return _bracket(table)

    if dialect in ("bigquery", "bq"):
        # BigQuery: `project.dataset.table` — sanitize each segment.
        parts: list[str] = []
        if project and _GCP_PROJECT_ID.match(project):
            # A valid project ID is kept as spelled: its hyphens are part of the
            # name, and `my_proj` is another (invalid) project (D314). The
            # grammar admits no backtick, dot-path or quote, so it is inert here.
            parts.append(project)
        elif project:
            parts.append(
                catalog_identifier(project, preserve_case=True, max_len=1024, sanitize=sanitize)
            )
        if dataset or schema:
            parts.append(
                catalog_identifier(dataset or schema, preserve_case=True, max_len=1024, sanitize=sanitize)
            )
        if table:
            # A legal table name is kept as spelled (``daily-events`` is not
            # ``daily_events``, which may be another table: D314); only a name
            # BigQuery could not hold is sanitized.
            parts.append(
                table
                if bigquery_table_name_is_legal(table)
                else catalog_identifier(table, preserve_case=True, max_len=1024, sanitize=sanitize)
            )
        if not parts:
            raise ValueError("BigQuery table reference is empty")
        joined = ".".join(parts)
        return f"`{joined}`"

    # ANSI / Postgres / Snowflake / SQLite / DuckDB / Oracle
    q = '"'
    preserve = preserve_case or dialect in ("snowflake", "postgresql", "postgres", "redshift", "oracle")
    tbl = catalog_identifier(table, preserve_case=preserve, sanitize=sanitize)
    sch = (
        catalog_identifier(schema, preserve_case=preserve, sanitize=sanitize)
        if schema
        else None
    )
    # Dialect fold (Snowflake UPPER, etc.) — never leak Postgres lowercase into
    # warehouses. ``preserve_case`` means the caller resolved the stored spelling
    # from the catalog: folding it again would address a different object.
    # PostgreSQL is not folded: its writer creates the name case-exact (quoted),
    # so ``D359D_ORDERS`` is another relation than ``d359d_orders``, and a folded
    # read-back (the Gate-8 sample, the COPY create) addressed a missing table.
    if not preserve_case and dialect in (
        "snowflake",
        "oracle",
        "redshift",
    ):
        try:
            from services.dialect_profiles import fold_identifier

            tbl = fold_identifier(dialect, tbl)
            if sch:
                sch = fold_identifier(dialect, sch)
        except Exception:
            if dialect == "snowflake":
                tbl = snowflake_fold_identifier(tbl)
                if sch:
                    sch = snowflake_fold_identifier(sch)
    if sch:
        return f"{quote_sql_identifier(sch, q)}.{quote_sql_identifier(tbl, q)}"
    return quote_sql_identifier(tbl, q)
