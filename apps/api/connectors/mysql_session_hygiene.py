"""What a shared MySQL/MariaDB session carries from one borrower to the next.

Inside a tool call's endpoint scope one login serves the plan's catalog
reads, probes and row reads in turn (D308). A borrower can leave state on
that session: an open transaction, ``SET SESSION sql_mode`` / isolation /
character set / checks, user variables, temporary tables, a ``USE``. The next
borrower must never inherit any of it.

* When a borrower hands the session back, its transaction is rolled back
  (``release``). A session that rolled back cleanly then sits idle; nothing
  can run on it until the next borrow, so that borrow does not roll back
  again. A session whose release rollback failed is rolled back on borrow.
* Every statement a borrower sends is watched (``track``), and so is
  ``select_db``. A session that ran only plain reads (``SELECT`` / ``SHOW`` /
  ``DESCRIBE`` / ``EXPLAIN`` / ``WITH`` with no ``INTO``, no ``:=``, no
  executable ``/*! */`` comment and no call to anything but a known stateless
  built-in, so no stored function and no ``LAST_INSERT_ID(n)``) or a bare
  transaction verb (``BEGIN NOT ATOMIC`` is not one), and kept its autocommit
  mode, database and character set, is untouched and is handed on as it is.
  Anything else is a touched session: ``COM_RESET_CONNECTION`` (transaction, session and user
  variables, temporary tables, named locks, prepared statements), then the
  client's autocommit mode, character set and database again, and the
  caller's session guards are re-applied from scratch.
"""

from __future__ import annotations

import re
from typing import Any

#: MySQL / MariaDB ``COM_RESET_CONNECTION`` (PyMySQL defines no constant).
COM_RESET_CONNECTION = 0x1F

_TOUCHED = "_df_session_touched"
_CLEAN_RELEASE = "_df_released_clean"
_HOME = "_df_session_home"

#: What the server skips before a statement's first word: whitespace, ``/* */``,
#: ``-- `` and ``#`` comments, and the parentheses of ``(SELECT ...)``.
_LEAD = re.compile(r"(?:\s|\(|/\*(?!M?!).*?\*/|--(?=\s|$)[^\n]*|#[^\n]*)*", re.S)
#: ``/*! ... */`` and ``/*M! ... */`` are executed by the server, not ignored.
_EXECUTABLE_COMMENT = re.compile(r"/\*M?!")
_READ_VERB = re.compile(r"(?:select|show|describe|desc|explain|with)\b")
#: Only the bare transaction verbs: ``BEGIN NOT ATOMIC ... END`` is a compound
#: statement that can set anything.
_TX = re.compile(
    r"(?:begin(?:\s+work)?|commit(?:\s+work)?|rollback(?:\s+work)?"
    r"|start\s+transaction(?:\s+(?:read\s+only|read\s+write|with\s+consistent\s+snapshot)"
    r"(?:\s*,\s*(?:read\s+only|read\s+write|with\s+consistent\s+snapshot))*)?)\s*;?\s*",
    re.I,
)
_SIDE_EFFECT = re.compile(r":=|\binto\b", re.I)
_STRING = re.compile(r"'(?:[^'\\]|\\.|'')*'|\"(?:[^\"\\]|\\.|\"\")*\"", re.S)
#: A call: a name (bare, qualified or back-quoted) followed by ``(``.
_CALL = re.compile(r"(\.\s*)?(`[^`]*`|[a-z_][a-z0-9_$]*)\s*\(", re.I)
#: Built-in functions (and keywords that precede ``(``) that leave no session
#: state behind. Any other call may be a stored function, which can set user
#: variables or write; ``LAST_INSERT_ID(n)`` sets the session's insert id.
#: Unknown means touched: the cost of a wrong guess is one reset.
_STATELESS_CALLS = frozenset("""
    select distinct row lateral abs acos adddate addtime aes_decrypt all and any as ascii asin atan atan2 avg between bin
    binary bit_and bit_count bit_length bit_or bit_xor by case cast ceil ceiling char
    char_length character_length charset coalesce coercibility collation concat concat_ws
    connection_id conv convert convert_tz cos cot count crc32 curdate current_date current_role
    current_time current_timestamp current_user curtime database date date_add date_format
    date_sub datediff datetime day dayname dayofmonth dayofweek dayofyear decimal default
    degrees double elt else exists exp export_set extract field find_in_set float floor format
    from from_days from_unixtime greatest group_concat hex hour if ifnull in index inet6_aton
    inet6_ntoa inet_aton inet_ntoa instr int integer interval is isnull join json_array
    json_arrayagg json_contains json_contains_path json_depth json_extract json_keys json_length
    json_object json_objectagg json_quote json_type json_unquote json_valid json_value key
    last_day lcase least left length like ln localtime localtimestamp locate log log10 log2
    lower lpad ltrim make_set makedate maketime max md5 microsecond mid min minute mod month
    monthname not now nullif numeric oct octet_length on or ord over partition period_add
    period_diff pi position pow power quarter quote radians rand regexp regexp_instr
    regexp_replace regexp_substr repeat replace reverse right round row_number rpad rtrim
    schema sec_to_time second sha sha1 sha2 sign signed sin sleep soundex space sqrt std stddev
    stddev_pop stddev_samp str_to_date strcmp subdate substr substring substring_index subtime
    sum sysdate tan then time time_format time_to_sec timediff timestamp timestampadd
    timestampdiff to_days to_seconds trim truncate ucase unhex union unix_timestamp unsigned
    upper user using utc_date utc_time utc_timestamp uuid values var_pop var_samp varchar
    variance version week weekday weekofyear when where year yearweek
""".split())


def _stateless_calls(body: str) -> bool:
    for match in _CALL.finditer(_STRING.sub("''", body)):
        qualified, name = match.group(1), match.group(2)
        if qualified or name.startswith("`") or name.lower() not in _STATELESS_CALLS:
            return False
    return True


def statement_body(sql: Any) -> str | None:
    """The statement from its first word, lower-cased; ``None`` when the server
    would execute a comment in it (``/*! */``, ``/*M! */``).

    The one reading of a statement's verb for the session hygiene here and the
    MariaDB read budget (``services.statement_budget``): both skip the same
    comments and a leading ``(``.
    """
    text = sql.decode("utf-8", "replace") if isinstance(sql, (bytes, bytearray)) else str(sql or "")
    if _EXECUTABLE_COMMENT.search(text):
        return None
    return text[_LEAD.match(text).end():].lower()


_BOUNDABLE_VERB = re.compile(r"(?:select|with)\b")
_UNBOUNDED_READ = re.compile(r"\bfor\s+update\b|:=|\binto\b", re.I)
#: One token the CTE scan steps over whole: a quoted string or identifier, a
#: comment, a word, or any other single character.
_TOKEN = re.compile(
    r"'(?:[^'\\]|\\.|'')*'|\"(?:[^\"\\]|\\.|\"\")*\"|`(?:[^`]|``)*`"
    r"|/\*.*?\*/|--(?=\s|$)[^\n]*|#[^\n]*|[a-z_][a-z0-9_$]*|.",
    re.S,
)


def _top_level(body: str, start: int) -> Any:
    """``(kind, value)`` for each top-level item from ``start``: ``word``, ``,``,
    ``()`` (a parenthesised group, with the first word inside it) or ``other``."""
    depth, first = 0, None
    for token in _TOKEN.finditer(body, start):
        text = token.group()
        if text.isspace() or text.startswith(("/*", "--", "#")):
            continue
        word = text[0].isalpha() or text[0] in "_`"
        if text == "(":
            first = None if depth == 0 else first
            depth += 1
        elif text == ")":
            depth -= 1
            if depth < 0:
                return
            if depth == 0:
                yield "()", first
        elif depth:
            first = text if first is None and word else first
        else:
            yield ("word" if word else "," if text == "," else "other"), text


def _with_main_verb(body: str) -> str | None:
    """The verb of the statement a ``WITH`` list leads into (``select``,
    ``delete``, ...); ``None`` when the list does not parse as one.

    ``WITH [RECURSIVE] name [(cols)] AS (...) [, ...] <verb>``: each
    parenthesised part is stepped over whole, strings, back-quoted names and
    comments in it included, so a ``REPLACE()`` call or a table named
    ``insert`` inside a CTE is not taken for the main statement.
    """
    items = _top_level(body, 4)
    kind, value = next(items, (None, None))
    if (kind, value) == ("word", "recursive"):
        kind, value = next(items, (None, None))
    while True:
        if kind != "word":  # the CTE's name
            return None
        kind, value = next(items, (None, None))
        if kind == "()":  # its column list
            kind, value = next(items, (None, None))
        if (kind, value) != ("word", "as"):
            return None
        kind, value = next(items, (None, None))
        if kind != "()":  # its body
            return None
        kind, value = next(items, (None, None))
        if kind != ",":
            break
        kind, value = next(items, (None, None))
    # ``... ) SELECT`` or ``... ) (SELECT ...)``.
    return value if kind in ("word", "()") else None


def _with_writes(body: str) -> bool:
    """A ``WITH`` statement whose main verb is anything but ``SELECT``."""
    return body.startswith("with") and _with_main_verb(body) != "select"


def is_boundable_read(sql: Any) -> bool:
    """A ``SELECT`` / ``WITH`` read that may run under a statement time limit.

    Not one that writes or locks in its own text (``INTO``, ``:=``,
    ``FOR UPDATE``, ``WITH ... DELETE``) or hides a statement in an
    executable comment. A stored function it calls may still write.
    """
    body = statement_body(sql)
    return (
        body is not None
        and _BOUNDABLE_VERB.match(body) is not None
        and not _UNBOUNDED_READ.search(body)
        and not _with_writes(body)
    )


def is_plain_read(sql: Any) -> bool:
    """A statement that leaves no session state behind once its transaction ends."""
    body = statement_body(sql)
    if body is None:
        return False
    if _TX.fullmatch(body):
        return True
    if _READ_VERB.match(body) is None or _with_writes(body):
        return False
    return not _SIDE_EFFECT.search(body) and _stateless_calls(body)


def track(conn: Any) -> None:
    """Watch every statement sent on ``conn`` (a PyMySQL connection)."""
    if getattr(conn, "_df_tracked", False):
        return
    query = getattr(conn, "query", None)
    if not callable(query):
        return  # not a PyMySQL connection: treated as touched on every borrow

    def watched(sql: Any, unbuffered: bool = False) -> Any:
        if not is_plain_read(sql):
            setattr(conn, _TOUCHED, True)
        return query(sql, unbuffered=unbuffered)

    select_db = getattr(conn, "select_db", None)

    def switched_db(db: Any) -> Any:
        # COM_INIT_DB leaves ``conn.db`` as it was: the switch is only seen here.
        setattr(conn, _TOUCHED, True)
        return select_db(db)

    try:
        conn.query = watched
        if callable(select_db):
            conn.select_db = switched_db
        conn._df_tracked = True
        setattr(conn, _HOME, (
            getattr(conn, "db", None), getattr(conn, "charset", None),
            getattr(conn, "collation", None), getattr(conn, "autocommit_mode", None),
        ))
    except (AttributeError, TypeError):
        pass  # not a PyMySQL connection: treated as touched on every borrow


def mark_untouched(conn: Any) -> None:
    """The session holds exactly what its owner set up (after the guards)."""
    try:
        setattr(conn, _TOUCHED, False)
    except (AttributeError, TypeError):
        pass


def release(conn: Any) -> None:
    """End the borrower's transaction as it hands the session back."""
    try:
        conn.rollback()
        setattr(conn, _CLEAN_RELEASE, True)
    except Exception:  # noqa: BLE001 - the next borrow rolls back (or replaces it)
        try:
            setattr(conn, _CLEAN_RELEASE, False)
        except (AttributeError, TypeError):
            pass


def _touched(conn: Any) -> bool:
    if not getattr(conn, "_df_tracked", False) or getattr(conn, _TOUCHED, True):
        return True
    home = getattr(conn, _HOME, None)
    try:
        now = (getattr(conn, "db", None), getattr(conn, "charset", None),
               getattr(conn, "collation", None), getattr(conn, "autocommit_mode", None))
        if home is None or now != home:
            return True
        return home[3] is not None and bool(conn.get_autocommit()) != bool(home[3])
    except Exception:  # noqa: BLE001 - unknown state is touched
        return True


def reset_connection(conn: Any) -> None:
    """``COM_RESET_CONNECTION``, then the client's own session settings again."""
    conn._execute_command(COM_RESET_CONNECTION, b"")
    conn._read_ok_packet()
    db, charset, collation, autocommit_mode = getattr(conn, _HOME, (None, None, None, None))
    if autocommit_mode is not None:
        conn.autocommit(autocommit_mode)
    if charset:
        conn.set_character_set(charset, collation)
    if db:
        conn.select_db(db)


def borrow_reset(conn: Any, *, tuned_attr: str) -> None:
    """Make an idle shared session safe for its next borrower (raise = replace it)."""
    if not getattr(conn, _CLEAN_RELEASE, False):
        conn.rollback()
    setattr(conn, _CLEAN_RELEASE, False)
    if _touched(conn):
        reset_connection(conn)
        # Nothing the guards set survives a reset: apply them again.
        if hasattr(conn, tuned_attr):
            delattr(conn, tuned_attr)
