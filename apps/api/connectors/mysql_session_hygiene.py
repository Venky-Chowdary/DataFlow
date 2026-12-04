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
* Every statement a borrower sends is watched (``track``). A session that ran
  only plain reads (``SELECT`` / ``SHOW`` / ``DESCRIBE`` / ``EXPLAIN`` /
  ``WITH``, no ``INTO`` and no ``:=``), kept its autocommit mode, database and
  character set, is untouched and is handed on as it is. Anything else is a
  touched session: ``COM_RESET_CONNECTION`` (transaction, session and user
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

_COMMENT = re.compile(r"^\s*(?:/\*.*?\*/\s*|--[^\n]*\n\s*|#[^\n]*\n\s*)*", re.S)
_READ_VERBS = ("select", "show", "describe", "desc", "explain", "with")
_TX_VERBS = ("rollback", "commit", "begin", "start transaction")
_SIDE_EFFECT = re.compile(r":=|\binto\b|\bget_lock\s*\(|\bset_config\s*\(", re.I)


def is_plain_read(sql: Any) -> bool:
    """A statement that leaves no session state behind once its transaction ends."""
    text = sql.decode("utf-8", "replace") if isinstance(sql, (bytes, bytearray)) else str(sql or "")
    body = _COMMENT.sub("", text, count=1).lstrip().lower()
    if body.startswith(_TX_VERBS):
        return True
    if not body.startswith(_READ_VERBS):
        return False
    return not _SIDE_EFFECT.search(body)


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

    try:
        conn.query = watched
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
