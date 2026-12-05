"""A MySQL session's guards in two round trips (D308).

``apply_mysql_session_guards`` sent one statement per setting: seven ``SET``
statements, a ``sql_mode`` read, two version reads, the bulk-insert check
read and the ``sql_mode`` write, fifteen round trips per login before the
first useful query. Through a tunnel at a few hundred milliseconds a round
trip, a MySQL ``test_connector`` took 23 s against 3-5 s for PostgreSQL and
SQL Server, and a MySQL-source plan spent most of its 45 s budget logging in.

Here the session's state is read with one ``SELECT`` and every guard is set
with one ``SET``. A single ``SET`` either applies every assignment or none
(MySQL and MariaDB both fail the whole statement), so a server that refuses
one of them leaves the session untouched and the caller runs the
statement-by-statement path, which owns every error rule (STRICT required or
best effort). The decisions are the same functions that path uses.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

#: Everything the guards decide on, in one read.
STATE_SQL = (
    "SELECT @@SESSION.sql_mode, @@version, @@version_comment, "
    "@@SESSION.unique_checks, @@SESSION.foreign_key_checks"
)


#: Each guard's assignment as a fixed literal; every value is a bound parameter.
_ASSIGNMENTS = {
    "wait_timeout": "@@SESSION.wait_timeout = %s",
    "interactive_timeout": "@@SESSION.interactive_timeout = %s",
    "net_read_timeout": "@@SESSION.net_read_timeout = %s",
    "net_write_timeout": "@@SESSION.net_write_timeout = %s",
    "time_zone": "@@SESSION.time_zone = %s",
    "lock_wait_timeout": "@@SESSION.lock_wait_timeout = %s",
    "innodb_lock_wait_timeout": "@@SESSION.innodb_lock_wait_timeout = %s",
    "sql_mode": "@@SESSION.sql_mode = %s",
    "unique_checks": "@@SESSION.unique_checks = %s",
}


def apply_session_guards_batched(conn: Any, *, lock_s: int, net: int) -> bool:
    """Read the session once and set every guard once; ``False`` = not applied.

    ``False`` means nothing was changed on the session (the read failed, the
    answer was not the expected shape, or the one ``SET`` was refused), so the
    caller's per-statement path starts from the same state as before.
    """
    from connectors.mysql_load_data import (
        both_checks_off,
        mariadb_empty_table_bulk_insert_possible,
        remember_server_identity,
    )
    from connectors.write_resilience import strict_sql_mode_for
    from services.timezone_policy import MYSQL_SESSION_UTC

    try:
        with conn.cursor() as cur:
            cur.execute(STATE_SQL)
            row = cur.fetchone()
            if not isinstance(row, (tuple, list)) or len(row) != 5:
                return False
            sql_mode, version, comment, unique_checks, fk_checks = row
            identity = remember_server_identity(conn, version, comment)
            assignments = [
                ("wait_timeout", 28800),
                ("interactive_timeout", 28800),
                ("net_read_timeout", int(net)),
                ("net_write_timeout", int(net)),
                # TIMESTAMP conversion is session-relative: the same UTC pin as
                # services.timezone_policy.MYSQL_UTC_PIN_SQL.
                ("time_zone", MYSQL_SESSION_UTC),
                ("lock_wait_timeout", int(lock_s)),
                ("innodb_lock_wait_timeout", int(lock_s)),
            ]
            new_mode = strict_sql_mode_for(str(sql_mode or ""), str(version or ""))
            if new_mode is not None:
                assignments.append(("sql_mode", new_mode))
            # MariaDB 10.6+ (or a server that cannot be identified) must not
            # keep unique and FK checks both off: an insert into an empty
            # table would start the bulk insert mode that hangs under readers.
            guard = (not identity or mariadb_empty_table_bulk_insert_possible(identity)) and both_checks_off(
                unique_checks, fk_checks
            )
            if guard:
                assignments.append(("unique_checks", 1))
            statement = "SET " + ", ".join(_ASSIGNMENTS[name] for name, _value in assignments)
            cur.execute(statement, tuple(value for _name, value in assignments))
    except Exception as exc:  # noqa: BLE001 - nothing applied; the per-statement path decides
        logger.debug("batched MySQL session guards not applied: %s", exc)
        return False
    if guard:
        logger.warning(
            "MariaDB session had unique_checks and foreign_key_checks both off; set "
            "unique_checks=1 so an insert into an empty table cannot start the "
            "bulk insert mode that hangs under concurrent reads"
        )
    return True
