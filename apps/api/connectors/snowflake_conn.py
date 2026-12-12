"""Snowflake connection helper."""

from __future__ import annotations

import logging
import os
import re
import sys
import threading
import unittest.mock
from collections.abc import Callable
from typing import Any
from urllib.parse import parse_qs, unquote

from services.brand_env import getenv_brand
from services.brand import PRODUCT_NAME

_SF_HOST_SUFFIXES = (
    ".privatelink.snowflakecomputing.com",
    ".snowflakecomputing.com",
)

# fakesnow patches snowflake.connector.connect globally; keep a process-wide
# refcount so multiple nested get_connection() calls (e.g. count + read) can
# share one patch and the last close tears it down.  This prevents the "already
# patched" leaks that break downstream tests.
_fakesnow_lock = threading.Lock()

logger = logging.getLogger(__name__)
_fakesnow_refcount = 0
_fakesnow_patch_cm: Any | None = None
# The catalog path the ACTIVE product patch was installed with. A later
# connect asking for a different FAKESNOW_DB_PATH (per-test isolation) must
# not share a patch pinned to the first catalog — re-install instead
# (order-dependent state, CI-3).
_fakesnow_installed_db_path: str | None = None


def _fakesnow_exit_patch() -> None:
    global _fakesnow_refcount, _fakesnow_patch_cm, _fakesnow_installed_db_path
    with _fakesnow_lock:
        _fakesnow_refcount -= 1
        # Keep the fakesnow mock active for the rest of the process when requested
        # (test suites verify by issuing their own snowflake.connector.connect calls).
        if getenv_brand("FAKESNOW_KEEP_PATCH") == "1":
            if _fakesnow_refcount < 0:
                _fakesnow_refcount = 0
            return
        if _fakesnow_refcount <= 0 and _fakesnow_patch_cm is not None:
            _fakesnow_patch_cm.__exit__(None, None, None)
            _fakesnow_patch_cm = None
            _fakesnow_refcount = 0
            _fakesnow_installed_db_path = None


def normalize_account(host: str) -> str:
    """Account locator / org-account for snowflake.connector — not a URL.

    Accepts pasted browser hosts:
    ``https://xy12345.us-east-1.snowflakecomputing.com``,
    ``org-account.privatelink.snowflakecomputing.com:443/console``.
    """
    raw = (host or "").strip()
    if not raw:
        return ""
    raw = re.sub(r"^https?://", "", raw, flags=re.I)
    raw = raw.split("/")[0].split("?")[0]
    if "@" in raw:
        raw = raw.rsplit("@", 1)[-1]
    if raw.count(":") == 1 and not raw.startswith("["):
        host_part, port = raw.rsplit(":", 1)
        if port.isdigit():
            raw = host_part
    raw = raw.strip().rstrip(".")
    lower = raw.lower()
    for suffix in _SF_HOST_SUFFIXES:
        if lower.endswith(suffix):
            return raw[: -len(suffix)]
    return raw


def is_placeholder_snowflake_account(host: str) -> bool:
    """True for the form default ``account.snowflakecomputing.com`` and docs examples."""
    acct = normalize_account(host).lower()
    if not acct:
        return False
    return acct in SNOWFLAKE_PLACEHOLDER_ACCOUNTS


# Operator-facing copy when they paste a browser host instead of a login URL.
SNOWFLAKE_HOST_ONLY_URL_MSG = (
    "That is a Snowflake account host, not a login. "
    "Use snowflake://user:password@account/DATABASE/SCHEMA?warehouse=COMPUTE_WH "
    "or switch to Username & password and enter the account host, user, and password. "
    "If the password contains @, encode it as %40."
)

SNOWFLAKE_MISSING_ACCOUNT_MSG = (
    "Snowflake account is required. Paste snowflake://user:password@account/... "
    "or the account host (org-account or locator.region)."
)

SNOWFLAKE_MISSING_USER_MSG = (
    "Snowflake username is required. A browser URL "
    "(https://….snowflakecomputing.com) is the account host, not a login."
)

SNOWFLAKE_MISSING_SECRET_MSG = (
    "Provide a password or a PKCS#8 private key. Browser account URLs do not "
    "include credentials."
)

# Official driver: 290404 (08001) when POST /session/v1/login-request is 404.
# That is an account-identifier miss — Snowflake never checked the password.
# Preferred identifier is org-account (docs: admin-account-identifier).
SNOWFLAKE_ACCOUNT_NOT_FOUND_MSG = (
    "Snowflake account host was not found (HTTP 404 / 290404). "
    "Username and password were not checked — that host is not a login endpoint. "
    "In Snowsight, open the account menu and copy the account identifier "
    "(preferred: org-account such as myorg-acctname). "
    "Locator-only hosts like xy12345.snowflakecomputing.com return 404 when the "
    "account is not in the default region or the locator is wrong. "
    "You can also use locator.region or locator.region.cloud."
)

# Form default / docs examples — not a real account. Live probe of
# account.snowflakecomputing.com returns the same 290404 as a bad locator.
SNOWFLAKE_PLACEHOLDER_ACCOUNTS = frozenset({
    "account",
    "xy12345",
    "xy12345.us-east-1",
    "myorg-acctname",
    "myorg-acct",
    "org-account",
    "org-acctname",
})

SNOWFLAKE_PLACEHOLDER_HOST_MSG = (
    "That Account host is a form placeholder, not your Snowflake account. "
    "Paste the Snowsight org-account (myorg-acctname), not "
    "account.snowflakecomputing.com."
)

#: D436: an expired PAT / OAuth token (394401, 390318) is a credential to
#: replace, not "couldn't identify the cause". Never a value, only the remedy.
SNOWFLAKE_TOKEN_EXPIRED_MSG = (
    "Snowflake rejected the access token because it has expired. Edit the connection and "
    "replace the token (the programmatic access token goes in the Password/PAT "
    "field), then test it again."
)
_SNOWFLAKE_TOKEN_EXPIRED = re.compile(
    # Not "Authentication token has expired" (390112): that is the session's own
    # token, renewed by reconnecting, not the credential saved on the connector.
    r"\b394401\b|\b390318\b|(?:programmatic|oauth) access token (?:is |has )?expired",
    re.I,
)

SNOWFLAKE_BAD_PASSWORD_MSG = (
    "Snowflake rejected the username or password (250001). "
    "The account host was reached — this is not a 404. "
    "Check the username and password for this account. "
    "A 250001 is not an MFA challenge. If the password works in Snowsight "
    "but Test still returns 250001, switch to Programmatic access token or Key-pair."
)


def parse_snowflake_url(raw: str) -> dict[str, str]:
    """Parse operator-pasted Snowflake URLs into connector kwargs.

    ``snowflake.connector.connect`` is keyword-only. Passing a SQLAlchemy or
    browser URL as a positional argument raises
    ``SnowflakeConnection.__init__() takes 0 positional arguments but 1 was given``.

    Accepted:
    - ``snowflake://user:pass@account/db/schema?warehouse=&role=``
    - ``snowflake://user:pass@account.snowflakecomputing.com/db/schema?...``
    - ``jdbc:snowflake://account.snowflakecomputing.com/?user=&password=&db=``
    - ``https://account.snowflakecomputing.com`` (account only — caller must supply user/secret)
    - host-only ``account.snowflakecomputing.com``

    The last ``@`` separates account from userinfo so a password may contain ``@``.
    """
    text = (raw or "").strip()
    if not text:
        return {}
    if text.lower().startswith("jdbc:"):
        text = text[5:].lstrip()

    query = ""
    if "?" in text:
        text, query = text.split("?", 1)

    if "://" in text:
        _scheme, rest = text.split("://", 1)
    else:
        rest = text

    userinfo = ""
    if "@" in rest:
        userinfo, rest = rest.rsplit("@", 1)

    path_parts = [part for part in rest.split("/") if part]
    account_raw = unquote(path_parts[0]) if path_parts else ""
    database = unquote(path_parts[1]) if len(path_parts) > 1 else ""
    schema = unquote(path_parts[2]) if len(path_parts) > 2 else ""

    user = ""
    password = ""
    if userinfo:
        if ":" in userinfo:
            user, password = userinfo.split(":", 1)
            user = unquote(user)
            password = unquote(password)
        else:
            user = unquote(userinfo)

    qs = parse_qs(query, keep_blank_values=True)

    def q(*names: str) -> str:
        for name in names:
            for key in (name, name.lower(), name.upper()):
                vals = qs.get(key)
                if vals and str(vals[0]).strip():
                    return unquote(str(vals[0]))
        return ""

    out: dict[str, str] = {}
    account = normalize_account(account_raw or q("account"))
    if account:
        out["account"] = account
    user = user or q("user", "username")
    password = password or q("password", "passwd", "pwd")
    database = database or q("db", "database")
    schema = schema or q("schema")
    warehouse = q("warehouse", "wh")
    role = q("role")
    if user:
        out["user"] = user
    if password:
        out["password"] = password
    if database:
        out["database"] = database
    if schema:
        out["schema"] = schema
    if warehouse:
        out["warehouse"] = warehouse
    if role:
        out["role"] = role
    return out


def snowflake_connect_kwargs(
    *,
    account: str = "",
    username: str = "",
    password: str = "",
    database: str = "",
    schema: str = "",
    warehouse: str = "",
    connection_string: str = "",
    role: str = "",
    private_key: str = "",
    private_key_passphrase: str = "",
    auth_mode: str = "",
) -> dict[str, Any]:
    """Keyword args for ``snowflake.connector.connect`` — never a positional URL.

    URL fields win when present; discrete form fields fill gaps. Topology tokens
    such as ``both`` are dropped from ``role``.
    """
    from services.connector_auth import engine_login_role

    parsed = parse_snowflake_url(connection_string) if (connection_string or "").strip() else {}
    merged_account = parsed.get("account") or account
    merged_user = parsed.get("user") or username
    merged_password = parsed.get("password") or password
    merged_database = parsed.get("database") or database
    merged_schema = parsed.get("schema") or schema
    merged_warehouse = parsed.get("warehouse") or warehouse
    login_role = engine_login_role(parsed.get("role"), role)
    # Driver selection honors the declared auth_mode: a PAT/password record
    # must never be routed to key-pair because a stray private_key field is
    # populated (Snowflake then returns a JWT/invalid-token error that ops
    # read as a key-pair failure). Empty mode keeps the legacy inference.
    mode = (auth_mode or "").strip().lower()
    raw_pem = (private_key or "").strip()
    if mode in ("user_pass", "connection_string", "pat"):
        pem = ""
    elif raw_pem and "BEGIN" not in raw_pem and (merged_password or "").strip():
        # No declared auth_mode: a stored secret that is not a PEM — a masked
        # "****" placeholder or truncated key material — is not a usable
        # key-pair credential. Route by the present secret type (password/PAT)
        # instead of silently falling back to key-pair.
        pem = ""
    else:
        pem = raw_pem

    if not normalize_account(merged_account):
        raise ValueError(SNOWFLAKE_MISSING_ACCOUNT_MSG)
    if is_placeholder_snowflake_account(merged_account):
        raise ValueError(SNOWFLAKE_PLACEHOLDER_HOST_MSG)
    if not (merged_user or "").strip():
        if parsed.get("account") and not parsed.get("user"):
            raise ValueError(SNOWFLAKE_HOST_ONLY_URL_MSG)
        raise ValueError(SNOWFLAKE_MISSING_USER_MSG)
    if not pem and not (merged_password or "").strip():
        if parsed.get("account") and not parsed.get("password"):
            raise ValueError(SNOWFLAKE_HOST_ONLY_URL_MSG)
        raise ValueError(SNOWFLAKE_MISSING_SECRET_MSG)

    kwargs: dict[str, Any] = {
        "account": normalize_account(merged_account),
        "user": merged_user,
        "login_timeout": 10,
    }
    if mode == "pat":
        # Programmatic Access Token: authenticator=PROGRAMMATIC_ACCESS_TOKEN +
        # the token value (carried in the password field — never a login
        # password and never a private key).
        kwargs["authenticator"] = "PROGRAMMATIC_ACCESS_TOKEN"
        kwargs["token"] = merged_password
    elif pem:
        kwargs["private_key"] = load_snowflake_private_key(pem, private_key_passphrase)
    elif merged_password:
        kwargs["password"] = merged_password
    if merged_database:
        kwargs["database"] = merged_database
    if merged_schema:
        kwargs["schema"] = merged_schema
    if merged_warehouse:
        kwargs["warehouse"] = merged_warehouse
    if login_role:
        kwargs["role"] = login_role
    return kwargs


def load_snowflake_private_key(pem: str, passphrase: str = "") -> bytes:
    """PKCS#8 DER bytes for snowflake.connector ``private_key=``."""
    blob = (pem or "").strip().encode("utf-8")
    if not blob:
        raise ValueError("Snowflake private key is empty")
    try:
        from cryptography.hazmat.primitives import serialization
    except ImportError as exc:
        raise RuntimeError(
            "cryptography is required for Snowflake key-pair authentication"
        ) from exc
    password = passphrase.encode("utf-8") if passphrase.strip() else None
    key = serialization.load_pem_private_key(blob, password=password)
    return key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


class SnowflakeWarehouseError(RuntimeError):
    """The configured warehouse cannot be used by this login (QA r12 D1)."""


def snowflake_object_unusable_message(kind: str, name: str) -> str:
    """``Warehouse X does not exist or is not authorized`` — one wording."""
    grant = {
        "Schema": "the role has USAGE on it and its database",
        "Role": "the role is granted to this user",
    }.get(kind, "the role has USAGE on it")
    return (
        f"{kind} {name} does not exist or is not authorized for this login. "
        f"Check the connector's {kind.lower()} name and that {grant}."
    )


_NAMED_OBJECT_RE = re.compile(
    r"\b(warehouse|database|schema|role)\s+'([^']+)'[^.]*?"
    r"(?:does not exist|not authorized|not granted|not accessible)",
    re.IGNORECASE,
)


def _named_snowflake_object_message(raw: str) -> str | None:
    """Name the warehouse/database/schema/role Snowflake refused (D1).

    ``Database 'X' does not exist or not authorized`` became "Snowflake
    database or schema was not found" — the name the operator must fix was
    dropped. A message that already names it passes through.
    """
    text = (raw or "").strip()
    if re.match(
        r"^(Warehouse|Database|Schema|Role) \S.* does not exist or is not authorized",
        text,
    ):
        return text
    m = _NAMED_OBJECT_RE.search(text)
    if not m:
        return None
    return snowflake_object_unusable_message(m.group(1).capitalize(), m.group(2))


def use_snowflake_warehouse(cur: Any, warehouse: str, quoted: str = "") -> None:
    """``USE WAREHOUSE``, naming the warehouse when Snowflake refuses it (D1).

    Snowflake answers a missing or ungranted warehouse with the anonymous
    ``002043 Object does not exist, or operation cannot be performed`` — the
    operator then read "Destination or resource not found".
    """
    from connectors.sql_identifiers import quote_sql_identifier

    try:
        cur.execute(f"USE WAREHOUSE {quoted or quote_sql_identifier(warehouse)}")
    except Exception as exc:
        low = str(exc).lower()
        if (
            _snowflake_object_missing(exc)
            or "not authorized" in low
            or "operation cannot be performed" in low
        ):
            raise SnowflakeWarehouseError(
                snowflake_object_unusable_message("Warehouse", warehouse)
            ) from exc
        raise


def classify_snowflake_connect_error(raw: str, auth_mode: str = "") -> str | None:
    """Honest operator copy — do not call an invalid role a bad password."""
    stripped = (raw or "").strip()
    text = stripped.lower()
    if not text:
        return None
    if stripped in {
        SNOWFLAKE_ACCOUNT_NOT_FOUND_MSG,
        SNOWFLAKE_HOST_ONLY_URL_MSG,
        SNOWFLAKE_PLACEHOLDER_HOST_MSG,
        SNOWFLAKE_BAD_PASSWORD_MSG,
        SNOWFLAKE_TOKEN_EXPIRED_MSG,
    }:
        return stripped
    if _SNOWFLAKE_TOKEN_EXPIRED.search(stripped):
        return SNOWFLAKE_TOKEN_EXPIRED_MSG
    if "form placeholder" in text or is_placeholder_snowflake_account(stripped):
        return SNOWFLAKE_PLACEHOLDER_HOST_MSG
    # 404 / 290404 / 513 on login-request is a missing account host, not auth.
    # The path contains "login" and used to be humanized as a bad password.
    if re.search(r"290404|\b513\b", text) or (
        "login-request" in text and re.search(r"\b404\b|not found", text)
    ) or re.search(r"verify the account name|account name is correct", text):
        return SNOWFLAKE_ACCOUNT_NOT_FOUND_MSG
    if re.search(r"network policy|not allowed to access|390403|390422", text):
        return (
            f"Snowflake blocked this IP (network policy). Allow the {PRODUCT_NAME} egress "
            "address or ask your Snowflake admin to update the policy."
        )
    if re.search(
        r"password.{0,40}(not allowed|disabled|not enabled|deprecated)|"
        r"single-factor password|authentication policy|394400|394504|"
        r"authentication_method",
        text,
    ):
        return (
            "Snowflake refused password-only login (authentication policy / MFA "
            "rollout). Use Programmatic access token or Key-pair (JWT). "
            "Password-only Test cannot complete MFA."
        )
    if re.search(r"mfa|duo|ext_auth|390195|394508|multi-factor", text):
        return (
            "Snowflake requires MFA or key-pair for this user. Password-only login "
            "is refused. Use Programmatic access token or Key-pair on Connectors."
        )
    if re.search(r"jwt|private.?key|390144|invalid token|programmatic access token", text):
        # A PAT is itself a JWT — an invalid-token refusal under auth_mode=pat
        # means Snowflake rejected the stored token, not a key. Name the
        # credential actually used so operators are not sent to ALTER USER.
        if auth_mode == "pat":
            return (
                "Snowflake refused the programmatic access token (PAT) — it is "
                "expired, revoked, or was not issued for this user/account. "
                f"Re-save the connector with a valid PAT ({PRODUCT_NAME} stores it in "
                "the Password/PAT field), or switch the record to Key-pair."
            )
        if auth_mode == "user_pass":
            # A token-shaped refusal on a password attempt means the password
            # was rejected (or a JWT-looking value was stored in the password
            # field) — no private key was used, so name the password.
            return (
                "Snowflake refused the stored password. Check the password, or "
                "switch to Programmatic access token / Key-pair if this user "
                "requires token or key auth."
            )
        return (
            "Snowflake key-pair authentication failed. Check the username, account "
            "host, and that the public key is assigned (ALTER USER … SET RSA_PUBLIC_KEY)."
        )
    named = _named_snowflake_object_message(stripped)
    if named:
        return named
    if re.search(
        r"role .+ (does not exist|not granted|not authorized)|unknown role|"
        r"invalid role|251006|390201|specified in the connect string",
        text,
    ):
        return (
            "Snowflake role is invalid or not granted to this user. Leave Role blank "
            "to use the user's default role, or enter a role the user can assume."
        )
    if re.search(r"warehouse .+ (does not exist|not authorized)|invalid warehouse|000606", text):
        return (
            "Snowflake warehouse is invalid or not granted (no active warehouse in "
            "the session). Check the connector's warehouse name and USAGE privilege."
        )
    if re.search(
        r"database .+ (does not exist|not authorized)|schema .+ (does not exist|not authorized)",
        text,
    ):
        return (
            "Snowflake database or schema was not found or is not granted. Check names "
            "and privileges."
        )
    if re.search(
        r"250001|incorrect username|incorrect password|invalid username or password|"
        r"rejected the username or password",
        text,
    ):
        return SNOWFLAKE_BAD_PASSWORD_MSG
    if re.search(
        r"takes 0 positional arguments|snowflakeconnection\.__init__",
        text,
    ):
        return SNOWFLAKE_HOST_ONLY_URL_MSG
    return None


def _is_local_account(account: str) -> bool:
    return account.lower() in ("local", "localhost", "fakesnow")


def _import_fakesnow(account: str) -> Any:
    """fakesnow for a local account, or a clean refusal where it is not installed.

    fakesnow is a test tool (requirements-dev.txt); the production image does not
    ship it, so a "local" account there must not surface a raw ImportError.
    """
    try:
        import fakesnow
    except ImportError as exc:
        missing = getattr(exc, "name", None) or "fakesnow"
        raise RuntimeError(
            f"Snowflake account '{account}' is the local Snowflake emulator (fakesnow), which is "
            "not installed on this server: it is a test tool that production images do not ship "
            f"(missing module: {missing}). Use your Snowflake account identifier (for example "
            "xy12345.us-east-1) instead. No connection was attempted."
        ) from exc
    return fakesnow


def snowflake_schema_and_table(schema: str, table: str) -> tuple[str, str]:
    """``(schema, bare table)`` for a possibly schema-qualified Snowflake name.

    ``PUBLIC.HQ0609_SF`` is a schema and a table, not one identifier (D288):
    quoted whole it names an object that does not exist. The table's own
    qualifier wins over the connector schema; a quoted dotted name stays one
    name (``split_qualified_table``).
    """
    from connectors.sql_identifiers import snowflake_fold_identifier, split_qualified_table

    own_schema, bare = split_qualified_table(str(table or ""), schema or None)
    resolved_schema = str(own_schema or schema or "PUBLIC").strip() or "PUBLIC"
    if own_schema and own_schema != schema:
        resolved_schema = snowflake_fold_identifier(resolved_schema)
    return resolved_schema, bare


def resolve_snowflake_table_name(cur: Any, schema: str, table: str) -> str | None:
    """Return the exact ``TABLE_NAME`` as stored, or ``None`` if not visible.

    Datawrap historically created quoted lowercase tables via
    ``sanitize_identifier`` + ``"name"`` quoting (e.g. ``"csvtestfile"``), while
    readers fold unquoted-style names to ``CSVTESTFILE``. Preview then fails with
    ``002003 Object 'DATAFLOW.PUBLIC.CSVTESTFILE' does not exist`` even though the
    lowercase table exists and information_schema can see it.
    """
    from connectors.sql_identifiers import snowflake_fold_identifier

    schema_f = snowflake_fold_identifier((schema or "PUBLIC").strip() or "PUBLIC")
    raw = (table or "").strip()
    if not raw:
        raise ValueError("Snowflake table name is empty")
    # A schema-qualified name resolves inside its own schema (D288). When that
    # schema is not the one the caller passed, the stored name is handed back
    # re-qualified so snowflake_qualified_table() addresses the right schema.
    own_schema, bare = snowflake_schema_and_table(schema, raw)
    if bare != raw:
        found = resolve_snowflake_table_name(cur, own_schema, bare)
        if found is None:
            return None
        return found if own_schema == _folded_schema(schema) else f"{own_schema}.{found}"

    candidates: list[str] = []
    for c in (snowflake_fold_identifier(raw), raw, raw.upper(), raw.lower()):
        if c and c not in candidates:
            candidates.append(c)

    for cand in candidates:
        try:
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE UPPER(table_schema) = UPPER(%s)
                  AND table_name = %s
                  AND table_type = 'BASE TABLE'
                LIMIT 1
                """,
                (schema_f, cand),
            )
            row = cur.fetchone()
            if row and row[0]:
                return str(row[0])
        except Exception as exc:
            logger.debug("Candidate table resolution failed for %r: %s", cand, exc)
            continue

    try:
        cur.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE UPPER(table_schema) = UPPER(%s)
              AND UPPER(table_name) = UPPER(%s)
              AND table_type = 'BASE TABLE'
            LIMIT 1
            """,
            (schema_f, raw),
        )
        row = cur.fetchone()
        if row and row[0]:
            return str(row[0])
    except Exception as exc:
        logger.warning("Exception suppressed: %s", exc, exc_info=exc)

    return None


def resolve_or_fold_snowflake_table(cur: Any, schema: str, table: str) -> str:
    """Resolve stored table name, or Snowflake-fold for a not-yet-created table.

    A qualified name resolves in its own schema and comes back re-qualified
    when that differs from ``schema`` (see ``resolve_snowflake_table_name``).
    """
    from connectors.sql_identifiers import snowflake_fold_identifier

    found = resolve_snowflake_table_name(cur, schema, table)
    if found:
        return found
    own_schema, bare = snowflake_schema_and_table(schema, (table or "").strip())
    folded = snowflake_fold_identifier(bare)
    return folded if own_schema == _folded_schema(schema) else f"{own_schema}.{folded}"


def snowflake_physical_name_map(
    cur: Any, schema: str, table: str
) -> dict[str, str] | None:
    """Stored column names keyed by UPPER — one DESC lookup.

    ``None`` means the catalog could not be probed (callers keep legacy raw
    quoting); an empty dict means the table was probed and does not exist.
    """
    try:
        rows = snowflake_physical_column_rows(cur, schema, table)
    except Exception:
        return None
    return {str(r[0]).upper(): str(r[0]) for r in (rows or [])}


def snowflake_column_name(
    name: Any,
    physical_names: dict[str, str] | None = None,
) -> str:
    """Stored column name — live stored name first, fold for create-new.

    The one column resolver for every Snowflake writer and reader. The table
    name binds to its stored/folded case before DDL, but column projections
    quoted the raw logical name — a create-new table stored case-sensitive
    ``"user_id"`` columns that no unquoted ``user_id``/``USER_ID`` read could
    ever see (M5). When the catalog was probed, the stored name wins (a
    pre-existing lower-quoted table keeps landing); a column the table does
    not have folds the way unquoted SQL does. An unprobed catalog keeps
    legacy raw quoting rather than guess.
    """
    from connectors.sql_identifiers import snowflake_fold_identifier

    raw = str(name or "")
    if physical_names is not None:
        live = physical_names.get(raw.upper())
        if live is not None:
            return live
        return snowflake_fold_identifier(raw)
    return raw


def snowflake_column_ref(
    name: Any,
    physical_names: dict[str, str] | None = None,
) -> str:
    """Quoted :func:`snowflake_column_name`."""
    from connectors.sql_identifiers import quote_sql_identifier

    return quote_sql_identifier(snowflake_column_name(name, physical_names))


def snowflake_select_list(
    names: list[str], physical_names: dict[str, str] | None
) -> str:
    """Projection of logical ``names`` over their stored columns.

    Readers quoted the logical ``"id"`` while the writer had created the
    folded ``ID`` — ``000904 invalid identifier`` failed every Gate-8 read of
    a plain table (D120a). Each column resolves through
    :func:`snowflake_column_ref` and is aliased back to its logical name, so
    callers keep keying rows, checksums and type maps by the names they asked
    for.
    """
    from connectors.sql_identifiers import quote_sql_identifier

    items: list[str] = []
    for name in names:
        ref = snowflake_column_ref(name, physical_names)
        logical = quote_sql_identifier(str(name))
        items.append(ref if ref == logical else f"{ref} AS {logical}")
    return ", ".join(items)


def snowflake_sa_projection(
    sa_conn: Any, schema: str, table: str, names: list[str]
) -> tuple[str, Any]:
    """Select list and column-ref resolver for a SQLAlchemy Snowflake read.

    The transform proof quoted the logical ``"id"`` over the writer's folded
    ``ID`` — ``000904 invalid identifier`` made every shaped Snowflake run
    "unverifiable" (QA r12 D8). It now resolves through the writer's own
    :func:`snowflake_column_ref`, probing the stored names once on the same
    connection.
    """
    from connectors.sql_identifiers import snowflake_fold_identifier

    sch = snowflake_fold_identifier((schema or "PUBLIC").strip() or "PUBLIC")
    physical: dict[str, str] = {}
    try:
        cur = sa_conn.connection.cursor()
        try:
            resolved = resolve_or_fold_snowflake_table(cur, sch, table)
            physical = snowflake_physical_name_map(cur, sch, resolved) or {}
        finally:
            cur.close()
    except Exception as exc:
        # Unprobed: fold the way unquoted SQL (and the writer's create-new
        # DDL) does, never the raw logical spelling.
        logger.debug("snowflake projection probe failed: %s", exc, exc_info=exc)
    return (
        snowflake_select_list(list(names), physical),
        lambda name: snowflake_column_ref(name, physical),
    )


_SF_COLUMN_PROJECTIONS: tuple[str, ...] = (
    (
        "column_name, data_type, is_nullable, character_maximum_length, "
        "numeric_precision, numeric_scale, datetime_precision"
    ),
    (
        "column_name, data_type, is_nullable, character_maximum_length, "
        "numeric_precision, numeric_scale"
    ),
    "column_name, data_type, is_nullable",
)


def _snowflake_object_missing(exc: BaseException) -> bool:
    """True when Snowflake said the *table* is absent (002003 / 002043)."""
    msg = str(exc)
    low = msg.lower()
    return (
        "002003" in msg
        or "002043" in msg
        or "does not exist" in low
        or "object does not exist" in low
    )


def snowflake_physical_column_rows(
    cur: Any, schema: str, table: str
) -> list[tuple[Any, ...]]:
    """Physical column metadata as ``(name, type, nullable, len, p, s, dt_p)``.

    ``DESC TABLE`` first. ``information_schema.columns`` on shared catalogs
    (``SNOWFLAKE_SAMPLE_DATA``) federates every TPCH schema and is why
    Destination "Checking destination…" sat for minutes after a warehouse
    resume. DESC is one object lookup and returns ``NUMBER(38,10)`` text.

    A missing table (002003) must not fall through to information_schema —
    that is the SAMPLE_DATA hang. IS is only a fallback when DESC is empty
    without a missing-object error (compatible engines without DESC).
    """
    try:
        cur._dataflow_desc_pk_observed = False
        cur._dataflow_desc_pk = []
    except (AttributeError, TypeError):
        logger.debug("Snowflake cursor does not support DESC key observation metadata")
    desc, desc_missing = _snowflake_desc_column_rows(cur, schema, table)
    if desc:
        return desc
    if desc_missing:
        return []
    for projection in _SF_COLUMN_PROJECTIONS:
        try:
            cur.execute(
                f"SELECT {projection} FROM information_schema.columns "
                "WHERE UPPER(table_schema) = UPPER(%s) "
                "AND UPPER(table_name) = UPPER(%s) ORDER BY ordinal_position",
                (schema, table),
            )
            rows = [tuple(r) for r in (cur.fetchall() or [])]
        except Exception as exc:
            logger.debug(
                "snowflake information_schema projection failed (%s): %s",
                projection.split(",")[-1].strip(),
                exc,
                exc_info=exc,
            )
            continue
        if rows:
            return [r + (None,) * (7 - len(r)) for r in rows]
    return []


def _snowflake_desc_column_rows(
    cur: Any, schema: str, table: str
) -> tuple[list[tuple[Any, ...]], bool]:
    """``DESC TABLE`` rows shaped like the INFORMATION_SCHEMA projection.

    Second value is True when Snowflake said the table is absent — callers
    must not scan ``information_schema`` on ``SNOWFLAKE_SAMPLE_DATA``.
    """
    try:
        cur.execute(f"DESC TABLE {snowflake_qualified_table(schema, table)}")
        rows = list(cur.fetchall() or [])
    except Exception as exc:
        logger.debug("snowflake DESC TABLE failed: %s", exc, exc_info=exc)
        return [], _snowflake_object_missing(exc)
    out: list[tuple[Any, ...]] = []
    pk_cols: list[str] = []
    unique_cols: list[str] = []
    pk_observed = True
    for row in rows:
        if len(row) < 2:
            pk_observed = False
            continue
        kind = str(row[2]).upper() if len(row) > 2 and row[2] is not None else "COLUMN"
        if kind != "COLUMN":
            continue
        name = str(row[0] or "")
        ddl = str(row[1] or "").strip()
        if not name or not ddl:
            pk_observed = False
            continue
        nullable = "YES"
        if len(row) > 3 and row[3] is not None:
            nullable = "YES" if str(row[3]).upper().startswith("Y") else "NO"
        # DESC carries the width inside the type text, so the typmod columns
        # stay None rather than being invented as zero.
        out.append((name, ddl, nullable, None, None, None, None))
        pk_flag = str(row[5] or "").strip().upper() if len(row) > 5 else ""
        if pk_flag not in {"Y", "YES", "N", "NO"}:
            pk_observed = False
        if pk_flag in {"Y", "YES"}:
            pk_cols.append(name)
        if len(row) > 6 and str(row[6] or "").upper().startswith("Y"):
            unique_cols.append(name)
    # Stash keys on the cursor so dest introspect can skip the
    # information_schema.table_constraints join (SAMPLE_DATA hang).
    try:
        cur._dataflow_desc_pk = pk_cols
        cur._dataflow_desc_unique = unique_cols
        cur._dataflow_desc_pk_observed = bool(out) and pk_observed and len(pk_cols) <= 1
    except Exception:
        pass
    return out, False


def use_snowflake_namespace(cur: Any, *, database_q: str, schema_q: str, create: bool) -> None:
    """``USE`` the (already quoted) database and schema; create only if missing.

    Snowflake checks ``CREATE DATABASE`` (an account privilege) and ``CREATE
    SCHEMA`` before it checks ``IF NOT EXISTS``, so issuing them for objects
    that already exist fails for least-privilege roles that own only their
    database. Try ``USE`` first and fall back to ``CREATE`` only when that fails.
    """
    for kind, ident in (("DATABASE", database_q), ("SCHEMA", schema_q)):
        if not ident:
            continue
        try:
            cur.execute(f"USE {kind} {ident}")
            continue
        except Exception:
            if not create:
                raise
        cur.execute(f"CREATE {kind} IF NOT EXISTS {ident}")
        cur.execute(f"USE {kind} {ident}")


def _folded_schema(schema: str) -> str:
    from connectors.sql_identifiers import snowflake_fold_identifier

    return snowflake_fold_identifier((schema or "PUBLIC").strip() or "PUBLIC")


def snowflake_qualified_table(schema: str, table: str) -> str:
    """Quote schema.table using the exact stored/folded names (no second fold).

    An unquoted ``schema.table`` in ``table`` is two identifiers: its own
    schema wins over ``schema`` (D288 — quoting it whole named an object that
    does not exist at every read-back, DESC and COUNT site).
    """
    from connectors.sql_identifiers import quote_sql_identifier

    own_schema, bare = snowflake_schema_and_table(schema, table)
    sch = own_schema if bare != table else _folded_schema(schema)
    # ``bare`` must already be the resolved information_schema name, or a
    # folded name for a table that does not exist yet.
    return f"{quote_sql_identifier(sch)}.{quote_sql_identifier(bare)}"


def _fakesnow_db_path() -> str:
    from services.platform_config import data_dir

    path = os.environ.get("FAKESNOW_DB_PATH") or str(data_dir() / "fakesnow_data")
    os.makedirs(path, exist_ok=True)
    return path


def _is_fakesnow_catalog_error(exc: BaseException) -> bool:
    """DuckDB catalog written by a different duckdb/fakesnow version, or corrupt file.

    Field-id deserialize failures and "not a valid DuckDB database" both block
    local Snowflake emulator routes until the on-disk store is rebuilt.
    """
    msg = str(exc).lower()
    return (
        "serialization error" in msg
        or "failed to deserialize" in msg
        or "field id" in msg
        or "not a valid duckdb" in msg
        or "not a valid database" in msg
    )


def _reset_fakesnow_catalog(db_path: str) -> None:
    """Drop incompatible/corrupt fakesnow DuckDB files so the emulator can recreate them."""
    from pathlib import Path

    root = Path(db_path)
    if not root.exists():
        return
    removed = 0
    for pattern in ("*.db", "*.db.wal", "*.duckdb", "*.duckdb.wal"):
        for path in root.glob(pattern):
            try:
                path.unlink()
                removed += 1
            except OSError as exc:
                logger.warning("Could not remove fakesnow catalog file %s: %s", path, exc)
    if removed:
        logger.warning(
            "Reset fakesnow catalog at %s (%d file(s)) after DuckDB version/corruption error",
            db_path,
            removed,
        )


def _fakesnow_rollback_product_patch() -> None:
    global _fakesnow_refcount, _fakesnow_patch_cm, _fakesnow_installed_db_path
    with _fakesnow_lock:
        _fakesnow_refcount -= 1
        if _fakesnow_refcount <= 0 and _fakesnow_patch_cm is not None:
            try:
                _fakesnow_patch_cm.__exit__(*sys.exc_info())
            except Exception as exc:
                logger.debug("fakesnow patch exit during rollback: %s", exc)
            _fakesnow_patch_cm = None
            _fakesnow_refcount = 0
            _fakesnow_installed_db_path = None


def fakesnow_availability_error() -> str | None:
    """None when fakesnow and the installed connector import together.

    ``import fakesnow`` loads ``conn.py``, which imports ``fakesnow.cursor``,
    which imports ``snowflake.connector.converter``. Connector 5.0 removed
    that module, so the failure is an ImportError even when the fakesnow
    package is installed. Callers must return this text, not a generic
    "package not installed" line.
    """
    try:
        import fakesnow  # noqa: F401
        import fakesnow.cursor  # noqa: F401
        import snowflake.connector.converter as converter
    except ImportError as exc:
        return f"{type(exc).__name__}: {exc}"
    if not hasattr(converter, "SnowflakeConverter"):
        return "AttributeError: snowflake.connector.converter.SnowflakeConverter"
    return None


def _snowflake_connector_module() -> Any:
    try:
        import snowflake.connector
    except ImportError as exc:
        from connectors.driver_guard import require_driver
        raise RuntimeError(require_driver("snowflake.connector", "snowflake-connector-python")) from exc
    return snowflake.connector


# Snowflake's own type names (snowflake.connector.constants.FIELD_ID_TO_NAME)
# -> the logical carrier a query result column declares.
_SNOWFLAKE_TYPE_CARRIERS = {
    "FIXED": "DECIMAL",  # precision/scale come from the description
    "REAL": "DOUBLE",
    "TEXT": "VARCHAR",
    "DATE": "DATE",
    "TIME": "TIME",
    "TIMESTAMP": "TIMESTAMP",
    "TIMESTAMP_NTZ": "TIMESTAMP",
    "TIMESTAMP_LTZ": "TIMESTAMPTZ",
    "TIMESTAMP_TZ": "TIMESTAMPTZ",
    "VARIANT": "JSON",
    "OBJECT": "JSON",
    "ARRAY": "JSON",
    "BINARY": "VARBINARY",
    "BOOLEAN": "BOOLEAN",
}


def named_cursor_description(description: Any) -> tuple:
    """Snowflake's cursor description with each type code named by the driver.

    A Snowflake type code is a private integer that collides with the MySQL
    and PostgreSQL code tables, so services.decimal_observe never reads one
    (MX2-07: an untrusted int invents nothing; the sample decides). Here the
    description is known to come from snowflake-connector-python, and the
    driver's own FIELD_ID_TO_NAME names the code, so TO_VARCHAR output is
    VARCHAR and a NUMBER(38,0) is DECIMAL(38,0) instead of the raw "2" or a
    value-inferred INTEGER/TIMESTAMP (D17). The name rides the existing
    explicit-carrier slot (CursorDeclaredType); an unknown code is left as
    the driver reported it.
    """
    try:
        from snowflake.connector.constants import FIELD_ID_TO_NAME
    except ImportError:  # no driver: nothing names the codes
        FIELD_ID_TO_NAME = {}
    from services.decimal_observe import CursorDeclaredType

    named: list[tuple] = []
    for desc in description or ():
        row = tuple(desc)
        code = row[1] if len(row) > 1 else None
        type_name = (
            FIELD_ID_TO_NAME.get(code)
            if isinstance(code, int) and not isinstance(code, bool)
            else None
        )
        carrier = _SNOWFLAKE_TYPE_CARRIERS.get(str(type_name or "").upper())
        if carrier:
            row = (row[0], CursorDeclaredType(str(type_name), carrier), *row[2:])
        named.append(row)
    return tuple(named)


_converter_class: type | None = None

_SHORT_YEAR = re.compile(r"^(\d{1,3})(?=-)")


def _iso_year(text: str) -> str:
    """Zero-pad a leading year to the four digits ISO 8601 requires."""
    return _SHORT_YEAR.sub(lambda m: m.group(1).zfill(4), text, count=1)


def snowflake_converter_class() -> type:
    """``converter_class`` for every DataFlow Snowflake connection.

    The connector picks a bind method by the value's exact class name, so a
    ``WireLiteral`` (a decoded sentinel-spelling literal) failed with "Binding
    data in type (wireliteral) is not supported" (D120b). Every Snowflake bind —
    writer, SQLAlchemy (SCD2/mirror) and verification reads — goes through
    this connection, so its converter is the one driver boundary to normalize.
    """
    global _converter_class
    if _converter_class is None:
        from snowflake.connector.converter import SnowflakeConverter

        from services.value_serializer import driver_bind_value

        class _DataflowSnowflakeConverter(SnowflakeConverter):
            def to_snowflake(self, value: Any) -> Any:
                return super().to_snowflake(driver_bind_value(value))

            def snowflake_type(self, value: Any) -> str | None:
                return super().snowflake_type(driver_bind_value(value))

            def to_snowflake_bindings(self, snowflake_type: str, value: Any) -> str:
                return super().to_snowflake_bindings(
                    snowflake_type, driver_bind_value(value)
                )

            # D64. The connector spells a client-side bound year with ``{year:d}``
            # (year 1 -> ``1-01-01``); a literal needs the ISO four digits.
            def _datetime_to_snowflake(self, value: Any) -> str:
                return _iso_year(super()._datetime_to_snowflake(value))

            def _date_to_snowflake(self, value: Any) -> str:
                return _iso_year(super()._date_to_snowflake(value))

            # D64. A TIMESTAMP_LTZ is read into the session zone; west of UTC the
            # earliest instants land in year 0, which ``datetime`` cannot hold.
            # The instant is what matters, so such a value is read as UTC.
            def _TIMESTAMP_LTZ_to_python(self, ctx: dict[str, Any]) -> Any:
                session_read = super()._TIMESTAMP_LTZ_to_python(ctx)
                from datetime import timezone as _tz

                def read(value: str) -> Any:
                    try:
                        return session_read(value)
                    except OverflowError:
                        return SnowflakeConverter.create_timestamp_from_string(
                            value, ctx["scale"], _tz.utc
                        )

                return read

            _TIMESTAMP_to_python = _TIMESTAMP_LTZ_to_python

        _converter_class = _DataflowSnowflakeConverter
    return _converter_class


def _open_connection(**kwargs: Any) -> Any:
    """Log in to Snowflake; a tool deadline passing meanwhile names this account (D187)."""
    from src.ai.copilot.tool_deadline import waiting_on

    with waiting_on({"host": str(kwargs.get("account") or ""), "port": 443}):
        return _login(**kwargs)


def _login(
    *,
    account: str,
    username: str,
    password: str,
    database: str,
    schema: str,
    warehouse: str,
    connection_string: str,
    role: str = "",
    private_key: str = "",
    private_key_passphrase: str = "",
    auth_mode: str = "",
    session_parameters: dict[str, Any] | None = None,
) -> Any:
    kwargs = snowflake_connect_kwargs(
        account=account,
        username=username,
        password=password,
        database=database,
        schema=schema,
        warehouse=warehouse,
        connection_string=connection_string,
        role=role,
        private_key=private_key,
        private_key_passphrase=private_key_passphrase,
        auth_mode=auth_mode,
    )

    snowflake_connector = _snowflake_connector_module()
    kwargs["converter_class"] = snowflake_converter_class()
    if session_parameters:
        # Set at login: no ALTER SESSION round trip afterwards (D187).
        kwargs["session_parameters"] = {
            **dict(kwargs.get("session_parameters") or {}),
            **session_parameters,
        }

    # Use fakesnow for local/emulator testing; it patches snowflake.connector.connect
    # and persists databases to disk so read-after-write works across connections.
    if _is_local_account(kwargs["account"]):
        fakesnow = _import_fakesnow(kwargs["account"])

        global _fakesnow_refcount, _fakesnow_patch_cm, _fakesnow_installed_db_path

        db_path = _fakesnow_db_path()
        catalog_retry_done = False

        while True:
            product_managed = False
            with _fakesnow_lock:
                if (
                    _fakesnow_patch_cm is not None
                    and _fakesnow_installed_db_path != db_path
                ):
                    # The active patch is pinned to a different catalog —
                    # drop it so this connect binds the right db_path. Also
                    # at refcount 0: FAKESNOW_KEEP_PATCH (CI) leaves the patch
                    # active after the last close, and sharing it wrote every
                    # later test into the first test's catalog.
                    try:
                        _fakesnow_patch_cm.__exit__(None, None, None)
                    except Exception:
                        pass
                    _fakesnow_patch_cm = None
                    _fakesnow_refcount = 0
                    _fakesnow_installed_db_path = None
                already_patched = isinstance(snowflake_connector.connect, unittest.mock.MagicMock)
                connect_mod = getattr(snowflake_connector.connect, "__module__", "") or ""
                if not already_patched and connect_mod.startswith("fakesnow"):
                    already_patched = True
                if _fakesnow_refcount > 0:
                    # Product already owns the active patch; just share it.
                    _fakesnow_refcount += 1
                    product_managed = True
                elif not already_patched:
                    # No existing patch — install one and own it.
                    try:
                        _fakesnow_patch_cm = fakesnow.patch(
                            db_path=db_path,
                            nop_regexes=[r"^USE WAREHOUSE"],
                        )
                        _fakesnow_patch_cm.__enter__()
                        _fakesnow_refcount = 1
                        _fakesnow_installed_db_path = db_path
                        product_managed = True
                    except (AssertionError, RuntimeError) as exc:
                        # Nested fakesnow.patch() raises when a test already patched.
                        if "already patched" not in str(exc).lower():
                            raise
                        product_managed = False
                else:
                    # A test/framework already patched the connector; use it but do
                    # not manage its lifecycle.
                    product_managed = False

            try:
                conn = snowflake_connector.connect(**kwargs)
            except Exception as exc:
                # If we installed a patch for this connect attempt, roll it back so a
                # failed local connection cannot leak the patch into later tests.
                if product_managed:
                    _fakesnow_rollback_product_patch()
                if (
                    product_managed
                    and not catalog_retry_done
                    and _is_fakesnow_catalog_error(exc)
                ):
                    catalog_retry_done = True
                    _reset_fakesnow_catalog(db_path)
                    continue
                raise

            orig_close = conn.close

            def _close() -> None:
                try:
                    orig_close()
                finally:
                    if product_managed:
                        _fakesnow_exit_patch()

            conn.close = _close  # type: ignore[assignment]
            # fakesnow binds client-side with a stock converter of its own and
            # ignores ``converter_class``; its cursors get the product one too.
            orig_cursor = conn.cursor
            converter_class = kwargs["converter_class"]

            def _cursor(*args: Any, **cursor_kwargs: Any) -> Any:
                cur = orig_cursor(*args, **cursor_kwargs)
                cur._converter = converter_class()
                return cur

            conn.cursor = _cursor  # type: ignore[assignment]
            return conn

    return snowflake_connector.connect(**kwargs)


_SESSION_STATEMENT = re.compile(
    r"^\s*(ALTER\s+SESSION\s+SET\s+(?P<param>\w+)|USE\s+(?P<kind>WAREHOUSE|DATABASE|SCHEMA|ROLE)\b)",
    re.IGNORECASE,
)


_BEGIN = re.compile(r"^\s*(?:BEGIN|START\s+TRANSACTION)\b", re.I)


def _opens_transaction(command: Any, key: str | None, normalized: str) -> bool:
    """``BEGIN`` / ``START TRANSACTION`` or ``AUTOCOMMIT = FALSE`` on the login."""
    if not isinstance(command, str):
        return False
    if _BEGIN.match(command):
        return True
    return key == "AUTOCOMMIT" and "FALSE" in normalized


def _session_statement_key(sql: Any) -> str | None:
    """``ALTER SESSION SET x`` / ``USE x`` statements set session state."""
    if not isinstance(sql, str):
        return None
    match = _SESSION_STATEMENT.match(sql)
    if not match:
        return None
    return (match.group("param") or match.group("kind") or "").upper()


class _PlanCursor:
    """A consumer's cursor on the shared login.

    Every consumer was written for a fresh session, so each one re-sent
    ``ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS`` and ``USE WAREHOUSE /
    DATABASE / SCHEMA``: ten of the sixteen statements one PG -> Snowflake plan
    sent were these, a Snowflake round trip each (D187). On the shared login a
    statement that would set the session to the value it already holds is
    answered here; any other value is sent and remembered. A ``USE`` is
    compared with the session context read once after login, and a read-only
    catalog statement another step already sent (``DESC TABLE``, ``SHOW``,
    ``SELECT CURRENT_ROLE()``) is answered from that step's result
    (:mod:`connectors.snowflake_session_state`).
    """

    def __init__(self, session: "_PlanSession", cur: Any) -> None:
        self._session = session
        self._cur = cur
        self._replay: Any = None

    def execute(self, command: Any, *args: Any, **kwargs: Any) -> Any:
        from connectors.snowflake_session_state import (
            CATALOG_CONTEXT,
            Answer,
            Replay,
            cache_key,
            context_answer,
            context_select,
            ends_cached_answers,
            use_target,
        )

        self._replay = None
        bare = not kwargs and all(not a for a in args)
        key = _session_statement_key(command)
        normalized = " ".join(str(command).split()).upper() if key else ""
        use = use_target(command) if bare else None
        cached = cache_key(command) if bare else None
        session = self._session
        if bare:
            with session._lock:
                if use is not None and session._context.get(use[0]) == use[1]:
                    return self
                if key and session._state.get(key) == normalized:
                    return self
                answer = session._answers.get(cached) if cached else None
                if answer is None:
                    asked = context_select(command)
                    answer = context_answer(asked, session._context) if asked else None
            if answer is not None:
                if answer.error is not None:
                    raise answer.error
                self._replay = Replay(answer)
                return self
        if _opens_transaction(command, key, normalized):
            with session._lock:
                session._txn_open = True
        try:
            result = self._cur.execute(command, *args, **kwargs)
        except Exception as exc:
            if cached and type(exc).__name__ == "ProgrammingError":
                # "does not exist" / "not authorized" is the catalog's answer too.
                with session._lock:
                    session._answers[cached] = Answer(error=exc)
            raise
        with session._lock:
            if key:
                if key in {"DATABASE", "WAREHOUSE"}:
                    # A new database or warehouse changes what SCHEMA means.
                    session._state.pop("SCHEMA", None)
                session._state[key] = normalized
            if use is not None or key in {"DATABASE", "SCHEMA", "WAREHOUSE", "ROLE"}:
                kind = use[0] if use is not None else key
                if use is not None:
                    session._context[kind] = use[1]
                    if kind == "DATABASE":
                        session._context.pop("SCHEMA", None)
                else:
                    session._context.pop(kind, None)
                if kind in CATALOG_CONTEXT:
                    # A warehouse is compute only; the catalog answers stand.
                    session._answers.clear()
            elif cached is None and ends_cached_answers(command):
                session._answers.clear()
        if cached is not None:
            answer = Answer(description=self._cur.description, rows=list(self._cur.fetchall() or []))
            with session._lock:
                session._answers[cached] = answer
            self._replay = Replay(answer)
            return self
        return self if result is self._cur else result

    def fetchone(self) -> Any:
        return self._replay.fetchone() if self._replay is not None else self._cur.fetchone()

    def fetchall(self) -> Any:
        return self._replay.fetchall() if self._replay is not None else self._cur.fetchall()

    def fetchmany(self, *args: Any, **kwargs: Any) -> Any:
        if self._replay is not None:
            return self._replay.fetchmany(*args, **kwargs)
        return self._cur.fetchmany(*args, **kwargs)

    @property
    def description(self) -> Any:
        return self._replay.description if self._replay is not None else self._cur.description

    @property
    def rowcount(self) -> Any:
        return self._replay.rowcount if self._replay is not None else self._cur.rowcount

    def __enter__(self) -> "_PlanCursor":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def close(self) -> None:
        try:
            self._cur.close()
        except Exception as exc:  # noqa: BLE001 - closing must never raise
            logger.debug("Snowflake cursor close failed: %s", exc)

    def __iter__(self) -> Any:
        return iter(self._replay) if self._replay is not None else iter(self._cur)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._cur, name)


class _PlanSession:
    """One real Snowflake login shared by every consumer of an endpoint scope."""

    def __init__(
        self,
        open_fn: Callable[[], Any],
        *,
        session_parameters: dict[str, Any] | None = None,
        local_emulator: bool = False,
        login_warehouse: str = "",
        warm_key: Any = None,
    ) -> None:
        from connectors import snowflake_warm_login as warm

        self._open = open_fn
        self._login_warehouse = login_warehouse
        #: D187: the endpoint key this login is parked under when the call ends.
        self._warm_key = warm_key if warm_key is not None and warm.enabled(local_emulator) else None
        #: An explicit transaction (BEGIN / AUTOCOMMIT off) is open on the login.
        self._txn_open = False
        self._shut = False
        self._lock = threading.Lock()
        self._session_parameters = dict(session_parameters or {})
        self._local_emulator = local_emulator
        #: Session settings this login holds (see :class:`_PlanCursor`).
        self._state: dict[str, str] = {}
        #: Stored names of the current WAREHOUSE / DATABASE / SCHEMA / ROLE.
        self._context: dict[str, str] = {}
        #: Read-only catalog answers kept for this login (normalized SQL -> Answer).
        self._answers: dict[str, Any] = {}
        context = None
        if self._warm_key is not None:
            self._conn, context = warm.open_or_take(self._warm_key, open_fn)
        else:
            self._conn = open_fn()
        if context is not None:
            # A parked login of the previous call: it holds exactly the session
            # it was parked with, so nothing is re-read.
            self._state = self._login_state_from_parameters()
            self._context = dict(context)
        else:
            self._learn_login()
        self._login_state = dict(self._state)
        self._login_context = dict(self._context)

    def _login_state_from_parameters(self) -> dict[str, str]:
        return {
            name.upper(): f"ALTER SESSION SET {name.upper()} = {value}".upper()
            for name, value in self._session_parameters.items()
        }

    def _learn_login(self) -> None:
        """What the login set, read in one statement instead of one per step."""
        from connectors.snowflake_session_state import Answer, context_query

        self._state = self._login_state_from_parameters()
        self._context.clear()
        self._answers.clear()
        sql, kinds = context_query(self._local_emulator)
        try:
            cur = self._conn.cursor()
            try:
                cur.execute(sql)
                row = cur.fetchone() or ()
                description = list(cur.description or [])
            finally:
                cur.close()
        except Exception as exc:  # noqa: BLE001 - consumers then set it themselves
            logger.debug("Snowflake session context not read: %s", exc)
            return
        if self._local_emulator and self._login_warehouse:
            from connectors.snowflake_session_state import canonical_identifier

            # The emulator has no warehouses and answers USE WAREHOUSE as a
            # no-op: the login's own is the current one.
            name = canonical_identifier(self._login_warehouse)
            if name:
                self._context["WAREHOUSE"] = name
        for index, kind in enumerate(kinds):
            value = row[index] if index < len(row) else None
            if value:
                self._context[kind] = str(value)
                if kind not in {"WAREHOUSE", "VERSION"} and index < len(description):
                    self._answers[f"SELECT CURRENT_{kind}()"] = Answer(
                        description=[description[index]], rows=[(value,)]
                    )
        if self._context.get("VERSION") and len(description) > kinds.index("VERSION"):
            self._answers["SELECT CURRENT_VERSION()"] = Answer(
                description=[description[kinds.index("VERSION")]],
                rows=[(self._context["VERSION"],)],
            )

    def cursor(self, *args: Any, **kwargs: Any) -> Any:
        """A fresh cursor per consumer; reconnects once if the session was lost."""
        with self._lock:
            if self._conn.is_closed():
                self._conn = self._open()
                relearn = True
            else:
                relearn = False
        if relearn:
            self._learn_login()
        with self._lock:
            cur = self._conn.cursor(*args, **kwargs)
        return _PlanCursor(self, cur)

    def shut(self) -> None:
        with self._lock:
            already = self._shut
            self._shut = True
            if not already and self._parkable():
                from connectors import snowflake_warm_login as warm

                if warm.park(self._warm_key, self._conn, self._context):
                    return
            try:
                self._conn.close()
            except Exception as exc:  # noqa: BLE001 - closing must never raise
                logger.warning("Exception suppressed: %s", exc, exc_info=exc)

    def _parkable(self) -> bool:
        """The login still holds the session it was set up with (D187)."""
        if self._warm_key is None or self._txn_open:
            logger.debug("Snowflake plan login not parked: warm=%s txn=%s", self._warm_key is not None, self._txn_open)
            return False
        ok = self._state == self._login_state and self._context == self._login_context
        if not ok:
            logger.debug(
                "Snowflake plan login not parked: session changed (%s -> %s, %s -> %s)",
                self._login_state, self._state, self._login_context, self._context,
            )
        return ok


class _PlanConnection:
    """What a consumer holds: cursors come from the shared login, ``close`` is a no-op."""

    def __init__(self, session: _PlanSession) -> None:
        self._session = session

    def cursor(self, *args: Any, **kwargs: Any) -> Any:
        return self._session.cursor(*args, **kwargs)

    def close(self) -> None:
        """The scope owns the login; a consumer finishing must not end it."""

    def is_closed(self) -> bool:
        return False

    def rollback(self) -> Any:
        """A step abandoned at its budget hands its connection back after the
        scope ended the login: nothing is left to roll back, and the pool's
        reset must not log the closed login as an error."""
        if self._session._shut:
            return None
        if not self._session._txn_open:
            # The plan login runs autocommit and nothing opened a transaction:
            # the pool's reset ROLLBACK has nothing to undo, and on a real
            # account it is a round trip inside the tool's deadline (D187).
            return None
        return self._session._conn.rollback()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._session._conn, name)


def snowflake_plan_scope():
    """Log in to each distinct Snowflake endpoint once (D187).

    This is :func:`services.endpoint_session.endpoint_session_scope`, which
    every deadline-bound tool call now opens for every engine; the name stays
    for callers that open it explicitly.
    """
    from services.endpoint_session import endpoint_session_scope

    return endpoint_session_scope()


def get_connection(**kwargs: Any) -> Any:
    """A Snowflake connection; one shared login per endpoint inside an endpoint scope."""
    from services.endpoint_session import borrow, in_scope

    from src.ai.copilot.tool_deadline import remaining_seconds

    left = remaining_seconds()
    if left is not None and left <= 0:
        # A step whose budget is spent (its tool call already answered) must
        # not start a Snowflake login nobody will use (D187).
        raise TimeoutError("the tool call's time is spent; Snowflake login not started")
    if not in_scope("snowflake"):
        return _open_connection(**kwargs)
    # The passphrase only matters to a key-pair login; callers pass the password
    # there too, which must not split one login in two.
    key_pair = bool(kwargs.get("private_key"))
    key = (
        str(kwargs.get("account") or "").lower(),
        *(
            str(kwargs.get(k) or "")
            for k in ("username", "password", "database", "warehouse", "connection_string",
                      "role", "private_key", "auth_mode")
        ),
        str(kwargs.get("private_key_passphrase") or "") if key_pair else "",
        str(kwargs.get("schema") or "").upper(),
    )
    from connectors.snowflake_session_state import PLAN_SESSION_PARAMETERS

    local = _is_local_account(str(kwargs.get("account") or ""))
    # The emulator's catalog is a file: a login parked for one is not another's.
    warm_key = (*key, _fakesnow_db_path() if local else "")
    session, _release = borrow(
        "snowflake",
        key,
        lambda: _PlanSession(
            lambda: _open_connection(**kwargs, session_parameters=PLAN_SESSION_PARAMETERS),
            session_parameters=PLAN_SESSION_PARAMETERS,
            local_emulator=local,
            login_warehouse=str(kwargs.get("warehouse") or ""),
            warm_key=warm_key,
        ),
        close=lambda s: s.shut(),
        shared=True,
    )
    return _PlanConnection(session)
