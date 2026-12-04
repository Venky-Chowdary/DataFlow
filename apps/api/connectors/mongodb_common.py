"""Shared MongoDB URI helpers and client cache for reader, writer, and adapter probes."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from urllib.parse import parse_qs, urlencode

# PyMongo clients manage their own connection pools and are thread-safe. Reusing a
# single client per connection string removes per-batch connection handshake
# overhead, which is the dominant cost for large streaming transfers.
_mongo_client_cache: dict[str, Any] = {}
#: When each cached client was last asked for (monotonic seconds).
_mongo_client_used: dict[str, float] = {}
#: Each client's cache state lives on the client itself (``_df_cache_state``):
#: ``leases`` held (a holder is mid-operation), ``plain`` (ever handed out
#: without a lease: a caller may still iterate it, so the cache never closes
#: it) and ``retired`` (dropped from the cache while leased: the last release
#: closes it). Tables keyed by ``id(client)`` outlived their clients, and a new
#: client that reused a dead one's id inherited its leases (D447 re-review).
_STATE_ATTR = "_df_cache_state"
_cache_lock = threading.Lock()
#: Every MongoClient runs a monitor and a kill-cursors thread per server for as
#: long as it lives. The cache kept one per connection string ever used (each
#: connector, password and authSource) for the life of the process, so its
#: threads only ever grew (D447). It is bounded: beyond the limit, a client no
#: one holds a lease on and no one has asked for in the idle window leaves the
#: cache. One that was only ever leased is closed at once (or on its last
#: release); one handed out by :func:`_mongo_client` is not closed, since a
#: caller may still be iterating its cursor: it ends (with its threads) when
#: the last reference to it goes. Long readers use :func:`mongo_client_lease`.
_CACHE_MAX_DEFAULT = 32
_CACHE_IDLE_DEFAULT = 900.0

logger = logging.getLogger(__name__)


def guarded_mongo_client(conn_str: str, *, workspace_id: str = "", **options: Any) -> Any:
    """Build a MongoClient only after the URI's hosts pass the egress policy.

    Every connector-facing Mongo dial (transfer, introspect, precount, undo,
    probes) goes through here so a user URI cannot reach a private, loopback
    or metadata address. ``mongodb+srv`` names resolve again at dial time
    under ``pinned_egress``.
    """
    from pymongo import MongoClient

    from services.egress_guard import assert_connector_dial_allowed

    assert_connector_dial_allowed(
        str(conn_str or ""), workspace_id=workspace_id, point="mongo_client"
    )
    from connectors.tls_file_options import check_dial

    # tlsCAFile / tlsCertificateKeyFile: never a file on this host (follow-up review 2).
    check_dial(options, str(conn_str or ""))
    from connectors.mongodb_auth_mechanism import check_client

    # No OIDC ENVIRONMENT / MONGODB-AWS / GSSAPI: the host's identity (follow-up review 3).
    check_client(conn_str, options)
    return MongoClient(conn_str, **options)


def _new_mongo_client(conn_str: str) -> Any:
    """Build a fresh, *uncached* MongoClient.

    CDC change-stream consumers own their client lifecycle (they call
    ``close()`` on job end / lease release). They must NOT share the process
    pool, or a single stream shutdown would kill every concurrent bulk reader
    and writer on the same URI. Bulk paths use :func:`_mongo_client` (pooled);
    streaming paths use this.
    """
    return guarded_mongo_client(
        conn_str,
        serverSelectionTimeoutMS=10000,
        socketTimeoutMS=120000,
        connectTimeoutMS=10000,
        maxPoolSize=10,
    )


def _client_is_closed(client: Any) -> bool:
    """Best-effort detection that a MongoClient has been closed.

    PyMongo exposes no public ``closed`` flag, but a closed client raises
    ``InvalidOperation`` on every operation. ``_topology._closed`` flips to
    ``True`` on ``close()`` and is stable across 4.x — use it defensively so a
    poisoned cache entry is rebuilt rather than handed back dead.
    """
    topology = getattr(client, "_topology", None)
    if topology is None:
        return False
    return bool(getattr(topology, "_closed", False))


def _cached_client(conn_str: str, *, lease: bool) -> Any:
    with _cache_lock:
        cached = _mongo_client_cache.get(conn_str)
        if cached is not None and not _client_is_closed(cached):
            _mongo_client_used[conn_str] = time.monotonic()
            _mark_locked(cached, lease=lease)
            return cached
        if cached is not None:
            _forget_locked(conn_str)
    client = _new_mongo_client(conn_str)
    with _cache_lock:
        raced = _mongo_client_cache.get(conn_str)
        if raced is not None and not _client_is_closed(raced):
            # Another thread built one first: keep that one, close ours.
            spare, client = client, raced
        else:
            spare = None
            _mongo_client_cache[conn_str] = client
        _mongo_client_used[conn_str] = time.monotonic()
        _mark_locked(client, lease=lease)
        dropped = _evict_idle_locked(keep=conn_str)
    for old in ([spare] if spare is not None else []) + dropped:
        _close_quietly(old)
    return client


def _mongo_client(conn_str: str) -> Any:
    """Return a cached, live MongoClient for ``conn_str``.

    Self-healing: if the cached client was closed by another code path, evict
    and rebuild it so callers never receive a ``Cannot use MongoClient after
    close`` client. This makes the shared pool robust even when a sibling job
    (e.g. a CDC stream on an older build) closes a client it did not own.

    The cache never closes a client handed out here (the caller may iterate
    it for as long as it likes); a reader that holds one for long should use
    :func:`mongo_client_lease`, which lets the cache close it when done.
    """
    return _cached_client(conn_str, lease=False)


def lease_mongo_client(conn_str: str) -> Any:
    """The cached client for ``conn_str``, held until :func:`release_mongo_client`."""
    return _cached_client(conn_str, lease=True)


def hold_mongo_client(client: Any) -> Any:
    """Lease a client already in hand (from :func:`_mongo_client`) for a long step.

    The cache does not drop it while held; release with :func:`release_mongo_client`.
    """
    with _cache_lock:
        _mark_locked(client, lease=True)
    return client


def release_mongo_client(client: Any) -> None:
    """End one lease; a client the cache already dropped closes on its last."""
    with _cache_lock:
        state = _state_locked(client)
        state["leases"] = max(0, state["leases"] - 1)
        if state["leases"] or not state["retired"]:
            return
        state["retired"] = False
    _close_quietly(client)


@contextmanager
def mongo_client_lease(conn_str: str) -> Iterator[Any]:
    """``with mongo_client_lease(uri) as client:`` -- the cache keeps it open meanwhile."""
    client = lease_mongo_client(conn_str)
    try:
        yield client
    finally:
        release_mongo_client(client)


def _state_locked(client: Any) -> dict[str, Any]:
    """``client``'s cache state, kept on the client (see ``_STATE_ATTR``).

    A client that cannot carry it counts as handed out plainly: never closed
    by the cache.
    """
    try:
        state = vars(client).get(_STATE_ATTR)
    except TypeError:
        state = None
    if isinstance(state, dict):
        return state
    state = {"leases": 0, "plain": False, "retired": False}
    try:
        setattr(client, _STATE_ATTR, state)
    except (AttributeError, TypeError):
        state["plain"] = True
    return state


def client_lease_count(client: Any) -> int:
    """Leases held on ``client`` now (for tests and diagnostics)."""
    with _cache_lock:
        return int(_state_locked(client)["leases"])


def reset_client_cache_for_tests() -> None:
    """Forget every cached client without closing it (test isolation)."""
    with _cache_lock:
        _mongo_client_cache.clear()
        _mongo_client_used.clear()


def _mark_locked(client: Any, *, lease: bool) -> None:
    state = _state_locked(client)
    if lease:
        state["leases"] += 1
    else:
        state["plain"] = True


def _forget_locked(conn_str: str) -> Any:
    """Drop ``conn_str``'s entry; the client when the cache may close it now.

    Leased: closed by its last release (if never handed out plainly).
    Handed out plainly: never closed here, it ends with its last reference.
    """
    client = _mongo_client_cache.pop(conn_str, None)
    _mongo_client_used.pop(conn_str, None)
    if client is None:
        return None
    state = _state_locked(client)
    if state["leases"] > 0:
        state["retired"] = not state["plain"]
        return None
    return None if state["plain"] else client


def _cache_setting(name: str, default: float) -> float:
    from services.brand_env import getenv_brand

    raw = str(getenv_brand(name, "") or "").strip()
    try:
        value = float(raw) if raw else default
    except ValueError:
        return default
    return value if value >= 0 else default


def _evict_idle_locked(*, keep: str) -> list[Any]:
    """Drop least recently used, unleased clients past the limit that sat idle long enough.

    Returns the dropped clients that are safe to close (only ever leased).
    """
    limit = max(1, int(_cache_setting("DATAFLOW_MONGO_CLIENT_CACHE_MAX", _CACHE_MAX_DEFAULT)))
    idle = _cache_setting("DATAFLOW_MONGO_CLIENT_IDLE_SECONDS", _CACHE_IDLE_DEFAULT)
    excess = len(_mongo_client_cache) - limit
    if excess <= 0:
        return []
    now = time.monotonic()
    oldest = sorted(
        (k for k in _mongo_client_cache if k != keep),
        key=lambda k: _mongo_client_used.get(k, 0.0),
    )
    to_close: list[Any] = []
    for key in oldest:
        if excess <= 0 or now - _mongo_client_used.get(key, 0.0) < idle:
            break
        if _state_locked(_mongo_client_cache[key])["leases"] > 0:
            continue  # mid-operation: never dropped
        closable = _forget_locked(key)
        if closable is not None:
            to_close.append(closable)
        excess -= 1
    return to_close


def _close_quietly(client: Any) -> None:
    try:
        client.close()
    except Exception as exc:  # pragma: no cover — teardown must not raise
        logger.warning("Exception suppressed during mongo client close: %s", type(exc).__name__)


def close_mongo_client(conn_str: str) -> None:
    """Close and evict the pooled client for ``conn_str`` (never leave it dead).

    A client under lease is dropped now and closed by its last release.
    """
    with _cache_lock:
        client = _mongo_client_cache.pop(conn_str, None)
        _mongo_client_used.pop(conn_str, None)
        if client is not None:
            state = _state_locked(client)
            state["plain"] = False  # closed on purpose: by its last release if leased
            if state["leases"] > 0:
                state["retired"] = True
                client = None
    if client is not None:
        _close_quietly(client)


def _is_localhost(uri: str) -> bool:
    """Detect whether a URI points to localhost and should be returned as-is."""
    from connectors.url_authority import parse_url_authority

    host = parse_url_authority(uri).host.lower()
    return host in ("localhost", "127.0.0.1", "::1")


def mongodb_database_from_uri(uri: str) -> str:
    """Return the database name encoded in a MongoDB URI path, if any."""
    from connectors.url_authority import parse_url_authority

    try:
        path = parse_url_authority(uri.strip()).path.strip("/")
        if path and not path.startswith("?"):
            return path
    except Exception as exc:
        logger.warning("Exception suppressed: %s", exc, exc_info=exc)
    return ""


def explicit_mongodb_auth_source(connection_string: str = "", auth_source: str = "") -> str:
    """The auth database the user chose: the form field, else the URL's ``authSource``."""
    explicit = (auth_source or "").strip()
    if explicit:
        return explicit
    uri = (connection_string or "").strip()
    if not uri.startswith(("mongodb://", "mongodb+srv://")):
        return ""
    from connectors.url_authority import parse_url_authority

    qs = parse_qs(parse_url_authority(uri).query, keep_blank_values=True)
    return (qs.get("authSource") or qs.get("authsource") or [""])[0].strip()


#: MongoDB Atlas publishes every cluster under ``*.mongodb.net``. The cluster
#: name (``cluster0.abcde.mongodb.net``) is an SRV record, not an A record on
#: :27017 — dialling it as ``host:27017`` times out (QA r12 Mongo D6).
_ATLAS_SUFFIX = ".mongodb.net"
_DEFAULT_PORT = 27017


def _dns_srv_record_exists(name: str) -> bool:
    """True when ``name`` has an SRV record (dnspython; ``False`` without it)."""
    try:
        import dns.resolver  # type: ignore[import-not-found]
    except Exception:  # pragma: no cover - dnspython ships in requirements.txt
        return False
    try:
        answers = dns.resolver.resolve(name, "SRV", lifetime=3.0)
        return bool(list(answers))
    except Exception:
        return False


_srv_cache: dict[str, bool] = {}


def mongodb_host_has_srv_record(host: str, *, resolver: Any = None) -> bool:
    """Whether ``_mongodb._tcp.<host>`` resolves — the SRV seed list Atlas uses.

    ``resolver(name) -> bool`` is injectable for tests; the default uses
    dnspython with a 3s lifetime and caches per host for the process.
    """
    name = f"_mongodb._tcp.{host.strip().lower().rstrip('.')}"
    if resolver is not None:
        return bool(resolver(name))
    if name not in _srv_cache:
        _srv_cache[name] = _dns_srv_record_exists(name)
    return _srv_cache[name]


def _is_ip_or_local(host: str) -> bool:
    import ipaddress

    h = host.strip().strip("[]").lower()
    if h in ("localhost", "") or "." not in h:
        return True
    try:
        ipaddress.ip_address(h)
        return True
    except ValueError:
        return False


def is_atlas_host(host: str) -> bool:
    return host.strip().lower().rstrip(".").endswith(_ATLAS_SUFFIX)


def mongodb_host_wants_srv(host: str, port: int = 0, *, resolver: Any = None) -> bool:
    """Should the host/port form dial ``host`` as ``mongodb+srv://``?

    * An Atlas cluster name (``*.mongodb.net``) with no port or the form's
      default 27017 — but not an Atlas per-node name (``...-shard-00-00...``),
      which is a real host on 27017.
    * Any other DNS name given with no port whose ``_mongodb._tcp`` SRV record
      resolves.
    """
    h = (host or "").strip().lower().rstrip(".")
    if not h or "://" in h or "," in h or _is_ip_or_local(h):
        return False
    if is_atlas_host(h):
        if "-shard-" in h.split(".", 1)[0]:
            return False
        return int(port or 0) in (0, _DEFAULT_PORT)
    if int(port or 0):
        return False
    return mongodb_host_has_srv_record(h, resolver=resolver)


def mongodb_srv_hint(host: str, port: int = 0) -> str:
    """Operator copy when a host/port dial to a cluster name fails."""
    h = (host or "").strip()
    if not h or "://" in h:
        return ""
    advice = (
        "paste the cluster's mongodb+srv:// connection string (Atlas: Connect → "
        f"Drivers), e.g. mongodb+srv://<user>:<password>@{h}/, instead of host and port."
    )
    if is_atlas_host(h):
        return f"{h} is a MongoDB Atlas cluster name: {advice}"
    if not int(port or 0) and not _is_ip_or_local(h):
        return f"If {h} is a MongoDB Atlas / SRV cluster name, {advice}"
    return ""


def normalize_mongodb_connection_string(
    connection_string: str = "",
    *,
    database: str = "",
    host: str = "",
    port: int = 0,
    username: str = "",
    password: str = "",
    ssl: bool = False,
    auth_source: str = "",
    srv_resolver: Any = None,
) -> str:
    """Return a MongoDB URI that the driver can authenticate with.

    A host/port form naming an Atlas cluster (``*.mongodb.net``) or a host
    with no port that publishes an SRV record is built as ``mongodb+srv://``
    with TLS on: dialling the cluster name on :27017 timed out (QA r12 D6).

    If a connection string is provided, it is used as the base.  When a database
    is supplied and the URI does not already include a database path, the
    database is appended as the default database.  authSource is the explicit
    `auth_source` argument, else the URL's `authSource`, else `admin` — never
    the app database implicitly.  Every path (Test, list, introspect, read,
    write, change streams, COPY) builds its URI here, so they all authenticate
    against the same database (D135: Test probed admin while reads used the
    app database and failed "Authentication failed").

    When the pasted URI has no userinfo but form username/password are set,
    credentials are injected into the netloc (common for Railway/Atlas pastes
    that separate host URI from login fields).
    """
    from dataclasses import replace
    from urllib.parse import quote_plus

    from connectors.url_authority import parse_url_authority, rebuild_url

    uri = connection_string.strip()
    host = host or "localhost"
    if not uri and host.strip().lower().startswith(("mongodb://", "mongodb+srv://")):
        # D208 sibling: a URI typed into the host field names its own port;
        # ``mongodb://h:27018`` + port 27017 used to dial ``h:27018:27017``.
        uri = host.strip()
        connection_string = uri
    if not uri:
        srv = mongodb_host_wants_srv(host, port, resolver=srv_resolver)
        address = host.strip().rstrip(".") if srv else f"{host}:{port or 27017}"
        if username and password:
            netloc = f"{quote_plus(username)}:{quote_plus(password)}@{address}"
        elif username:
            netloc = f"{quote_plus(username)}@{address}"
        else:
            netloc = address
        if srv:
            # SRV implies TLS in the driver; say so explicitly so a later
            # ``ssl=false`` default can never strip it.
            uri = f"mongodb+srv://{netloc}/?tls=true"
        else:
            uri = f"mongodb://{netloc}/"
            if is_atlas_host(host):
                # Atlas per-node hosts accept TLS connections only.
                ssl = True

    if not uri.startswith(("mongodb://", "mongodb+srv://")):
        return uri

    authority = parse_url_authority(uri)
    qs = parse_qs(authority.query, keep_blank_values=True)

    # If the user pasted a connection string pointing to localhost but also
    # filled host/port, prefer the explicit form fields.
    if (
        connection_string.strip()
        and _is_localhost(uri)
        and host
        and (username or password)
        and uri != host.strip()
    ):
        return normalize_mongodb_connection_string(
            "", database=database, host=host, port=port, username=username, password=password,
            ssl=ssl, auth_source=auth_source, srv_resolver=srv_resolver,
        )

    user = username or authority.user
    secret = password or authority.password
    path = authority.path
    if database:
        if not path or path == "/":
            path = f"/{database}"

    # authSource precedence: explicit argument / form field, then the URL's
    # authSource, then admin (where managed Mongo defines users).
    effective_auth_source = explicit_mongodb_auth_source(connection_string, auth_source) or "admin"
    qs.pop("authsource", None)
    qs["authSource"] = [effective_auth_source]

    if ssl and "ssl" not in qs and "tls" not in qs:
        qs["ssl"] = ["true"]

    query = urlencode({k: v[0] if v else "" for k, v in qs.items()}, doseq=False)
    return rebuild_url(replace(authority, path=path, query=query), user=user, password=secret)


def _seed_addresses(conn_str: str) -> set[tuple[str, int]]:
    """``(host, port)`` seeds of a ``mongodb://`` URI; empty for SRV or a bad URI."""
    if not str(conn_str or "").lower().startswith("mongodb://"):
        return set()
    try:
        from pymongo.uri_parser import parse_uri

        nodes = parse_uri(conn_str, validate=False)["nodelist"]
    except Exception:  # noqa: BLE001 - not classifiable, keep the driver's text
        return set()
    return {(str(host).lower(), int(port)) for host, port in nodes}


def replica_set_members_unreachable(client: Any, conn_str: str, exc: BaseException) -> str:
    """Operator copy when the seed answered but its replica-set members are out of reach.

    Through a tunnel or proxy the seed answers ``hello`` as a replica-set
    member that lists the set's own (internal) member hosts; the driver drops
    the seed, dials those members and times out on them, and its error names
    only the member's socket failure. Test read "Connection refused" for a
    seed that answered (D358). Members that are not seeds can only have come
    from the seed's answer. ``directConnection=true`` is named, never added.
    """
    from pymongo.errors import ServerSelectionTimeoutError

    if client is None or not isinstance(exc, ServerSelectionTimeoutError):
        return ""
    if "directconnection=true" in str(conn_str or "").lower():
        return ""
    seeds = _seed_addresses(conn_str)
    try:
        description = client.topology_description
        set_name = description.replica_set_name
        servers = description.server_descriptions()
    except Exception:  # noqa: BLE001 - no topology to read
        return ""
    if not seeds or not set_name:
        return ""
    members = sorted(
        address
        for address, sd in servers.items()
        if (str(address[0]).lower(), int(address[1])) not in seeds and not sd.is_server_type_known
    )
    if not members:
        return ""
    named = ", ".join(f"{host}:{port}" for host, port in members[:5])
    cause = str(servers[members[0]].error or "").split(" (configured timeouts", 1)[0]
    seed_text = ", ".join(f"{host}:{port}" for host, port in sorted(seeds))
    return (
        f"MongoDB replica set '{set_name}': the seed {seed_text} answered, but it "
        f"advertises its members as {named}, which this service cannot reach"
        + (f" ({cause})" if cause else "")
        + ". For a single node behind a tunnel or proxy, add directConnection=true to "
        "the connection string; otherwise make every member host reachable from this "
        "service (or expose each member through the tunnel)."
    )
