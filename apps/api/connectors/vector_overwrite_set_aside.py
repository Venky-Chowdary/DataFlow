"""All-or-nothing overwrite for Weaviate and Qdrant (D285 AC-2).

pgvector (document layout) is registered here too; PostgreSQL copies the rows
aside and empties the table in one transaction
(:mod:`connectors.pgvector_overwrite_set_aside`).

A Weaviate overwrite into an existing class wrote in place: nothing removed
the previous objects, so a run that failed half-way left the class holding
some new objects on top of changed old ones (QA: "objects before=5 after=29"),
and a run that succeeded still kept every old object the new data did not
re-key. A Qdrant overwrite deleted the live collection before the first point
was judged; a failed run left a partial new collection and the previous one
was gone.

Neither server can publish a replacement atomically with what this client
speaks: Weaviate aliases exist only from 1.32 and the writer talks plain REST
with no alias support, and a Qdrant alias can only replace a name that is
already an alias, never a user's real collection. So the previous generation
is kept aside the way :mod:`connectors.overwrite_set_aside` keeps an
Elasticsearch index: copied into a backup class / collection named
``<live>__df_bak`` before anything is removed, and

* settled as *restore* on any failure (including a failed verification after
  the writer finished): the partial replacement is removed and the backup's
  objects / points, vectors and payloads are put back under their own ids;
* settled as *discard* once the run committed.

Weaviate keeps the live class (its schema, vectorizer and module settings stay
bound to the name) and empties it; the writer loads into it, as it did before.
Readers of the class see it empty, then partly loaded, until the run ends.
Qdrant keeps its earlier overwrite rule: the live collection is dropped and the
writer creates it for this run's vectors. The backup collection is created
with the live collection's configuration and payload indexes, so a restore can
rebuild the live collection exactly; aliases that named the live collection
are moved onto the backup for the run (readers through an alias keep the
previous points, readers of the real name see it missing, then partly loaded)
and moved back on restore, or onto the new collection on discard, which also
gives the new collection the previous HNSW / optimizer / quantization settings
and payload indexes.

An append never takes a copy: each writer call is all or nothing on its own
(:mod:`connectors.weaviate_write_journal`) and the calls a run committed stay.

The copy goes through the client, so it is bounded: a destination holding more
objects than the copy limit (250,000 unless the operator sets
``DATAFLOW_VECTOR_OVERWRITE_BACKUP_MAX_OBJECTS``) is refused before anything is
changed, at Validate (``g_overwrite_governance``) and again at the clear. A
multi-tenant Weaviate class is refused the same way.

Which objects are ours, and when a backup can be trusted:

* Weaviate: the backup class is created with the reserved property
  ``_df_overwrite_record``, whose description names the run that owns it. A
  marker object with a fixed id, written after the copy, carries the record
  (live class schema, count, content digest, embedding fingerprint object).
* Qdrant: the alias ``<backup>_df_job_<job>`` names the owner as soon as the
  collection exists; the alias ``<backup>_df_ready`` marks the copy complete,
  and the live collection's fingerprint point is copied under the backup's own
  fingerprint id. The record's digest travels on the backup's fingerprint point.

A class / collection under the backup name without that ownership is the
user's: the overwrite is refused and it is left alone. One whose owning job is
still running, or whose owner cannot be confirmed finished (job store
unreadable), is refused. A backup of a run that died before it was complete
(the live object was not touched yet) is dropped. A complete one is never
settled automatically: next to the live object nothing tells a failed restore
from a failed discard, and without it the user may have removed the live
object on purpose. The overwrite is refused with what to run, as for the SQL
set-aside engines. A backup whose content no longer matches its digest is
never restored.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import uuid
from typing import Any, Iterator

from connectors.pgvector_overwrite_set_aside import _Pgvector
from connectors.table_manager import OverwriteRefused, TableDropError

logger = logging.getLogger(__name__)

VECTOR_SET_ASIDE_ENGINES = frozenset({"weaviate", "qdrant", "pgvector"})

_SUFFIX = "__df_bak"
_DEFAULT_MAX_OBJECTS = 250_000
#: Operator setting for the copy limit; named in docs and logs, never to the end user.
MAX_OBJECTS_SETTING = "DATAFLOW_VECTOR_OVERWRITE_BACKUP_MAX_OBJECTS"
_PAGE = 200
_BATCH = 100


def vector_backup_name(live: str) -> str:
    return f"{live}{_SUFFIX}"


def _live_from_backup(backup: str, fallback: str) -> str:
    if backup.endswith(_SUFFIX) and len(backup) > len(_SUFFIX):
        return backup[: -len(_SUFFIX)]
    return fallback


def backup_max_objects() -> int:
    """Largest destination an overwrite keeps aside; ``0`` refuses every occupied one."""
    from services.brand_env import getenv_brand

    raw = str(getenv_brand("VECTOR_OVERWRITE_BACKUP_MAX_OBJECTS", "") or "").strip()
    try:
        return max(0, int(raw)) if raw else _DEFAULT_MAX_OBJECTS
    except ValueError:
        return _DEFAULT_MAX_OBJECTS


def _live_names(engine: str, table: str) -> set[str]:
    names = {str(table or "")}
    if engine == "weaviate" and table:
        from connectors.weaviate_writer import _class_name

        names.add(_class_name(str(table)))
    return {n.casefold() for n in names if n}


def overwrite_emptied(endpoint: Any, db_type: str, table_name: str = "") -> bool:
    """True when this run's overwrite set ``table_name``'s objects aside and emptied it."""
    extra = getattr(endpoint, "extra", None) or {}
    engine = str(extra.get("overwrite_backup_engine") or "")
    backup = str(extra.get("overwrite_backup") or "")
    if not backup or engine != db_type or engine not in VECTOR_SET_ASIDE_ENGINES:
        return False
    if not table_name:
        return True
    if engine == "pgvector":
        from connectors.pgvector_overwrite_set_aside import pgvector_backup_name

        return backup == pgvector_backup_name(str(table_name))
    return _live_from_backup(backup, "").casefold() in _live_names(engine, str(table_name))


def overwrite_refusal_before_change(engine: str, name: str, count: int, limit: int) -> str:
    """The plain words for a destination above the copy limit (Validate and Execute)."""
    what = {"weaviate": "Weaviate class", "qdrant": "Qdrant collection"}.get(engine, "table")
    unit = "row(s)" if engine == "pgvector" else "object(s)"
    return (
        f"Overwrite of {what} {name!r} refused before anything was changed: it holds "
        f"{count:,} {unit}, and an overwrite keeps a copy of at most {limit:,} so that a "
        "failed run can put them back. Empty or delete it yourself and run again, or ask "
        "your administrator to raise the overwrite copy limit."
    )


def _refuse_too_large(engine: str, name: str, count: int, limit: int) -> OverwriteRefused:
    logger.warning("overwrite of %s refused: %d object(s) > copy limit %d (%s)",
                   name, count, limit, MAX_OBJECTS_SETTING)
    return OverwriteRefused(name, overwrite_refusal_before_change(engine, name, count, limit))


def _not_ours(kind: str, live: str, backup: str) -> OverwriteRefused:
    return OverwriteRefused(live, (
        f"Overwrite of {live!r} refused before anything was changed: a {kind} named "
        f"{backup!r} already exists and was not made by Datawrap. An overwrite keeps the "
        f"previous {kind} under that name while it runs. Rename or delete {backup!r} "
        "(after checking it holds nothing you need), then run again."
    ))


def _ambiguous(engine: str, live: str, backup: str, known: str = "") -> OverwriteRefused:
    from connectors.overwrite_set_aside import _refuse_ambiguous

    exc = _refuse_ambiguous(live, backup, engine, known)
    return OverwriteRefused(live, f"Overwrite refused before anything was changed: {exc.cause}")


def _current_job() -> tuple[Any, str]:
    from services.cancel_check import active_job_store

    bound = active_job_store()
    return (bound[0], str(bound[1] or "")) if bound else (None, "")


def _owner_state(owner: str) -> str:
    """``"gone"`` (no other run holds it), ``"running"``, or ``"unknown"`` (store unreadable)."""
    store, me = _current_job()
    if not owner or owner == me:
        return "gone"
    from services.job_idempotency import claim_still_blocks

    try:
        if store is None:
            from services.mongodb_service import get_mongodb_service

            store = get_mongodb_service()
        job = store.get_job(owner) or {}
    except Exception:  # noqa: BLE001 - unknown is treated as live
        logger.warning("overwrite lease holder %s could not be read", owner, exc_info=True)
        return "unknown"
    running = claim_still_blocks(holder_id=owner, holder_status=str(job.get("status") or ""), expired=False)
    return "running" if running else "gone"


def owner_still_running(owner: str) -> bool:
    """Whether job ``owner`` (a backup's lease holder) may be another run still writing.

    Unknown counts as running: two runs must never settle each other's backup.
    """
    return _owner_state(owner) != "gone"


def _refuse_if_leased(live: str, backup: str, owners: Any) -> None:
    """Refuse while a backup's owning job runs, or while that cannot be confirmed (F5)."""
    for owner in [o for o in owners if o]:
        state = _owner_state(owner)
        if state == "running":
            raise OverwriteRefused(live, (
                f"Overwrite of {live!r} refused before anything was changed: job {owner} is "
                f"overwriting it right now and holds its backup {backup!r}. Wait for that run "
                "to finish, then run again."))
        if state == "unknown":
            raise OverwriteRefused(live, (
                f"Overwrite of {live!r} refused before anything was changed: its backup "
                f"{backup!r} belongs to job {owner}, and the job store could not be read to "
                f"confirm whether job {owner} is still running. Retry when the job store is "
                "reachable."))


#: A complete backup whose live object is gone: never restored over a drop (F4).
_ORPHAN_HELP = {
    "weaviate": (
        "If you deleted class {table} on purpose, delete the class {backup}. To go back to "
        "the objects from before that run: create class {table} with {backup}'s schema "
        "(without the property " + "_df_overwrite_record" + "), copy every object of {backup} "
        "except the record object into it with its id and vector, then delete {backup}."
    ),
    "qdrant": (
        "If you deleted collection {table} on purpose, move the aliases that point at "
        "{backup} where you want them and delete collection {backup}. To go back to the points "
        "from before that run: create {table} with {backup}'s configuration and payload "
        "indexes, copy {backup}'s points into it, move the aliases back to {table}, then "
        "delete {backup}."
    ),
    "pgvector": (
        "If you dropped table {table} on purpose: DROP TABLE {backup}. To go back to the rows "
        "from before that run: create {table} again as it was, then follow the steps for a "
        "backup next to its table (run an overwrite to see them)."
    ),
}


def _orphaned(engine: str, live: str, backup: str) -> OverwriteRefused:
    return OverwriteRefused(live, (
        f"Overwrite of {live!r} refused before anything was changed: the backup {backup!r} "
        f"from an earlier overwrite is still present, but {live!r} itself is gone. It was "
        "not put back automatically, because it may have been removed on purpose"
        + (", or an earlier overwrite died after dropping it. " if engine == "qdrant" else ". ")
        + _ORPHAN_HELP[engine].format(table=live, backup=backup) + " Then run again."
    ))


def _dumps(value: Any) -> str:
    from services.value_serializer import json_dumps_exact_numbers

    return json_dumps_exact_numbers(value)


def _loads(resp: Any) -> Any:
    from services.value_serializer import load_http_json

    return load_http_json(resp) if getattr(resp, "content", None) else {}


def _ok(resp: Any, what: str, codes: tuple[int, ...] = (200, 201)) -> None:
    if int(resp.status_code) not in codes:
        raise RuntimeError(f"{what} failed: {resp.status_code} {str(getattr(resp, 'text', ''))[:300]}")


class _Digest:
    """Order-independent content digest: the sum of each item's SHA-256, mod 2**256."""

    def __init__(self) -> None:
        self.total, self.count = 0, 0

    def add(self, item: dict[str, Any]) -> None:
        text = json.dumps(item, sort_keys=True, separators=(",", ":"), default=str)
        self.total = (self.total + int(hashlib.sha256(text.encode()).hexdigest(), 16)) % (1 << 256)
        self.count += 1

    @property
    def hexdigest(self) -> str:
        return f"{self.count}:{self.total:064x}"


def _tampered(live: str, backup: str) -> TableDropError:
    return TableDropError(live, RuntimeError(
        f"the backup {backup} no longer matches the content recorded when it was taken; "
        "it was not restored and was left in place for inspection"))


# ------------------------------------------------------------------ Weaviate


_MARKER_PROPERTY = "_df_overwrite_record"
_FP_CLASS = "DfVectorCollections"
_OWNER_PREFIX = "dataflow overwrite backup; owner="


def _marker_id(backup: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"dataflow:overwrite-backup:{backup}"))


def _weaviate_fp_id(live: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"dataflow-vector:{live}"))


def _weaviate_item(obj: dict[str, Any]) -> dict[str, Any]:
    item = {"id": obj.get("id"), "properties": dict(obj.get("properties") or {})}
    if obj.get("vector") is not None:
        item["vector"] = obj["vector"]
    if isinstance(obj.get("vectors"), dict) and obj["vectors"]:
        item["vectors"] = obj["vectors"]
    return item


class _Weaviate:
    """Copy the class's objects aside, then empty the live class in place."""

    @staticmethod
    def _rest(cfg: dict[str, Any]) -> tuple[Any, str, dict[str, str]]:
        from services.copy_weaviate_common import _weaviate_session

        return _weaviate_session(cfg)

    @staticmethod
    def _name(table_name: str, cfg: dict[str, Any]) -> str:
        from services.copy_weaviate_common import weaviate_class

        return weaviate_class(table_name, cfg)

    def _schema(self, rest: tuple, cls: str) -> dict[str, Any] | None:
        session, base, headers = rest
        resp = session.get(f"{base}/v1/schema/{cls}", headers=headers, timeout=15)
        if resp.status_code == 404:
            return None
        _ok(resp, f"Weaviate schema read of {cls}", (200,))
        body = _loads(resp)
        return body if isinstance(body, dict) else {}

    def count(self, cfg: dict[str, Any], table_name: str) -> int | None:
        """Objects in the live class (``None``: no such class). Validate's cap check."""
        rest = self._rest(cfg)
        live = self._name(table_name, cfg)
        return None if self._schema(rest, live) is None else self._count(rest, live)

    def _count(self, rest: tuple, cls: str) -> int:
        from connectors.weaviate_writer import _weaviate_aggregate_count

        n = _weaviate_aggregate_count(*rest, cls)
        if n is None:
            raise RuntimeError(f"Weaviate object count of {cls} could not be read")
        return int(n)

    def _objects(self, rest: tuple, cls: str, include: str = "vector") -> Iterator[list[dict[str, Any]]]:
        from connectors.weaviate_writer import iter_weaviate_objects_after

        session, base, headers = rest
        yield from iter_weaviate_objects_after(
            session=session, base_url=base, headers=headers, class_name=cls,
            page_size=_PAGE, include=include,
        )

    def _digest(self, rest: tuple, cls: str, *, skip: str = "") -> str:
        digest = _Digest()
        for page in self._objects(rest, cls):
            for obj in page:
                if not (skip and str(obj.get("id")) == skip):
                    digest.add(_weaviate_item(obj))
        return digest.hexdigest

    def _copy(self, rest: tuple, src: str, dst: str, *, skip: str = "") -> tuple[int, str]:
        """Stream ``src``'s objects into ``dst``; ``(count, digest of what was read)``."""
        from services.copy_weaviate_common import _weaviate_assert_batch_ok

        session, base, headers = rest
        digest = _Digest()
        for page in self._objects(rest, src):
            batch = []
            for obj in page:
                if skip and str(obj.get("id")) == skip:
                    continue
                item = _weaviate_item(obj)
                digest.add(item)
                batch.append({"class": dst, **item})
            for i in range(0, len(batch), _BATCH):
                part = batch[i : i + _BATCH]
                resp = session.post(
                    f"{base}/v1/batch/objects", data=_dumps({"objects": part}),
                    headers=headers, timeout=60,
                )
                _ok(resp, f"Weaviate copy {src} -> {dst}")
                _weaviate_assert_batch_ok(part, resp.json() if resp.content else [])
        return digest.count, digest.hexdigest

    def _empty(self, rest: tuple, cls: str) -> None:
        """Delete every object of ``cls``; the class and its schema stay."""
        session, base, headers = rest
        body = {
            "match": {"class": cls, "where": {"path": ["id"], "operator": "Like", "valueText": "*"}},
            "output": "minimal",
        }
        for _ in range(1000):
            resp = session.delete(
                f"{base}/v1/batch/objects", data=json.dumps(body), headers=headers, timeout=120
            )
            results = (_loads(resp) or {}).get("results") if resp.status_code == 200 else None
            if not isinstance(results, dict) or not int(results.get("successful") or 0):
                break  # not served (older server) or nothing left: verify below
        left = self._count(rest, cls)
        # One object at a time, one page of ids in memory (no vectors): an
        # older server without batch delete. The first page is read again
        # after each page is deleted, so no cursor names a deleted id.
        for _ in range(left // _PAGE + 2 if left else 0):
            page = next(self._objects(rest, cls, include=""), [])
            if not page:
                break
            for obj in page:
                resp = session.delete(
                    f"{base}/v1/objects/{cls}/{obj['id']}", headers=headers, timeout=30
                )
                _ok(resp, f"Weaviate delete of an object in {cls}", (200, 204, 404))
        left = self._count(rest, cls)
        if left:
            raise RuntimeError(f"{left} object(s) are still in Weaviate class {cls} after emptying it")

    def _fingerprint(self, rest: tuple, live: str) -> dict[str, Any] | None:
        session, base, headers = rest
        resp = session.get(
            f"{base}/v1/objects/{_FP_CLASS}/{_weaviate_fp_id(live)}", headers=headers, timeout=15
        )
        if resp.status_code == 404:
            return None
        _ok(resp, f"Weaviate fingerprint read of {live}", (200,))
        return dict((_loads(resp) or {}).get("properties") or {})

    def _put_fingerprint(self, rest: tuple, live: str, props: dict[str, Any] | None) -> None:
        session, base, headers = rest
        oid = _weaviate_fp_id(live)
        resp = session.delete(f"{base}/v1/objects/{_FP_CLASS}/{oid}", headers=headers, timeout=15)
        _ok(resp, f"Weaviate fingerprint reset of {live}", (200, 204, 404))
        if props is None:
            return
        resp = session.post(
            f"{base}/v1/objects",
            data=_dumps({"class": _FP_CLASS, "id": oid, "properties": props}),
            headers=headers, timeout=30,
        )
        _ok(resp, f"Weaviate fingerprint restore of {live}")

    @staticmethod
    def _owner(backup_schema: dict[str, Any]) -> str | None:
        """The owning job of a backup class, ``""`` when unnamed; ``None``: not ours."""
        for prop in backup_schema.get("properties") or []:
            if isinstance(prop, dict) and prop.get("name") == _MARKER_PROPERTY:
                text = str(prop.get("description") or "")
                return text[len(_OWNER_PREFIX):] if text.startswith(_OWNER_PREFIX) else ""
        return None

    def _record(self, rest: tuple, backup: str) -> dict[str, Any] | None:
        session, base, headers = rest
        resp = session.get(
            f"{base}/v1/objects/{backup}/{_marker_id(backup)}", headers=headers, timeout=15
        )
        if resp.status_code == 404:
            return None
        _ok(resp, f"Weaviate backup record read of {backup}", (200,))
        raw = ((_loads(resp) or {}).get("properties") or {}).get(_MARKER_PROPERTY)
        try:
            record = json.loads(str(raw or ""))
        except ValueError:
            return None
        return record if isinstance(record, dict) else None

    def _create_backup(self, rest: tuple, backup: str, live_schema: dict[str, Any], owner: str) -> None:
        session, base, headers = rest
        props = [
            {k: v for k, v in p.items() if k != "moduleConfig"}
            for p in live_schema.get("properties") or [] if isinstance(p, dict)
        ]
        if any(p.get("name") == _MARKER_PROPERTY for p in props):
            raise RuntimeError(f"the class declares the reserved property {_MARKER_PROPERTY}")
        props.append({"name": _MARKER_PROPERTY, "dataType": ["text"],
                      "description": f"{_OWNER_PREFIX}{owner}"})
        doc: dict[str, Any] = {
            "class": backup,
            "description": f"Datawrap overwrite backup of {live_schema.get('class')}; do not write",
            "properties": props,
        }
        named = live_schema.get("vectorConfig")
        if isinstance(named, dict) and named:
            doc["vectorConfig"] = {
                name: {"vectorizer": {"none": {}},
                       "vectorIndexType": (spec or {}).get("vectorIndexType") or "hnsw",
                       **({"vectorIndexConfig": spec["vectorIndexConfig"]}
                          if isinstance((spec or {}).get("vectorIndexConfig"), dict) else {})}
                for name, spec in named.items()
            }
        else:
            doc["vectorizer"] = "none"
            for key in ("vectorIndexType", "vectorIndexConfig"):  # the distance travels with it
                if live_schema.get(key):
                    doc[key] = live_schema[key]
        resp = session.post(f"{base}/v1/schema", data=_dumps(doc), headers=headers, timeout=30)
        _ok(resp, f"Weaviate backup class create {backup}")

    def _drop(self, rest: tuple, cls: str) -> None:
        session, base, headers = rest
        resp = session.delete(f"{base}/v1/schema/{cls}", headers=headers, timeout=60)
        _ok(resp, f"Weaviate class delete {cls}", (200, 204, 404))

    def _settle_leftover(self, rest: tuple, live: str, backup: str, live_exists: bool) -> None:
        """A backup already under the name: refuse, or drop it when ours and incomplete."""
        found = self._schema(rest, backup)
        if found is None:
            return None
        owner = self._owner(found)
        if owner is None:
            raise _not_ours("class", live, backup)
        _refuse_if_leased(live, backup, [owner])
        if self._record(rest, backup) is None:
            # Ours and incomplete: the run died while copying, before it
            # touched the live class. The live class is the truth.
            self._drop(rest, backup)
            return
        if not live_exists:
            raise _orphaned("weaviate", live, backup)
        raise _ambiguous("weaviate", live, backup, f" (record object id {_marker_id(backup)})")

    def retire(
        self, cfg: dict[str, Any], table_name: str, schema: str | None, *, approved: bool = False,
    ) -> str | None:
        rest = self._rest(cfg)
        live = self._name(table_name, cfg)
        backup = vector_backup_name(live)
        live_schema = self._schema(rest, live)
        self._settle_leftover(rest, live, backup, live_schema is not None)
        if live_schema is None:
            return None  # create-new; the failed-batch undo drops what the run created
        if (live_schema.get("multiTenancyConfig") or {}).get("enabled"):
            raise OverwriteRefused(live, (
                f"Overwrite of {live!r} refused before anything was changed: the class is "
                "multi-tenant and its tenants cannot be kept aside for a restore."))
        count = self._count(rest, live)
        limit = backup_max_objects()
        if count > limit:
            raise _refuse_too_large("weaviate", live, count, limit)
        self._create_backup(rest, backup, live_schema, _current_job()[1])
        try:
            copied, digest = self._copy(rest, live, backup)
            if copied != count or self._count(rest, backup) != count:
                raise RuntimeError(
                    f"the backup holds {self._count(rest, backup)} of {count} object(s)")
            if self._digest(rest, backup) != digest:
                raise RuntimeError("the backup does not read back as the live class did")
            record = {"live": live, "schema": live_schema, "count": count, "digest": digest,
                      "fingerprint": self._fingerprint(rest, live)}
            session, base, headers = rest
            resp = session.post(
                f"{base}/v1/objects",
                data=_dumps({"class": backup, "id": _marker_id(backup),
                             "properties": {_MARKER_PROPERTY: _dumps(record)}}),
                headers=headers, timeout=30,
            )
            _ok(resp, f"Weaviate backup record write in {backup}")
        except Exception:
            self._drop(rest, backup)  # the live class is untouched
            raise
        try:
            self._empty(rest, live)
        except Exception:
            self.restore(cfg, live, backup, schema)
            raise
        return backup

    def restore(self, cfg: dict[str, Any], table_name: str, backup: str, schema: str | None) -> None:
        rest = self._rest(cfg)
        live = _live_from_backup(backup, self._name(table_name, cfg))
        if self._schema(rest, backup) is None:
            raise TableDropError(live, RuntimeError(f"backup class {backup} is missing"))
        record = self._record(rest, backup)
        if record is None:
            raise TableDropError(live, RuntimeError(
                f"backup class {backup} has no completion record; it was left in place"))
        if record.get("digest") and self._digest(rest, backup, skip=_marker_id(backup)) != record["digest"]:
            raise _tampered(live, backup)
        if self._schema(rest, live) is None:
            session, base, headers = rest
            resp = session.post(
                f"{base}/v1/schema", data=_dumps(record.get("schema") or {}),
                headers=headers, timeout=30,
            )
            _ok(resp, f"Weaviate class re-create {live}")
        else:
            self._empty(rest, live)
        self._copy(rest, backup, live, skip=_marker_id(backup))
        want = int(record.get("count") or 0)
        got = self._count(rest, live)
        if got != want:
            raise TableDropError(live, RuntimeError(
                f"restore put back {got} of {want} object(s); the backup {backup} was kept"))
        self._put_fingerprint(rest, live, record.get("fingerprint"))
        self._drop(rest, backup)

    def discard(self, cfg: dict[str, Any], table_name: str, backup: str, schema: str | None) -> None:
        self._drop(self._rest(cfg), backup)


# -------------------------------------------------------------------- Qdrant


_QD_FP_COLLECTION = "_df_vector_collections"


def _ready_alias(backup: str) -> str:
    return f"{backup}_df_ready"


def _owner_alias_prefix(backup: str) -> str:
    return f"{backup}_df_job_"


def _owner_alias(backup: str, owner: str) -> str:
    return _owner_alias_prefix(backup) + re.sub(r"[^A-Za-z0-9_-]", "_", owner or "unknown")


#: ``GET /collections/{name}`` config keys a create request takes back.
_QD_CREATE_KEYS = (
    ("hnsw_config", "hnsw_config"),
    ("optimizer_config", "optimizers_config"),
    ("wal_config", "wal_config"),
    ("quantization_config", "quantization_config"),
)
#: Of those, what ``PATCH /collections/{name}`` changes on an existing collection.
_QD_PATCH_KEYS = ("hnsw_config", "optimizers_config", "quantization_config")
_QD_PARAM_KEYS = (
    "vectors", "sparse_vectors", "shard_number", "replication_factor",
    "write_consistency_factor", "on_disk_payload",
)


def _qdrant_item(point: dict[str, Any]) -> dict[str, Any]:
    return {k: point[k] for k in ("id", "vector", "payload") if k in point}


class _Qdrant:
    """Copy the collection (config, payload indexes, points) aside, then drop it."""

    @staticmethod
    def _rest(cfg: dict[str, Any]) -> tuple[Any, str, dict[str, str]]:
        from connectors.qdrant_writer import qdrant_rest

        return qdrant_rest(cfg)

    @staticmethod
    def _name(table_name: str) -> str:
        from services.copy_qdrant_common import qdrant_collection

        return qdrant_collection(table_name)

    def _info(self, rest: tuple, name: str) -> dict[str, Any] | None:
        session, base, headers = rest
        resp = session.get(f"{base}/collections/{name}", headers=headers, timeout=15)
        if resp.status_code == 404:
            return None
        _ok(resp, f"Qdrant collection read of {name}", (200,))
        result = (_loads(resp) or {}).get("result")
        return result if isinstance(result, dict) else {}

    def count(self, cfg: dict[str, Any], table_name: str) -> int | None:
        """Points in the live collection (``None``: no such collection). Validate's cap check."""
        rest = self._rest(cfg)
        live = self._name(table_name)
        return None if self._info(rest, live) is None else self._count(rest, live)

    def _count(self, rest: tuple, name: str) -> int:
        session, base, headers = rest
        resp = session.post(
            f"{base}/collections/{name}/points/count", data=json.dumps({"exact": True}),
            headers=headers, timeout=60,
        )
        _ok(resp, f"Qdrant count of {name}", (200,))
        return int(((_loads(resp) or {}).get("result") or {}).get("count") or 0)

    def _create_like(self, rest: tuple, name: str, info: dict[str, Any]) -> None:
        session, base, headers = rest
        config = info.get("config") if isinstance(info.get("config"), dict) else {}
        params = config.get("params") if isinstance(config.get("params"), dict) else {}
        body = {k: params[k] for k in _QD_PARAM_KEYS if params.get(k) is not None}
        if not body.get("vectors"):
            raise RuntimeError(f"Qdrant collection config has no vectors for {name}")
        for src, dst in _QD_CREATE_KEYS:
            if isinstance(config.get(src), dict) and config[src]:
                body[dst] = config[src]
        resp = session.put(f"{base}/collections/{name}", data=_dumps(body), headers=headers, timeout=60)
        _ok(resp, f"Qdrant collection create {name}")
        self._indexes(rest, name, info)

    def _indexes(self, rest: tuple, name: str, info: dict[str, Any], *, skip: Any = ()) -> None:
        session, base, headers = rest
        for field, spec in dict(info.get("payload_schema") or {}).items():
            schema = (spec or {}).get("params") or (spec or {}).get("data_type")
            if not schema or field in skip:
                continue
            resp = session.put(
                f"{base}/collections/{name}/index?wait=true",
                data=_dumps({"field_name": field, "field_schema": schema}),
                headers=headers, timeout=60,
            )
            _ok(resp, f"Qdrant payload index {field} on {name}")

    def _scroll(self, rest: tuple, src: str) -> Iterator[list[dict[str, Any]]]:
        session, base, headers = rest
        offset = None
        while True:
            body: dict[str, Any] = {"limit": _PAGE, "with_payload": True, "with_vector": True}
            if offset is not None:
                body["offset"] = offset
            resp = session.post(
                f"{base}/collections/{src}/points/scroll", data=_dumps(body),
                headers=headers, timeout=60,
            )
            _ok(resp, f"Qdrant scroll of {src}", (200,))
            result = (_loads(resp) or {}).get("result") or {}
            yield [_qdrant_item(p) for p in result.get("points") or [] if isinstance(p, dict)]
            offset = result.get("next_page_offset")
            if offset is None:
                return

    def _digest(self, rest: tuple, name: str) -> str:
        digest = _Digest()
        for page in self._scroll(rest, name):
            for point in page:
                digest.add(point)
        return digest.hexdigest

    def _copy(self, rest: tuple, src: str, dst: str) -> tuple[int, str]:
        from services.copy_qdrant_common import _qdrant_assert_upsert_ok

        session, base, headers = rest
        digest = _Digest()
        for points in self._scroll(rest, src):
            for point in points:
                digest.add(point)
            for i in range(0, len(points), _BATCH):
                part = points[i : i + _BATCH]
                up = session.put(
                    f"{base}/collections/{dst}/points?wait=true", data=_dumps({"points": part}),
                    headers=headers, timeout=60,
                )
                _qdrant_assert_upsert_ok(up)
        return digest.count, digest.hexdigest

    def _drop(self, rest: tuple, name: str) -> None:
        from services.vector_fingerprint import delete_qdrant_fingerprint

        session, base, headers = rest
        resp = session.delete(f"{base}/collections/{name}", headers=headers, timeout=60)
        _ok(resp, f"Qdrant collection delete {name}", (200, 404))
        delete_qdrant_fingerprint(session, base, headers, name)

    def _fingerprint_payload(self, rest: tuple, name: str) -> dict[str, Any] | None:
        from services.vector_fingerprint import _qdrant_point_id

        session, base, headers = rest
        sidecar = f"{base}/collections/{_QD_FP_COLLECTION}"
        if session.get(sidecar, headers=headers, timeout=15).status_code != 200:
            return None
        resp = session.post(
            f"{sidecar}/points", data=json.dumps({"ids": [_qdrant_point_id(name)], "with_payload": True}),
            headers=headers, timeout=30,
        )
        _ok(resp, f"Qdrant fingerprint read of {name}", (200,))
        found = [p for p in (_loads(resp) or {}).get("result") or [] if isinstance(p, dict)]
        return dict(found[0].get("payload") or {}) if found else None

    def _put_fingerprint(self, rest: tuple, name: str, payload: dict[str, Any] | None) -> None:
        from services.vector_fingerprint import (
            _qdrant_ensure_sidecar,
            _qdrant_point_id,
            delete_qdrant_fingerprint,
        )

        session, base, headers = rest
        delete_qdrant_fingerprint(session, base, headers, name)
        if not payload:
            return
        sidecar = f"{base}/collections/{_QD_FP_COLLECTION}"
        _qdrant_ensure_sidecar(session, base, headers)
        point = {"id": _qdrant_point_id(name), "vector": [0.0], "payload": payload}
        resp = session.put(f"{sidecar}/points?wait=true", data=_dumps({"points": [point]}),
                           headers=headers, timeout=30)
        _ok(resp, f"Qdrant fingerprint write of {name}")

    def _aliases(self, rest: tuple, name: str) -> list[str]:
        session, base, headers = rest
        resp = session.get(f"{base}/collections/{name}/aliases", headers=headers, timeout=15)
        if resp.status_code != 200:
            return []
        result = (_loads(resp) or {}).get("result") or {}
        return [str(a.get("alias_name")) for a in result.get("aliases") or []
                if isinstance(a, dict) and a.get("alias_name")]

    def _alias_actions(self, rest: tuple, actions: list[dict[str, Any]]) -> None:
        if not actions:
            return
        session, base, headers = rest
        resp = session.post(f"{base}/collections/aliases", data=json.dumps({"actions": actions}),
                            headers=headers, timeout=30)
        _ok(resp, "Qdrant alias update")

    def _own_aliases(self, backup: str) -> tuple[str, str]:
        return _ready_alias(backup), _owner_alias_prefix(backup)

    def _move_aliases(self, rest: tuple, src: str, dst: str, *, backup: str = "") -> None:
        """Point every alias of ``src`` (but the backup's own) at ``dst`` in one request."""
        ready, owned = self._own_aliases(backup) if backup else ("", "")
        actions: list[dict[str, Any]] = []
        for alias in self._aliases(rest, src):
            if backup and (alias == ready or alias.startswith(owned)):
                continue
            actions.append({"delete_alias": {"alias_name": alias}})
            actions.append({"create_alias": {"alias_name": alias, "collection_name": dst}})
        self._alias_actions(rest, actions)

    def _complete(self, rest: tuple, backup: str) -> bool:
        return _ready_alias(backup) in self._aliases(rest, backup)

    def _drop_backup(self, rest: tuple, backup: str) -> None:
        """Drop the backup; its own aliases go with it (Qdrant drops a collection's aliases)."""
        own = [a for a in self._aliases(rest, backup)
               if a == _ready_alias(backup) or a.startswith(_owner_alias_prefix(backup))]
        self._alias_actions(rest, [{"delete_alias": {"alias_name": a}} for a in own])
        self._drop(rest, backup)

    def _record(self, rest: tuple, backup: str) -> dict[str, Any]:
        payload = self._fingerprint_payload(rest, backup) or {}
        record = payload.get("_df_overwrite_record")
        return dict(record) if isinstance(record, dict) else {}

    def _settle_leftover(self, rest: tuple, live: str, backup: str, live_exists: bool) -> None:
        if self._info(rest, backup) is None:
            return
        aliases = self._aliases(rest, backup)
        owners = [a[len(_owner_alias_prefix(backup)):] for a in aliases
                  if a.startswith(_owner_alias_prefix(backup))]
        if not owners and _ready_alias(backup) not in aliases:
            raise _not_ours("collection", live, backup)
        _refuse_if_leased(live, backup, owners)
        if _ready_alias(backup) not in aliases:
            # Ours and incomplete: the copy never finished, so the live
            # collection was not touched (or a discard had begun). It is the truth.
            self._drop_backup(rest, backup)
            return
        if not live_exists:
            raise _orphaned("qdrant", live, backup)
        raise _ambiguous("qdrant", live, backup)

    def retire(
        self, cfg: dict[str, Any], table_name: str, schema: str | None, *, approved: bool = False
    ) -> str | None:
        rest = self._rest(cfg)
        live = self._name(table_name)
        backup = vector_backup_name(live)
        info = self._info(rest, live)
        self._settle_leftover(rest, live, backup, info is not None)
        if info is None:
            return None
        count = self._count(rest, live)
        limit = backup_max_objects()
        if count > limit:
            raise _refuse_too_large("qdrant", live, count, limit)
        try:
            self._create_like(rest, backup, info)
            self._alias_actions(rest, [{"create_alias": {
                "alias_name": _owner_alias(backup, _current_job()[1]), "collection_name": backup}}])
            copied, digest = self._copy(rest, live, backup)
            if copied != count or self._count(rest, backup) != count:
                raise RuntimeError(f"the backup holds {self._count(rest, backup)} of {count} point(s)")
            if self._digest(rest, backup) != digest:
                raise RuntimeError("the backup does not read back as the live collection did")
            fingerprint = self._fingerprint_payload(rest, live)
            self._put_fingerprint(rest, backup, {
                **(fingerprint or {}),
                "_df_overwrite_record": {"live": live, "count": count, "digest": digest,
                                         "fingerprint": fingerprint},
            })
            self._alias_actions(rest, [{"create_alias": {
                "alias_name": _ready_alias(backup), "collection_name": backup}}])
        except Exception:
            self._drop_backup(rest, backup)  # the live collection is untouched
            raise
        try:
            self._move_aliases(rest, live, backup)
            self._drop(rest, live)
        except Exception:
            self.restore(cfg, live, backup, schema)
            raise
        return backup

    def restore(self, cfg: dict[str, Any], table_name: str, backup: str, schema: str | None) -> None:
        rest = self._rest(cfg)
        live = _live_from_backup(backup, self._name(table_name))
        info = self._info(rest, backup)
        if info is None:
            raise TableDropError(live, RuntimeError(f"backup collection {backup} is missing"))
        if not self._complete(rest, backup):
            raise TableDropError(live, RuntimeError(
                f"backup collection {backup} is not marked complete; it was left in place"))
        record = self._record(rest, backup)
        if record.get("digest") and self._digest(rest, backup) != record["digest"]:
            raise _tampered(live, backup)
        if self._info(rest, live) is not None:
            self._drop(rest, live)
        self._create_like(rest, live, info)
        want = self._count(rest, backup)
        self._copy(rest, backup, live)
        got = self._count(rest, live)
        if got != want:
            raise TableDropError(live, RuntimeError(
                f"restore put back {got} of {want} point(s); the backup {backup} was kept"))
        self._put_fingerprint(rest, live, record.get("fingerprint") if record else
                              self._fingerprint_payload(rest, backup))
        self._move_aliases(rest, backup, live, backup=backup)
        self._drop_backup(rest, backup)

    def discard(self, cfg: dict[str, Any], table_name: str, backup: str, schema: str | None) -> None:
        """The run committed: the new collection takes the previous settings and aliases."""
        rest = self._rest(cfg)
        live = _live_from_backup(backup, self._name(table_name))
        kept = self._info(rest, backup)
        now = self._info(rest, live)
        if now is not None and kept is not None:
            self._carry_settings(rest, live, kept, now)
            self._move_aliases(rest, backup, live, backup=backup)
        self._drop_backup(rest, backup)

    def _carry_settings(self, rest: tuple, live: str, kept: dict[str, Any], now: dict[str, Any]) -> None:
        """M5: the operator's HNSW / optimizer / quantization settings and payload indexes."""
        session, base, headers = rest
        config = kept.get("config") if isinstance(kept.get("config"), dict) else {}
        body = {dst: config[src] for src, dst in _QD_CREATE_KEYS
                if dst in _QD_PATCH_KEYS and isinstance(config.get(src), dict) and config[src]}
        if body:
            resp = session.patch(f"{base}/collections/{live}", data=_dumps(body), headers=headers, timeout=60)
            _ok(resp, f"Qdrant collection settings of {live}")
        self._indexes(rest, live, kept, skip=set(dict(now.get("payload_schema") or {})))


VECTOR_HANDLERS: dict[str, Any] = {
    "weaviate": _Weaviate(),
    "qdrant": _Qdrant(),
    "pgvector": _Pgvector(),  # document layout: connectors.pgvector_overwrite_set_aside
}
