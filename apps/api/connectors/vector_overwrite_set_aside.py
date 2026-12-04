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
Qdrant keeps its earlier overwrite rule: the live collection is dropped and the
writer creates it for this run's vectors. The backup collection is created
with the live collection's configuration and payload indexes, so a restore can
rebuild the live collection exactly; aliases that named the live collection
are moved onto the backup for the run (readers keep the previous points) and
moved back on restore, or onto the new collection on discard.

The copy goes through the client, so it is bounded: a destination holding more
than ``DATAFLOW_VECTOR_OVERWRITE_BACKUP_MAX_OBJECTS`` (default 250,000) is
refused before anything is changed, with the count and the limit in the
message. A multi-tenant Weaviate class is refused the same way.

A backup is only trusted once it is complete. Weaviate: a marker object with a
fixed id in the backup class carries the record (the live class schema and its
embedding fingerprint object). Qdrant: an alias ``<backup>_df_ready`` names the
backup, and the live collection's fingerprint point is copied under the
backup's own fingerprint id. On the next overwrite, a backup left by a run that
died is settled first: a complete one is restored (that run never committed),
an incomplete one (the crash came before the live object was touched, or after
the discard began) is dropped.

An append into an occupied Weaviate class takes the same copy without emptying
the class (:func:`keep_append_snapshot`): the writer upserts by a deterministic
id and replaces a re-sent row's chunks, so a failed append changed objects the
class already held. The copy is settled like an overwrite's.
"""

from __future__ import annotations

import json
import logging
import uuid
from typing import Any, Iterator

from connectors.pgvector_overwrite_set_aside import _Pgvector
from connectors.table_manager import TableDropError

logger = logging.getLogger(__name__)

VECTOR_SET_ASIDE_ENGINES = frozenset({"weaviate", "qdrant", "pgvector"})

_SUFFIX = "__df_bak"
_DEFAULT_MAX_OBJECTS = 250_000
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


def overwrite_emptied(endpoint: Any, db_type: str) -> bool:
    """True when this run's overwrite set the index's objects aside and emptied it."""
    extra = getattr(endpoint, "extra", None) or {}
    engine = str(extra.get("overwrite_backup_engine") or "")
    if not extra.get("overwrite_backup") or extra.get(APPEND_SNAPSHOT_KEY) == extra["overwrite_backup"]:
        return False  # an append's copy left the live index as it was
    return engine == db_type and engine in VECTOR_SET_ASIDE_ENGINES


#: ``destination.extra``: the ``overwrite_backup`` is an append's copy, not an overwrite's.
APPEND_SNAPSHOT_KEY = "vector_append_snapshot"


def keep_append_snapshot(dest_type: str, cfg: dict[str, Any], destination: Any, table_name: str) -> None:
    """D285: copy an occupied Weaviate class aside before an append writes into it.

    The writer upserts by a deterministic object id and replaces a re-sent
    row's stale chunks, so a failed append changed objects the class held
    before. The copy is settled like an overwrite's: put back on failure or
    cancel, dropped on success. Above the copy limit the append is refused
    before anything is written.
    """
    extra = dict(getattr(destination, "extra", None) or {})
    if str(dest_type or "").lower() != "weaviate" or extra.get("overwrite_backup"):
        return
    backup = VECTOR_HANDLERS["weaviate"].retire(cfg, table_name, cfg.get("schema"), empty=False)
    if backup:
        extra.update(overwrite_backup=backup, overwrite_backup_engine="weaviate")
        extra[APPEND_SNAPSHOT_KEY] = backup
        destination.extra = extra


def _refuse_too_large(
    kind: str, name: str, count: int, limit: int, *, verb: str = "overwrite"
) -> TableDropError:
    remedy = (
        "Raise that limit, or empty or delete it yourself and run again."
        if verb == "overwrite"
        else "Raise that limit, or write into a new or empty one."
    )
    return TableDropError(
        name,
        RuntimeError(
            f"{verb} refused before anything was changed: {kind} {name!r} holds "
            f"{count:,} object(s), more than the {limit:,} an {verb} copies aside so a "
            "failed run can put them back (DATAFLOW_VECTOR_OVERWRITE_BACKUP_MAX_OBJECTS). "
            + remedy
        ),
    )


def _dumps(value: Any) -> str:
    from services.value_serializer import json_dumps_exact_numbers

    return json_dumps_exact_numbers(value)


def _loads(resp: Any) -> Any:
    from services.value_serializer import load_http_json

    return load_http_json(resp) if getattr(resp, "content", None) else {}


def _ok(resp: Any, what: str, codes: tuple[int, ...] = (200, 201)) -> None:
    if int(resp.status_code) not in codes:
        raise RuntimeError(f"{what} failed: {resp.status_code} {str(getattr(resp, 'text', ''))[:300]}")


# ------------------------------------------------------------------ Weaviate


_MARKER_PROPERTY = "_df_overwrite_record"
_FP_CLASS = "DfVectorCollections"


def _marker_id(backup: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"dataflow:overwrite-backup:{backup}"))


def _weaviate_fp_id(live: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"dataflow-vector:{live}"))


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

    def _count(self, rest: tuple, cls: str) -> int:
        from connectors.weaviate_writer import _weaviate_aggregate_count

        n = _weaviate_aggregate_count(*rest, cls)
        if n is None:
            raise RuntimeError(f"Weaviate object count of {cls} could not be read")
        return int(n)

    def _objects(self, rest: tuple, cls: str) -> Iterator[list[dict[str, Any]]]:
        from connectors.weaviate_writer import iter_weaviate_objects_after

        session, base, headers = rest
        yield from iter_weaviate_objects_after(
            session=session, base_url=base, headers=headers, class_name=cls,
            page_size=_PAGE, include="vector",
        )

    def _copy(self, rest: tuple, src: str, dst: str, *, skip: str = "") -> int:
        from services.copy_weaviate_common import _weaviate_assert_batch_ok

        session, base, headers = rest
        copied = 0
        for page in self._objects(rest, src):
            batch = []
            for obj in page:
                if skip and str(obj.get("id")) == skip:
                    continue
                item: dict[str, Any] = {
                    "class": dst, "id": obj.get("id"),
                    "properties": dict(obj.get("properties") or {}),
                }
                if obj.get("vector") is not None:
                    item["vector"] = obj["vector"]
                if isinstance(obj.get("vectors"), dict) and obj["vectors"]:
                    item["vectors"] = obj["vectors"]
                batch.append(item)
            for i in range(0, len(batch), _BATCH):
                part = batch[i : i + _BATCH]
                resp = session.post(
                    f"{base}/v1/batch/objects", data=_dumps({"objects": part}),
                    headers=headers, timeout=60,
                )
                _ok(resp, f"Weaviate copy {src} -> {dst}")
                _weaviate_assert_batch_ok(part, resp.json() if resp.content else [])
                copied += len(part)
        return copied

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
        if self._count(rest, cls) == 0:
            return
        for page in list(self._objects(rest, cls)):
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

    def _create_backup(self, rest: tuple, backup: str, live_schema: dict[str, Any]) -> None:
        session, base, headers = rest
        props = [
            {k: v for k, v in p.items() if k != "moduleConfig"}
            for p in live_schema.get("properties") or [] if isinstance(p, dict)
        ]
        if any(p.get("name") == _MARKER_PROPERTY for p in props):
            raise RuntimeError(f"the class declares the reserved property {_MARKER_PROPERTY}")
        props.append({"name": _MARKER_PROPERTY, "dataType": ["text"]})
        doc: dict[str, Any] = {
            "class": backup,
            "description": f"Datawrap overwrite backup of {live_schema.get('class')}; do not write",
            "properties": props,
        }
        named = live_schema.get("vectorConfig")
        if isinstance(named, dict) and named:
            doc["vectorConfig"] = {
                name: {"vectorizer": {"none": {}},
                       "vectorIndexType": (spec or {}).get("vectorIndexType") or "hnsw"}
                for name, spec in named.items()
            }
        else:
            doc["vectorizer"] = "none"
        resp = session.post(f"{base}/v1/schema", data=_dumps(doc), headers=headers, timeout=30)
        _ok(resp, f"Weaviate backup class create {backup}")

    def _drop(self, rest: tuple, cls: str) -> None:
        session, base, headers = rest
        resp = session.delete(f"{base}/v1/schema/{cls}", headers=headers, timeout=60)
        _ok(resp, f"Weaviate class delete {cls}", (200, 204, 404))

    def _settle_leftover(self, cfg: dict[str, Any], rest: tuple, live: str, backup: str) -> None:
        if self._schema(rest, backup) is None:
            return
        if self._record(rest, backup) is None:
            # Incomplete: the run died before it touched the live class, or
            # after its discard began. The live class is the truth.
            self._drop(rest, backup)
            return
        # Complete: the run that took it never committed. Put it back first.
        self.restore(cfg, live, backup, None)

    def retire(
        self, cfg: dict[str, Any], table_name: str, schema: str | None, *,
        approved: bool = False, empty: bool = True,
    ) -> str | None:
        """Copy the class aside; ``empty=False`` (append) leaves the live class as it is."""
        verb = "overwrite" if empty else "append"
        rest = self._rest(cfg)
        live = self._name(table_name, cfg)
        backup = vector_backup_name(live)
        self._settle_leftover(cfg, rest, live, backup)
        live_schema = self._schema(rest, live)
        if live_schema is None:
            return None  # create-new: the failed-batch undo drops what the run created
        if (live_schema.get("multiTenancyConfig") or {}).get("enabled"):
            raise TableDropError(live, RuntimeError(
                f"{verb} refused before anything was changed: the class is multi-tenant "
                "and its tenants cannot be kept aside for a restore"))
        count = self._count(rest, live)
        if not count and not empty:
            return None  # an empty class: the failed-batch undo removes what the run wrote
        limit = backup_max_objects()
        if count > limit:
            raise _refuse_too_large("Weaviate class", live, count, limit, verb=verb)
        self._create_backup(rest, backup, live_schema)
        try:
            copied = self._copy(rest, live, backup)
            if copied != count or self._count(rest, backup) != count:
                raise RuntimeError(
                    f"the backup holds {self._count(rest, backup)} of {count} object(s)")
            record = {"live": live, "schema": live_schema, "count": count,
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
            if empty:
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


#: ``GET /collections/{name}`` config keys a create request takes back.
_QD_CREATE_KEYS = (
    ("hnsw_config", "hnsw_config"),
    ("optimizer_config", "optimizers_config"),
    ("wal_config", "wal_config"),
    ("quantization_config", "quantization_config"),
)
_QD_PARAM_KEYS = (
    "vectors", "sparse_vectors", "shard_number", "replication_factor",
    "write_consistency_factor", "on_disk_payload",
)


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
        for field, spec in dict(info.get("payload_schema") or {}).items():
            schema = (spec or {}).get("params") or (spec or {}).get("data_type")
            if not schema:
                continue
            resp = session.put(
                f"{base}/collections/{name}/index?wait=true",
                data=_dumps({"field_name": field, "field_schema": schema}),
                headers=headers, timeout=60,
            )
            _ok(resp, f"Qdrant payload index {field} on {name}")

    def _copy(self, rest: tuple, src: str, dst: str) -> int:
        from services.copy_qdrant_common import _qdrant_assert_upsert_ok

        session, base, headers = rest
        copied, offset = 0, None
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
            points = [
                {k: p[k] for k in ("id", "vector", "payload") if k in p}
                for p in result.get("points") or [] if isinstance(p, dict)
            ]
            for i in range(0, len(points), _BATCH):
                part = points[i : i + _BATCH]
                up = session.put(
                    f"{base}/collections/{dst}/points?wait=true", data=_dumps({"points": part}),
                    headers=headers, timeout=60,
                )
                _qdrant_assert_upsert_ok(up)
                copied += len(part)
            offset = result.get("next_page_offset")
            if offset is None:
                return copied

    def _drop(self, rest: tuple, name: str) -> None:
        from services.vector_fingerprint import delete_qdrant_fingerprint

        session, base, headers = rest
        resp = session.delete(f"{base}/collections/{name}", headers=headers, timeout=60)
        _ok(resp, f"Qdrant collection delete {name}", (200, 404))
        delete_qdrant_fingerprint(session, base, headers, name)

    def _copy_fingerprint(self, rest: tuple, src: str, dst: str) -> None:
        from services.vector_fingerprint import _qdrant_point_id, delete_qdrant_fingerprint

        session, base, headers = rest
        delete_qdrant_fingerprint(session, base, headers, dst)
        sidecar = f"{base}/collections/{_QD_FP_COLLECTION}"
        if session.get(sidecar, headers=headers, timeout=15).status_code != 200:
            return
        resp = session.post(
            f"{sidecar}/points", data=json.dumps({"ids": [_qdrant_point_id(src)], "with_payload": True}),
            headers=headers, timeout=30,
        )
        _ok(resp, f"Qdrant fingerprint read of {src}", (200,))
        found = [p for p in (_loads(resp) or {}).get("result") or [] if isinstance(p, dict)]
        if not found:
            return
        point = {"id": _qdrant_point_id(dst), "vector": [0.0], "payload": found[0].get("payload") or {}}
        resp = session.put(f"{sidecar}/points?wait=true", data=_dumps({"points": [point]}),
                           headers=headers, timeout=30)
        _ok(resp, f"Qdrant fingerprint copy {src} -> {dst}")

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

    def _move_aliases(self, rest: tuple, src: str, dst: str, *, skip: str = "") -> None:
        """Point every alias of ``src`` (but ``skip``) at ``dst`` in one request."""
        actions: list[dict[str, Any]] = []
        for alias in self._aliases(rest, src):
            if alias == skip:
                continue
            actions.append({"delete_alias": {"alias_name": alias}})
            actions.append({"create_alias": {"alias_name": alias, "collection_name": dst}})
        self._alias_actions(rest, actions)

    def _complete(self, rest: tuple, backup: str) -> bool:
        return _ready_alias(backup) in self._aliases(rest, backup)

    def _drop_backup(self, rest: tuple, backup: str) -> None:
        self._alias_actions(rest, [{"delete_alias": {"alias_name": _ready_alias(backup)}}]
                            if self._complete(rest, backup) else [])
        self._drop(rest, backup)

    def retire(
        self, cfg: dict[str, Any], table_name: str, schema: str | None, *, approved: bool = False
    ) -> str | None:
        rest = self._rest(cfg)
        live = self._name(table_name)
        backup = vector_backup_name(live)
        if self._info(rest, backup) is not None:
            if self._complete(rest, backup):
                self.restore(cfg, live, backup, schema)  # that run never committed
            else:
                self._drop(rest, backup)  # incomplete: the live collection is the truth
        info = self._info(rest, live)
        if info is None:
            return None
        count = self._count(rest, live)
        limit = backup_max_objects()
        if count > limit:
            raise _refuse_too_large("Qdrant collection", live, count, limit)
        try:
            self._create_like(rest, backup, info)
            if self._copy(rest, live, backup) != count or self._count(rest, backup) != count:
                raise RuntimeError(f"the backup holds {self._count(rest, backup)} of {count} point(s)")
            self._copy_fingerprint(rest, live, backup)
            self._alias_actions(rest, [{"create_alias": {
                "alias_name": _ready_alias(backup), "collection_name": backup}}])
        except Exception:
            self._drop(rest, backup)  # the live collection is untouched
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
        if self._info(rest, live) is not None:
            self._drop(rest, live)
        self._create_like(rest, live, info)
        want = self._count(rest, backup)
        self._copy(rest, backup, live)
        got = self._count(rest, live)
        if got != want:
            raise TableDropError(live, RuntimeError(
                f"restore put back {got} of {want} point(s); the backup {backup} was kept"))
        self._copy_fingerprint(rest, backup, live)
        self._move_aliases(rest, backup, live, skip=_ready_alias(backup))
        self._drop_backup(rest, backup)

    def discard(self, cfg: dict[str, Any], table_name: str, backup: str, schema: str | None) -> None:
        rest = self._rest(cfg)
        live = _live_from_backup(backup, self._name(table_name))
        if self._info(rest, live) is not None:
            self._move_aliases(rest, backup, live, skip=_ready_alias(backup))
        self._drop_backup(rest, backup)


VECTOR_HANDLERS: dict[str, Any] = {
    "weaviate": _Weaviate(),
    "qdrant": _Qdrant(),
    "pgvector": _Pgvector(),  # document layout: connectors.pgvector_overwrite_set_aside
}
