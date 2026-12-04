"""One Weaviate writer call is all or nothing: a pre-image journal (D285).

The writer upserts each object under a deterministic id and then deletes the
chunks a re-sent document no longer has. A call that failed half-way (a batch
the server refused under the strict policy, a dropped connection, a stale
chunk cleanup that did not verify) left the objects it had already replaced
changed and the ones it had added in place.

An append keeps D134 semantics: the calls (batches) the run committed stay,
and the route watermark advances as each one commits. Only the failing call is
undone. Before it writes, the journal records

* the ids this call will write, and
* the pre-image (properties and vectors) of every object the call can change:
  the chunks the destination already holds for the documents it re-sends,
  which the upsert overwrites or the stale cleanup removes, and the embedding
  fingerprint object.

On failure the ids that did not exist before are deleted and the pre-images
are written back under their own ids, then the documents' chunk ids are read
back and compared with the recorded ones. The cost is the size of the call's
delta, so an append needs no cap. The journal lives in memory: a process that
dies inside a call leaves that call as the base code did; the watermark never
advanced past it, so the next run re-sends those rows under the same ids.

Nothing is undone on an assumption. The journal counts as captured only once
every read above succeeded; a call whose capture failed writes nothing and is
reported as such, and its rollback is a no-op (an id the state read did not
list is deleted only when that read completed, so a failed read can never
make existing objects look new).

The same read gives the identity census the row ledger needs to close an
append into an occupied class (:func:`identity_census`): for every row the call
read, whether the class held its document before, the call added it, or
neither (unaccounted).
"""

from __future__ import annotations

import logging
from typing import Any, Iterable

logger = logging.getLogger(__name__)

_FP_CLASS = "DfVectorCollections"
_BATCH = 100

#: Writer meta / destination summary: the failing call was undone exactly.
ROLLED_BACK_KEY = "failed_batch_rolled_back"
NOT_WRITTEN_KEY = "failed_batch_not_written"
#: Destination summary: documents of this run the class did not hold before.
IDENTITIES_ADDED_KEY = "vector_identities_added"
#: Destination summary: documents of this run the class already held (replaced or unchanged).
IDENTITIES_PRESENT_KEY = "vector_identities_present"


def fingerprint_object_id(class_name: str) -> str:
    """Id of the class's embedding fingerprint object (``services.vector_fingerprint``)."""
    import uuid

    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"dataflow-vector:{class_name}"))


class JournalRollbackError(RuntimeError):
    """The failing call could not be put back exactly."""


def _sid(obj: dict[str, Any]) -> str:
    return str((obj.get("properties") or {}).get("source_id") or "")


class WeaviateWriteJournal:
    """Pre-images of what one writer call may change, and its undo."""

    def __init__(self, session: Any, base_url: str, headers: dict[str, str],
                 class_name: str, sync_cfg: dict[str, Any]) -> None:
        self.session, self.base, self.headers = session, base_url, headers
        self.cls, self.sync_cfg = class_name, sync_cfg
        self.write_ids: set[str] = set()
        self.source_ids: list[str] = []
        self.pre_chunks: dict[str, set[str]] = {}
        self.pre_images: dict[str, dict[str, Any]] = {}
        self.fingerprint: dict[str, Any] | None = None
        self.fp_id = ""
        self.held: set[str] = set()  # documents of every row read that the class held
        self.captured = False

    # ---------------------------------------------------------------- capture

    def _get(self, cls: str, oid: str) -> dict[str, Any] | None:
        resp = self.session.get(
            f"{self.base}/v1/objects/{cls}/{oid}", headers=self.headers,
            params={"include": "vector"}, timeout=30,
        )
        if resp.status_code == 404:
            return None
        if resp.status_code != 200:
            raise RuntimeError(f"Weaviate pre-image read failed: {resp.status_code}")
        from services.value_serializer import load_http_json

        body = load_http_json(resp) if getattr(resp, "content", None) else {}
        return body if isinstance(body, dict) else None

    def _chunks(self, source_ids: Iterable[str]) -> dict[str, set[str]]:
        from services.vector_sync import vector_engine_read_document_states

        states = vector_engine_read_document_states("weaviate", self.sync_cfg, self.cls, list(source_ids))
        return {str(k): {str(i) for i in (v or {}).get("chunk_ids") or ()} for k, v in states.items()}

    def capture(self, objects: list[dict[str, Any]], fingerprint_id: str,
                row_keys: Iterable[str] = ()) -> None:
        """Record what this call will write and the pre-image of what it can change.

        All or nothing: the journal is armed (``captured``) only after every
        read succeeded. ``row_keys``: the document key of every row the call
        read, sent or not, for the census.
        """
        self.captured = False
        probe = self.session.get(f"{self.base}/v1/schema/{self.cls}", headers=self.headers, timeout=15)
        if probe.status_code != 200:  # a 404 would read every document as absent
            raise RuntimeError(f"Weaviate class {self.cls} could not be read: {probe.status_code}")
        write_ids = {str(o.get("id")) for o in objects if o.get("id")}
        source_ids = sorted({_sid(o) for o in objects} - {""})
        states = self._chunks(sorted(set(source_ids) | {str(k) for k in row_keys if k}))
        pre_chunks = {k: v for k, v in states.items() if v and k in set(source_ids)}
        orphans = {str(o.get("id")) for o in objects if o.get("id") and not _sid(o)}
        pre_images: dict[str, dict[str, Any]] = {}
        for oid in sorted(set().union(*pre_chunks.values(), orphans)):
            image = self._get(self.cls, oid)
            if image is not None:
                pre_images[oid] = image
        fingerprint = self._get(_FP_CLASS, fingerprint_id) if fingerprint_id else None
        self.write_ids, self.source_ids, self.pre_chunks = write_ids, source_ids, pre_chunks
        self.pre_images, self.fp_id, self.fingerprint = pre_images, fingerprint_id, fingerprint
        self.held = {k for k, v in states.items() if v}
        self.captured = True

    def present(self) -> set[str]:
        """Documents of this call the class held before it wrote."""
        return set(self.pre_chunks)

    # --------------------------------------------------------------- rollback

    def _delete(self, cls: str, oid: str) -> None:
        resp = self.session.delete(f"{self.base}/v1/objects/{cls}/{oid}", headers=self.headers, timeout=30)
        if int(resp.status_code) not in (200, 204, 404):
            raise RuntimeError(f"Weaviate delete of {oid} failed: {resp.status_code}")

    def _put_back(self, images: list[dict[str, Any]]) -> None:
        from services.copy_weaviate_common import _weaviate_assert_batch_ok
        from services.value_serializer import json_dumps_exact_numbers

        items = []
        for image in images:
            item = {"class": image.get("class"), "id": image.get("id"),
                    "properties": dict(image.get("properties") or {})}
            if image.get("vector") is not None:
                item["vector"] = image["vector"]
            if isinstance(image.get("vectors"), dict) and image["vectors"]:
                item["vectors"] = image["vectors"]
            items.append(item)
        for i in range(0, len(items), _BATCH):
            part = items[i : i + _BATCH]
            resp = self.session.post(f"{self.base}/v1/batch/objects", data=json_dumps_exact_numbers(
                {"objects": part}), headers=self.headers, timeout=60)
            if int(resp.status_code) not in (200, 201):
                raise RuntimeError(f"Weaviate pre-image write failed: {resp.status_code}")
            _weaviate_assert_batch_ok(part, resp.json() if resp.content else [])

    def rollback(self) -> int:
        """Undo this call: remove what it added, put back what it replaced; verify.

        Returns the number of objects put back. Raises
        :class:`JournalRollbackError` when the destination does not read back
        as it was, or when the journal was never armed (nothing is assumed).
        """
        if not self.captured:
            raise JournalRollbackError("what this batch would replace was never read")
        try:
            for oid in sorted(self.write_ids - set(self.pre_images)):
                self._delete(self.cls, oid)
            self._put_back(list(self.pre_images.values()))
            if self.fp_id:
                if self.fingerprint is None:
                    self._delete(_FP_CLASS, self.fp_id)
                elif self._get(_FP_CLASS, self.fp_id) != self.fingerprint:
                    self._put_back([self.fingerprint])
            after = self._chunks(self.source_ids)
            for sid in self.source_ids:
                if set(after.get(sid) or ()) != set(self.pre_chunks.get(sid) or ()):
                    raise RuntimeError(f"document {sid!r} does not read back as it was")
            for oid in sorted(self.write_ids - set(self.pre_images)):
                if self._get(self.cls, oid) is not None:
                    raise RuntimeError(f"object {oid} this call added is still present")
        except Exception as exc:  # noqa: BLE001 - reported on the write result
            logger.error("Weaviate failed-batch rollback of %s did not verify: %s", self.cls, exc)
            raise JournalRollbackError(str(exc)) from exc
        return len(self.pre_images)


def rolled_back_result(journal: WeaviateWriteJournal | None, error: str, **fields: Any) -> dict[str, Any]:
    """``WriteResult`` fields for a failed call after its rollback was tried."""
    meta = dict(fields.pop("meta", None) or {})
    if journal is None:
        return {"rows_written": 0, "error": error, "meta": meta, **fields}
    if not journal.captured:
        # The capture runs before the call's first write: it failed, so this
        # call wrote nothing and there is nothing to undo.
        fields.update(rows_written=0, chunks_completed=0)
        meta[NOT_WRITTEN_KEY] = True
        return {
            "error": f"{error} This batch was not written: the objects it would replace could "
            "not be read first, so the class was left exactly as it was.",
            "meta": meta, **fields,
        }
    try:
        restored = journal.rollback()
    except JournalRollbackError as exc:
        return {
            "error": f"{error} The failing batch could not be rolled back ({exc}); "
            "objects it wrote or replaced may remain in the class.",
            "meta": meta, **fields,
        }
    meta.update({ROLLED_BACK_KEY: True, "rolled_back_objects_restored": restored})
    fields.update(rows_written=0, chunks_completed=0)  # nothing of this call remains
    return {"error": error, "meta": meta, **fields}


def identity_census(journal: WeaviateWriteJournal | None, unchanged: Iterable[str],
                    rejected: Iterable[str], row_keys: Iterable[str] = ()) -> dict[str, int]:
    """``{added, present}`` over every row of a committed call, rejected ones left out.

    ``added``: documents this call wrote that the class did not hold before.
    ``present``: the other rows whose document is in the class: it was there
    before (replaced, unchanged, or skipped by an earlier pass), or another
    row of this call carries the same document. A row in neither is left out,
    so the ledger reports it as unaccounted.
    """
    if journal is None:
        return {}
    held_out = {str(s) for s in rejected}
    keys = [str(k) for k in row_keys if k and str(k) not in held_out]
    held = journal.held | journal.present() | {str(s) for s in unchanged}
    written = set(journal.source_ids)
    added = (written - held) - held_out
    if not keys:  # no row keys: the documents the call sent or skipped
        keys = sorted((written | {str(s) for s in unchanged}) - held_out)
    landed = sum(1 for k in keys if k in held or k in written)
    return {IDENTITIES_ADDED_KEY: len(added), IDENTITIES_PRESENT_KEY: max(0, landed - len(added))}
