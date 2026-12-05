"""D435 (round 78): the parked-schedule route reads in connection names, not connector UUIDs.

fd899936c added named fields (``source_connector``, ``source_table`` ...) beside
the raw route, but ``GET /schedules/approvals/open`` gave no route line in
words: the panel built one from ``source`` / ``destination``, the raw
``"<connector-uuid>:<table>"`` QA read in rounds 73-78 ("22 schedules parked
with raw connector UUID routes"). Each item now carries ``source_label`` /
``destination_label`` ("QAR72-MY · r72_up_src2") and one ``route`` sentence.
``source`` / ``destination`` keep their raw ``<id>:<table>`` value for API
clients (backward compatible).
"""

from __future__ import annotations

import re

from tests.test_d435_approval_inbox_names_and_remedy import (  # noqa: F401  (fixture)
    DNS_FINDING,
    _inbox,
    _park_from_job,
    _route,
    client,
)

_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I)


def test_route_labels_name_connections_and_tables_with_no_uuid(client):  # noqa: F811
    src, dst, sched = _route()
    _park_from_job(sched, error=DNS_FINDING, error_code="network.dns_not_found")
    item = next(i for i in _inbox(client) if i["schedule_id"] == sched.id)
    assert item["source_label"] == "QAR72-MY · r72_up_src2", item["source_label"]
    assert item["destination_label"] == "QAR72-ORA · R72_UP_ORA2", item["destination_label"]
    assert item["route"] == "QAR72-MY · r72_up_src2 → QAR72-ORA · R72_UP_ORA2", item["route"]
    for key in ("source_label", "destination_label", "route"):
        assert not _UUID.search(item[key]), (key, item[key])
    assert item["source_connector"]["id"] == src.id


def test_raw_route_fields_keep_their_value_for_api_clients(client):  # noqa: F811
    src, dst, sched = _route()
    _park_from_job(sched, error=DNS_FINDING, error_code="network.dns_not_found")
    item = next(i for i in _inbox(client) if i["schedule_id"] == sched.id)
    assert item["source"] == f"{src.id}:r72_up_src2"
    assert item["destination"] == f"{dst.id}:R72_UP_ORA2"
    assert "source_ref" not in item and "destination_ref" not in item


def test_a_deleted_connection_reads_as_deleted_on_the_route(client):  # noqa: F811
    from services.connector_store import delete_connector

    src, _dst, sched = _route()
    _park_from_job(sched, error=DNS_FINDING, error_code="network.dns_not_found")
    delete_connector(src.id)
    item = next(i for i in _inbox(client) if i["schedule_id"] == sched.id)
    assert item["source_label"] == "Connection deleted · r72_up_src2", item["source_label"]
    assert not _UUID.search(item["route"]), item["route"]


def test_a_renamed_connection_shows_its_current_name(client):  # noqa: F811
    from services.connector_store import update_connector

    src, _dst, sched = _route()
    _park_from_job(sched, error=DNS_FINDING, error_code="network.dns_not_found")
    update_connector(src.id, {"name": "Orders MySQL"})
    item = next(i for i in _inbox(client) if i["schedule_id"] == sched.id)
    assert item["source_label"] == "Orders MySQL · r72_up_src2", item["source_label"]


def test_an_unreadable_connector_store_says_the_name_is_unavailable(client, monkeypatch):  # noqa: F811
    """A store read that failed is not an unnamed connection."""
    _src, _dst, sched = _route()
    _park_from_job(sched, error=DNS_FINDING, error_code="network.dns_not_found")
    import services.connector_store as store

    def _down(*_a, **_k):
        raise RuntimeError("connector store unreachable")

    monkeypatch.setattr(store, "get_connector", _down)
    item = next(i for i in _inbox(client) if i["schedule_id"] == sched.id)
    assert item["source_label"] == "Connection name unavailable · r72_up_src2", item["source_label"]
    assert "Unnamed connection" not in item["route"], item["route"]
