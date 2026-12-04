"""D435 (round 78): the parked-schedule route reads in connection names, not connector UUIDs.

fd899936c added named fields (``source_connector``, ``source_table`` ...) beside
the raw route, but ``GET /schedules/approvals/open`` still answered each parked
schedule's route lines ``source`` / ``destination`` as
``"<connector-uuid>:<table>"`` — what QA read in rounds 73-78 ("22 schedules
parked with raw connector UUID routes"). The route lines now carry the words
the panel shows ("QAR72-MY · r72_up_src2"), plus one ``route`` sentence; the
ids stay in the structured fields (``source_connector.id``) and the raw
``<id>:<table>`` in ``source_ref`` / ``destination_ref`` for clients.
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


def test_route_lines_name_connections_and_tables_with_no_uuid(client):  # noqa: F811
    src, dst, sched = _route()
    _park_from_job(sched, error=DNS_FINDING, error_code="network.dns_not_found")
    item = next(i for i in _inbox(client) if i["schedule_id"] == sched.id)
    assert item["source"] == "QAR72-MY · r72_up_src2", item["source"]
    assert item["destination"] == "QAR72-ORA · R72_UP_ORA2", item["destination"]
    assert item["route"] == "QAR72-MY · r72_up_src2 → QAR72-ORA · R72_UP_ORA2", item["route"]
    for key in ("source", "destination", "route"):
        assert not _UUID.search(item[key]), (key, item[key])
    # The ids are still there for copy / API clients, off the labels.
    assert item["source_connector"]["id"] == src.id
    assert item["source_ref"] == f"{src.id}:r72_up_src2"
    assert item["destination_ref"] == f"{dst.id}:R72_UP_ORA2"


def test_a_deleted_connection_reads_as_deleted_on_the_route(client):  # noqa: F811
    from services.connector_store import delete_connector

    src, _dst, sched = _route()
    _park_from_job(sched, error=DNS_FINDING, error_code="network.dns_not_found")
    delete_connector(src.id)
    item = next(i for i in _inbox(client) if i["schedule_id"] == sched.id)
    assert item["source"] == "Connection deleted · r72_up_src2", item["source"]
    assert not _UUID.search(item["route"]), item["route"]


def test_a_renamed_connection_shows_its_current_name(client):  # noqa: F811
    from services.connector_store import update_connector

    src, _dst, sched = _route()
    _park_from_job(sched, error=DNS_FINDING, error_code="network.dns_not_found")
    update_connector(src.id, {"name": "Orders MySQL"})
    item = next(i for i in _inbox(client) if i["schedule_id"] == sched.id)
    assert item["source"] == "Orders MySQL · r72_up_src2", item["source"]
