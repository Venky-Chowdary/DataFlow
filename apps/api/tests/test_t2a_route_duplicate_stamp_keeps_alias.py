"""The route's duplicate choice keeps the operator's own spelling.

api-tests (2/6) on PR #444: stamping the route's duplicate choice before any
write compared the destination's raw ``skip_duplicates`` with the normalized
``dedupe_skip`` and overwrote it, so the run summary and the parity evidence
said "duplicate policy (dedupe_skip)" for a route the operator set to
skip_duplicates (test_d376a_mongo_skip_duplicates_counts_live).
"""

from __future__ import annotations

from types import SimpleNamespace

from services.duplicate_policy import stamp_route_duplicate_options


def _request(dest_extra: dict, source_extra: dict | None = None, policy: str = "") -> SimpleNamespace:
    return SimpleNamespace(
        destination=SimpleNamespace(extra=dict(dest_extra)),
        source=SimpleNamespace(extra=dict(source_extra or {})),
        duplicate_policy=policy,
        allow_duplicates=False,
    )


def test_an_alias_the_destination_already_carries_is_kept() -> None:
    req = _request({"duplicate_policy": "skip_duplicates"})
    stamp_route_duplicate_options(req)
    assert req.destination.extra["duplicate_policy"] == "skip_duplicates"


def test_a_choice_only_on_the_request_still_reaches_the_destination() -> None:
    req = _request({}, policy="skip_duplicates")
    stamp_route_duplicate_options(req)
    assert req.destination.extra["duplicate_policy"] == "dedupe_skip"


def test_a_choice_only_on_the_source_still_reaches_the_destination() -> None:
    req = _request({}, source_extra={"duplicate_policy": "upsert"})
    stamp_route_duplicate_options(req)
    assert req.destination.extra["duplicate_policy"] == "upsert"
