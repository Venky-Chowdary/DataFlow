"""Run totals of per-batch writer counts carried on the destination summary.

Each writer call reports its own batch; the stream keeps the latest batch's
summary and adds these counts across batches:

* values a millisecond carrier truncated under the ack (D148,
  :func:`services.millisecond_fit.merge_truncations`);
* the Weaviate identity census (D285): documents of this run the class did not
  hold before (added) and ones it already held (present). The row ledger
  closes an append into an occupied class with them.
"""

from __future__ import annotations

from typing import Any

from services.millisecond_fit import merge_truncations

#: Keys :mod:`connectors.weaviate_write_journal` stamps per committed call.
CENSUS_KEYS = ("vector_identities_added", "vector_identities_present")


def merge_batch_tallies(prev: Any, incoming: Any) -> dict[str, Any]:
    """The run totals after ``incoming`` (one batch's summary) lands on ``prev``."""
    prev = prev if isinstance(prev, dict) else {}
    incoming = incoming if isinstance(incoming, dict) else {}
    out = merge_truncations(prev, incoming)
    for key in CENSUS_KEYS:
        if key in prev or key in incoming:
            out[key] = int(prev.get(key) or 0) + int(incoming.get(key) or 0)
    return out
