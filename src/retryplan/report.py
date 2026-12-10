"""Fold the last request pass into one deterministic run summary.

The schema has exactly :data:`FIELDS` entries.  Every counter is an integer,
``accuracy`` is the exact-answer share against the supplied human/reference
mapping (a ratio, never a clock reading), and ``digest`` covers the answers
in qid order so reversing the request order cannot change the summary.  There
is deliberately no wall-clock or other time-derived floating value.
"""

from __future__ import annotations

import hashlib

FIELDS = (
    # intake / state
    "accepted", "rejected", "records", "rows_seen", "duplicates",
    "index_cells", "version",
    # request pass
    "requests", "answered", "rejected_requests", "hits",
    # quality
    "accuracy",
    # abstract work meters
    "query_ops", "index_reads", "ingest_ops", "index_ops",
    # front store
    "cache_hits", "cache_misses", "cache_entries", "cache_gaps", "capacity",
    # export / identity
    "bytes", "digest",
)

COUNTERS = (
    "accepted", "rejected", "records", "rows_seen", "duplicates",
    "index_cells", "version",
    "requests", "answered", "rejected_requests", "hits",
    "query_ops", "index_reads", "ingest_ops", "index_ops",
    "cache_hits", "cache_misses", "cache_entries", "cache_gaps", "capacity",
    "bytes",
)


def score_accuracy(answers, truth):
    """Exact-match share against ``{qid: (count, (ids, ...))}`` reference."""
    if not truth:
        return 1.0 if answers else 0.0
    correct = 0
    seen = 0
    for answer in answers:
        wanted = truth.get(answer.get("qid"))
        if wanted is None:
            continue
        seen += 1
        wanted_count, wanted_ids = wanted[0], wanted[1]
        got_ids = [hit["id"] for hit in answer.get("hits", [])]
        if int(answer["count"]) == int(wanted_count) and got_ids == list(wanted_ids):
            correct += 1
    return float(correct) / float(seen) if seen else 0.0


def digest_answers(answers):
    """Order-independent sha256 over qid-sorted exact answer bodies.

    The hash is updated stream by stream so building the digest does not
    materialise a second full copy of every answer line.
    """
    digest = hashlib.sha256()
    for answer in sorted(answers, key=lambda item: str(item.get("qid"))):
        ids = ",".join(str(hit["id"]) for hit in answer.get("hits", []))
        digest.update(str(answer.get("qid")).encode("utf-8"))
        digest.update(b":")
        digest.update(str(answer.get("count")).encode("ascii"))
        digest.update(b":")
        digest.update(ids.encode("utf-8"))
        digest.update(b"\n")
    return digest.hexdigest()


def build(answers, truth=None, metrics=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    summary = {name: int(metrics.get(name, 0) or 0) for name in COUNTERS}
    summary["accuracy"] = score_accuracy(answers, truth)
    summary["digest"] = digest_answers(answers)
    # Requests/hits are derived from the answer pass when the meter did not
    # carry them (one-shot callers).
    if not metrics.get("requests"):
        summary["requests"] = len(answers)
    if not metrics.get("answered"):
        summary["answered"] = len(answers)
    if not metrics.get("hits"):
        summary["hits"] = sum(len(answer.get("hits", [])) for answer in answers)
    # Guarantee the published field order/shape even for sparse metrics.
    for name in FIELDS:
        summary.setdefault(name, 0 if name != "digest" else "")
    return {name: summary[name] for name in FIELDS}
