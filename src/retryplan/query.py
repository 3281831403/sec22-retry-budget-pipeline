"""Turn canonical requests into exact ranked answer lists.

Each valid request costs one ``query_ops`` unit for the assembly itself.  A
front-store miss for its ``(family, value)`` key costs one extra ``query_ops``
fetch unit and exactly one ``index_reads`` unit for the underlying structure
cell (charged inside :meth:`Index.examine`); a warm hit costs neither extra.
Because the first pass fills the store and the identical second pass is all
hits, the repeat pass is strictly cheaper.

Answers are the exact reference reading: the full qualifying pool is counted
(``count``) and only the newest ``limit`` ids are returned as hits, ranked by
``(-ts, id)``.  Malformed requests are refused at the door and never interrupt
the batch.
"""

from __future__ import annotations

from collections.abc import Mapping

from .ingest import GRADE_RANK, Rejected, bump, normalize_query
from .index import GRADE, HOST, ID, JOB, QUERY_FAMILY, TS

# Public Hit key order and the matching compact-tuple positions.
HIT_KEYS = ("id", "ts", "job", "outcome", "host")
_HIT_POSITION = {"id": ID, "ts": TS, "job": JOB, "outcome": GRADE, "host": HOST}


class Hit(Mapping):
    """Read-only Hit mapping backed by one compact record tuple.

    It supports every mapping access the contract uses (``hit["id"]``,
    ``hit.get``, ``set(hit)``, ``dict(hit)``) while costing a fraction of a
    per-hit dict, which matters at the ten-thousand-row memory budget.
    """

    __slots__ = ("_record",)

    def __init__(self, record):
        self._record = record

    def __getitem__(self, key):
        try:
            return self._record[_HIT_POSITION[key]]
        except KeyError:
            raise KeyError(key) from None

    def __iter__(self):
        return iter(HIT_KEYS)

    def __len__(self):
        return len(HIT_KEYS)

    def __repr__(self):
        return "Hit(%r)" % (dict(self),)


def _hit(record):
    # Records are compact tuples (see index.ID/TS/JOB/GRADE/HOST).
    return Hit(record)


def answer(index, cache, spec, meter=None):
    """Answer one raw or canonical request; raise :class:`Rejected` if bad."""
    canonical = normalize_query(spec, meter)
    qid = canonical["qid"]
    value = canonical["value"]
    floor = GRADE_RANK[canonical["min_grade"]]
    limit = canonical["limit"]

    # One abstract unit per request assembled.
    bump(meter, "query_ops")

    family = QUERY_FAMILY
    cached = cache.lookup(family, value, meter) if cache is not None else None
    if cached is None:
        # The read-through path touches the underlying structure once per key.
        bump(meter, "query_ops")
        stat = index.examine(family, value, meter)  # charges index_reads
        if cache is not None:
            cache.store(family, value, stat)

    pool = index.query_pool(family, value, floor)
    return {
        "qid": qid,
        "count": len(pool),
        "hits": [_hit(record) for record in pool[:limit]],
    }


def run(index, cache, specs, meter=None):
    """Answer every request in input order; bad requests are refused and skipped."""
    answers = []
    for spec in specs:
        try:
            answers.append(answer(index, cache, spec, meter))
        except Rejected:
            bump(meter, "rejected_requests")
    return answers
