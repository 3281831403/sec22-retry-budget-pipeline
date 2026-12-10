"""Fetch retry budget planner.

A collector files every finished fetch attempt as a wire line of the form
``ts|job|outcome|host|token|reason``.  A planning request asks for the attempts
worth another try on one host at or above an outcome floor, newest first.

The pipeline is a strict, deterministic multi-objective implementation:

* :mod:`retryplan.ingest` validates wire lines and requests with the same
  rules as the independent reference reader (ten-digit epoch window, the
  ``job``/``host`` grammars, the five grade ranks, twelve lowercase-hex
  tokens, bounded collapsed notes) and refuses malformed and duplicate-token
  records at the door.
* :mod:`retryplan.index` folds accepted records into the ``job`` /
  ``outcome`` / ``host`` families (19 cells for the shipped corpus), keeps
  per-cell counts and bounded leading ids, and serves exact ``(-ts, id)``
  ranked pools for every grade floor.
* :mod:`retryplan.cache` is a version-stamped bounded LRU front store of
  counter cells (default 48 residents; capacity 0 or 1 keeps exactly the
  most recently touched key) that never serves counts stale after new data.
* :mod:`retryplan.query` answers valid requests through that path with a
  tightly metered read-through cost and skips bad requests without
  interrupting the batch.
* :mod:`retryplan.report` builds the deterministic 23-field summary, including
  the exact-answer accuracy and an order-independent digest; it contains no
  time-derived floating value.
* :mod:`retryplan.pipeline` wires the stages together and exports a compact,
  order- and batch-independent aggregate snapshot.

Work is counted in abstract units: every stage charges one unit per item it
touches, and the meter collected by :class:`retryplan.pipeline.Pipeline`
backs the ``query_ops`` / ``index_reads`` / ``ingest_ops`` / ``index_ops``
budgets checked by ``tools/bench.py``.
"""

__version__ = "1"
