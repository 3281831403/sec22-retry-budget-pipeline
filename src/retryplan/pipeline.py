"""End to end wiring of the crawl shard.

``Pipeline`` owns one index, one bounded front cache and one abstract meter.
Ingestion validates every wire line strictly, refuses malformed and duplicate
records and folds only accepted records into the index.  Querying validates
each request at the door, answers from the index's ranked pools through the
cache, and skips bad requests without interrupting the batch.

The snapshot is a deterministic aggregate of the folded index structure, so
it is independent of ingestion order, of how a batch is split and of the
query history.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest as ingest_module
from . import query as query_module
from . import report as report_module
from .ingest import bump

HEADER = b"RBP1P2"
DEFAULT_CAPACITY = cache_module.DEFAULT_CAPACITY


class Pipeline:
    """Model state for one crawl shard."""

    def __init__(self, capacity=DEFAULT_CAPACITY):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, capacity)
        self._meter = {}
        self._answers = []
        # Tokens already folded by this pipeline across all ingested batches.
        self._seen_tokens = set()

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    @property
    def capacity(self):
        return self._cache.capacity

    def ingest(self, lines):
        """Validate and fold one batch; return real accepted/rejected counts."""
        lines = list(lines)
        batch = ingest_module.ingest_batch(lines, self._meter, self._seen_tokens)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        rejected = len(batch["rejected"])
        accepted = len(batch["accepted"])
        bump(self._meter, "rows_seen", len(lines))
        bump(self._meter, "accepted", accepted)
        bump(self._meter, "rejected", rejected)
        bump(self._meter, "records", self._index.version)
        bump(self._meter, "duplicates", batch["reasons"].get("duplicate:token", 0))
        return {"accepted": accepted, "rejected": rejected, "reasons": batch["reasons"]}

    def query(self, specs):
        """Answer every valid spec in order; bad specs are refused and skipped."""
        specs = list(specs)
        answers = query_module.run(self._index, self._cache, specs, self._meter)
        self._answers = answers
        bump(self._meter, "requests", len(specs))
        bump(self._meter, "answered", len(answers))
        bump(self._meter, "hits", sum(len(answer.get("hits", [])) for answer in answers))
        return answers

    def cache_gaps(self):
        """Count cached cells that differ from the live index reading."""
        gaps = 0
        for family, value, cell in self._cache.entries():
            if self._index.examine(family, value) != cell:
                gaps += 1
        return gaps

    def snapshot(self):
        """Deterministic export of the folded model structure.

        The snapshot is a pure function of the accepted record state: the
        canonical index aggregate in a small length-framed envelope.  The
        transient front cache is deliberately not part of the export, so the
        bytes are identical regardless of query history, ingest order or how
        many batches delivered the lines.
        """
        index_blob = self._index.dump()
        return HEADER + len(index_blob).to_bytes(4, "big") + index_blob

    def metrics(self):
        out = dict(self._meter)
        out["entries"] = self._index.entries()
        out["keys"] = self._index.entries()
        out["index_cells"] = self._index.entries()
        out["cache_entries"] = len(self._cache.entries())
        out["cache_gaps"] = self.cache_gaps()
        out["capacity"] = self._cache.capacity
        out["version"] = self._index.version
        out["bytes"] = len(self.snapshot())
        return out

    def report(self, truth=None):
        metrics = self.metrics()
        return report_module.build(self._answers, truth, metrics)


def run(lines, specs, truth=None, capacity=DEFAULT_CAPACITY):
    """Ingest, answer and summarise one batch in one shot."""
    pipe = Pipeline(capacity)
    pipe.ingest(lines)
    answers = pipe.query(specs)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    return {
        "answers": answers,
        "report": summary,
        "snapshot": snapshot,
        "bytes": len(snapshot),
    }
