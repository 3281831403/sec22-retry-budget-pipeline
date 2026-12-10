"""Per-key counters and ranked pools for the families planners scan.

Every accepted record is filed under all three query families
(``job`` / ``outcome`` / ``host``).  The source-of-truth record is kept as a
compact tuple ``(id, ts, job, outcome, host)`` -- vocabulary strings are
interned at intake -- so ten thousand rows stay well inside the memory budget.
A cell keeps the total ``n``, the per-grade counts and a small deterministic
``top`` list of the smallest record ids.  Floor pools are exact
``(-ts, id)`` rankings built from the tuple store and memoised per key.

The snapshot is an order-independent aggregate encoding: sorted cells and
bounded leading ids only, so its size stays flat as the record count grows and
identical state always serialises to identical bytes regardless of ingest
order or batch boundaries.
"""

from __future__ import annotations

import json

from .ingest import GRADES, GRADE_RANK, bump

FAMILIES = ("job", "outcome", "host")
QUERY_FAMILY = "host"
TOP = 3
HEADER = b"RBP2I1"

# Compact record tuple positions.
ID = 0
TS = 1
JOB = 2
GRADE = 3
HOST = 4
FIELD_INDEX = {"job": JOB, "outcome": GRADE, "host": HOST}


def _canonical_cell(cell):
    """Fresh, JSON-safe reading of a cell (the shape the front store caches)."""
    return {
        "n": int(cell["n"]),
        "counts": {grade: int(cell["counts"].get(grade, 0)) for grade in GRADES},
        "top": list(cell["top"]),
    }


class Index:
    """Counters keyed by ``(family, value)`` plus ranked query pools."""

    def __init__(self):
        self._cells = {}
        # Compact canonical records in acceptance order.
        self._records = []
        # (family, value, floor) -> sorted list of record tuples; memoised for
        # the lifetime of one folded state and cleared on every add.
        self._pools = {}

    @property
    def version(self):
        """Monotonic state version: the number of accepted records folded in."""
        return len(self._records)

    # -- folding -----------------------------------------------------------
    def add(self, record, meter=None):
        compact = (
            record["id"],
            record["ts"],
            record["job"],
            record["outcome"],
            record["host"],
        )
        self._records.append(compact)
        self._pools.clear()
        # One index_ops unit per family the record is filed under.
        for family in FAMILIES:
            bump(meter, "index_ops")
            value = record[family]
            key = (family, value)
            cell = self._cells.get(key)
            if cell is None:
                cell = {
                    "n": 0,
                    "counts": {grade: 0 for grade in GRADES},
                    "top": [],
                }
                self._cells[key] = cell
            cell["n"] += 1
            grade = record["outcome"]
            cell["counts"][grade] += 1
            token = record["id"]
            top = cell["top"]
            if token not in top:
                top.append(token)
                top.sort()
                del top[TOP:]

    # -- reads -------------------------------------------------------------
    def examine(self, family, value, meter=None):
        """Return a fresh counter cell for one key (zeros when unknown)."""
        cell = self._cells.get((family, value))
        if cell is None:
            return {"n": 0, "counts": {grade: 0 for grade in GRADES}, "top": []}
        bump(meter, "index_reads")
        return _canonical_cell(cell)

    def query_pool(self, family, value, floor):
        """Exact pool for ``(family, value, grade floor)``.

        Records are ranked by ``(-ts, id)`` exactly like the independent
        reference pass.  The result is memoised; callers must not mutate it.
        """
        floor = int(floor)
        key = (family, value, floor)
        cached = self._pools.get(key)
        if cached is not None:
            return cached
        field_pos = FIELD_INDEX.get(family, HOST)
        picked = [
            record for record in self._records
            if record[field_pos] == value and GRADE_RANK[record[GRADE]] >= floor
        ]
        picked.sort(key=lambda record: (-record[TS], record[ID]))
        self._pools[key] = picked
        return picked

    def entries(self):
        """Number of distinct ``(family, value)`` cells."""
        return len(self._cells)

    def keys(self):
        return sorted(self._cells)

    # -- serialisation -----------------------------------------------------
    def dump(self, meter=None):
        """Deterministic compact aggregate snapshot of the structure."""
        rows = []
        for family, value in sorted(self._cells):
            cell = self._cells[(family, value)]
            rows.append([
                family,
                value,
                int(cell["n"]),
                [int(cell["counts"][grade]) for grade in GRADES],
                list(cell["top"]),
            ])
        payload = {
            "format": "rbp-index",
            "version": 2,
            "families": list(FAMILIES),
            "grades": list(GRADES),
            "records": len(self._records),
            "cells": rows,
        }
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"),
                          sort_keys=True).encode("utf-8")
        return HEADER + body

    @classmethod
    def load(cls, data):
        """Rebuild counter cells from :meth:`dump` bytes."""
        if not isinstance(data, (bytes, bytearray)) or not bytes(data).startswith(HEADER):
            raise ValueError("bad index header")
        payload = json.loads(bytes(data)[len(HEADER):].decode("utf-8"))
        instance = cls()
        for family, value, n, counts, top in payload.get("cells", []):
            instance._cells[(family, value)] = {
                "n": int(n),
                "counts": {grade: int(counts[i]) for i, grade in enumerate(GRADES)},
                "top": list(top),
            }
        return instance
