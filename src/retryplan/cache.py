"""Read-through front store in front of the index.

The store is keyed by the full structure key ``(family, value)`` and holds the
counter cell last read from the index.  Every slot is stamped with the index
version it was read at: once new records are folded in, the stale cell is not
served again (a lookup becomes a miss and re-reads the structure).

Residency is a strict LRU bound.  The published budget is 48 entries; the
special capacity contract is ``capacity <= 0`` behaving as one resident and
``capacity == 1`` keeping only the most recently touched key.  ``entries``
lists residents in sorted key order and reconciles each cell with the index,
so the front store and the underlying structure never disagree.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 48
HEADER = b"RBP2C1"


class Cache:
    """Bounded LRU front store of per-key counter cells."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        # The task contract: zero still permits exactly one resident; one
        # keeps only the most recently touched entry.
        self._capacity = max(1, int(capacity))
        # key=(family, value) -> (index_version, cell)
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    def _stamp(self):
        return int(getattr(self._index, "version", 0))

    def lookup(self, family, value, meter=None):
        """Return the cached cell when current, else ``None`` (and count miss)."""
        key = (family, value)
        item = self._items.get(key)
        if item is None or item[0] != self._stamp():
            bump(meter, "cache_misses")
            if item is not None:
                del self._items[key]
            return None
        bump(meter, "cache_hits")
        self._items.move_to_end(key)
        return item[1]

    def store(self, family, value, cell, meter=None):
        """Insert/replace a cell and evict LRU residents over capacity."""
        key = (family, value)
        self._items[key] = (self._stamp(), cell)
        self._items.move_to_end(key)
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, family, value):
        """Read a current cell without touching recency or meters."""
        item = self._items.get((family, value))
        if item is None or item[0] != self._stamp():
            return None
        return item[1]

    def clear(self):
        self._items.clear()

    def __len__(self):
        return len(self._items)

    def entries(self):
        """``[(family, value, cell), ...]`` in sorted key order.

        Stale slots are refreshed from the index before listing, so every
        returned cell is exactly what ``index.examine`` returns now.
        """
        stamp = self._stamp()
        out = []
        for key in sorted(self._items):
            family, value = key
            version, cell = self._items[key]
            if version != stamp:
                cell = self._index.examine(family, value)
                self._items[key] = (stamp, cell)
            out.append((family, value, cell))
        return out

    def dump(self, meter=None):
        """Deterministic bytes of the current residents in sorted order."""
        rows = [[family, value, cell] for family, value, cell in self.entries()]
        return HEADER + json.dumps(rows, ensure_ascii=False, separators=(",", ":"),
                                   sort_keys=True).encode("utf-8")
