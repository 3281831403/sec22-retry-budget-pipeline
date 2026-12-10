"""Intake for raw fetch attempt lines and for planning requests.

The wire contract is the same strict reading the independent reference pass
uses (see ``tests/corpus.py::parse_reference``): every segment is validated,
case and surrounding whitespace are canonicalised, and a line whose record id
(token) was already accepted is refused as a duplicate.  Nothing malformed ever
reaches the index.

Work is counted in abstract units through the optional meter: one
``ingest_ops`` unit per raw item touched (validation is not billed per
character or segment).  Validation raises :class:`Rejected` with a stable
reason code.
"""

from __future__ import annotations

import re

GRADES = ('ok', 'soft', 'hard', 'fatal', 'blocked')
GRADE_RANK = {name: position for position, name in enumerate(GRADES)}

KEY_MAX = 16
E1_MAX = 16
NOTE_MAX = 80
TOKEN_LEN = 12
MAX_LIMIT = 5

_KEY_RE = re.compile(r"[a-z][a-z0-9_]{1,15}\Z")
_E1_RE = re.compile(r"[a-z][a-z0-9-]{1,15}\Z")
_TOKEN_RE = re.compile(r"[0-9a-f]{%d}\Z" % TOKEN_LEN)
_TS_RE = re.compile(r"[0-9]{10}\Z")
TS_MIN = 1_600_000_000
TS_MAX = 1_900_000_000

QUERY_FAMILY = "host"


class Rejected(ValueError):
    """Raised when a raw line or a request cannot be canonicalised."""


# Canonical vocabulary values are drawn from a tiny fixed set; interning them
# makes every record (and every answer hit) share one string object per value,
# which keeps the ten-thousand-row resident footprint inside its memory budget.
_INTERNED = {}


def intern_text(value):
    cached = _INTERNED.get(value)
    if cached is None:
        _INTERNED[value] = value
        return value
    return cached


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _collapse(text):
    return " ".join(str(text).split())


def _check_ts(ts_text):
    """Validate the ten-digit epoch window; return the integer stamp."""
    if not isinstance(ts_text, str) or not _TS_RE.match(ts_text.strip()):
        raise Rejected("bad:ts")
    stamp = int(ts_text.strip())
    if not TS_MIN <= stamp <= TS_MAX:
        raise Rejected("bad:ts-range")
    return stamp


def _check_key(value):
    if not isinstance(value, str):
        raise Rejected("bad:job")
    name = value.strip().lower()
    if not name or len(name) > KEY_MAX or not _KEY_RE.match(name):
        raise Rejected("bad:job")
    return name


def _check_grade(value):
    if not isinstance(value, str):
        raise Rejected("bad:outcome")
    grade = value.strip().lower()
    if grade not in GRADE_RANK:
        raise Rejected("bad:outcome")
    return grade


def _check_host(value):
    if not isinstance(value, str):
        raise Rejected("bad:host")
    host = value.strip().lower()
    if not host or len(host) > E1_MAX or not _E1_RE.match(host):
        raise Rejected("bad:host")
    return host


def _check_token(value):
    if not isinstance(value, str):
        raise Rejected("bad:token")
    token = value.strip()
    if not _TOKEN_RE.match(token):
        raise Rejected("bad:token")
    return token


def _check_note(value):
    if not isinstance(value, str):
        raise Rejected("bad:reason")
    note = _collapse(value)
    if not note or len(note) > NOTE_MAX:
        raise Rejected("bad:reason")
    return note


def normalize_record(raw, meter=None):
    """Validate one raw wire line and return its canonical record.

    Raises :class:`Rejected` with a ``bad:<field>`` code for every refusal
    reason.  The returned mapping uses the published record shape; ``id`` is
    the 12-hex token, which is also the record's deduplication key.
    """
    bump(meter, "ingest_ops")  # one unit for touching the raw line
    if not isinstance(raw, str):
        raise Rejected("bad:line")
    text = raw.strip()
    parts = text.split("|")
    if len(parts) != 6:
        raise Rejected("bad:arity")
    ts_text, key_text, grade_text, host_text, token_text, note_text = parts

    # Metering is coarse by contract: one ingest unit per raw line; the strict
    # field checks are not billed per segment or per character.
    stamp = _check_ts(ts_text)
    key = intern_text(_check_key(key_text))
    grade = intern_text(_check_grade(grade_text))
    host = intern_text(_check_host(host_text))
    token = _check_token(token_text)
    note = _check_note(note_text)

    return {
        "id": token,
        "ts": stamp,
        "job": key,
        "outcome": grade,
        "host": host,
        "token": token,
        "reason": note,
    }


def ingest_batch(lines, meter=None, seen=None):
    """Validate a whole batch once, refusing malformed and duplicate lines.

    ``seen`` is an optional cumulative set of accepted tokens (used when a
    pipeline feeds several batches into one model); the tokens accepted here
    are added to it.  Returns ``{"accepted", "rejected", "reasons"}`` where
    ``rejected`` entries carry their position and stable reason code.
    """
    if seen is None:
        seen = set()
    accepted = []
    rejected = []
    reasons = {}
    for position, raw in enumerate(lines):
        try:
            record = normalize_record(raw, meter)
        except Rejected as exc:
            code = str(exc)
            reasons[code] = reasons.get(code, 0) + 1
            rejected.append({"index": position, "reason": code})
            continue
        if record["token"] in seen:
            code = "duplicate:token"
            reasons[code] = reasons.get(code, 0) + 1
            rejected.append({"index": position, "reason": code})
            continue
        seen.add(record["token"])
        accepted.append(record)
    return {"accepted": accepted, "rejected": rejected, "reasons": reasons}


def normalize_query(raw, meter=None):
    """Validate one planning request and return its canonical spec.

    The four contract fields are mandatory and strictly typed: ``qid`` is a
    non-empty string, ``value`` is a non-empty string after strip/lower (an
    unknown value simply yields an empty pool), ``min_grade`` one of the five
    grades after strip/lower, and ``limit`` a real integer (never ``bool``) in
    ``1..MAX_LIMIT``.  Validation itself is free of abstract work units; the
    query stage meters the answering work.  ``meter`` is accepted for call-site
    symmetry with :func:`normalize_record`.
    """
    if not isinstance(raw, dict):
        raise Rejected("bad:spec")
    for name in ("qid", "value", "min_grade", "limit"):
        if name not in raw:
            raise Rejected("missing:" + name)

    qid = raw["qid"]
    if not isinstance(qid, str) or qid == "":
        raise Rejected("bad:qid")

    value = raw["value"]
    if not isinstance(value, str):
        raise Rejected("bad:value")
    value = value.strip().lower()
    if not value:
        raise Rejected("bad:value")

    grade = raw["min_grade"]
    if not isinstance(grade, str):
        raise Rejected("bad:min_grade")
    grade = grade.strip().lower()
    if grade not in GRADE_RANK:
        raise Rejected("bad:min_grade")

    limit = raw["limit"]
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise Rejected("bad:limit")
    if not 1 <= limit <= MAX_LIMIT:
        raise Rejected("bad:limit")

    return {"qid": qid, "value": value, "min_grade": grade, "limit": limit}


def query_batch(specs, meter=None):
    """Validate every request; return accepted specs and refused entries."""
    accepted = []
    rejected = []
    reasons = {}
    for position, raw in enumerate(specs):
        try:
            accepted.append(normalize_query(raw, meter))
        except Rejected as exc:
            code = str(exc)
            reasons[code] = reasons.get(code, 0) + 1
            rejected.append({"index": position, "reason": code})
    return {"accepted": accepted, "rejected": rejected, "reasons": reasons}
