"""Fetch retry budget planner

A collector files every finished fetch attempt under a job and the edge host
that served it.  A planning request asks for the attempts worth another try on
one host at or above an outcome floor, newest first.

Stages exchange plain dicts; these shapes are the published contract:

    Record = {"id": int, "ts": int, "job": str, "outcome": str,
              "host": str, "token": str, "reason": str}
    Cell   = {"n": int, "counts": {grade: int}, "by_grade": {grade: [hit, ...]}}
    Hit    = {"id": int, "ts": int, "job": str, "outcome": str, "host": str}
    Spec   = {"qid": str, "value": str, "min_grade": str, "limit": int}
    Answer = {"qid": str, "count": int, "hits": [Hit, ...]}

The grade order is ok -> soft -> hard -> fatal -> blocked, from the mildest to the strictest.  Work is
counted in abstract units: every stage charges one unit per item it touches,
and a caller supplied meter collects those charges.
"""

__version__ = "1"
