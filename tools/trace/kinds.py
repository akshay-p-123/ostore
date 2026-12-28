#!/usr/bin/env python3
"""Split an AutoMQ trace by what each object is for.

usage: kinds.py TRACE

Kinds come from key names seen in traces of AutoMQ 1.7.5, so check them again for other AutoMQ versions.
"""
import re
import sys
from collections import defaultdict

from summarize import MIB, load, ok, percentile


def kind(row):
    key = row["key"]
    if not key:
        return "(bucket)"
    if key.startswith("reservation/"):
        return "ownership"
    if key.startswith("__automq/"):
        return "startup check"
    if row["bucket"] == "automq-ops":
        return "ops"
    if re.match(r"[0-9A-F]{32}/", key):   # upper-case MD5 of the node ID
        return "log (WAL)"
    if re.match(r"[0-9a-f]{8}/", key):
        return "data"
    return "other"


def table(rows):
    """Return {(kind, op): (count, failed, sizes in bytes)}. Sizes are written bytes for writes, read bytes for GETs."""
    groups = defaultdict(list)
    for r in rows:
        groups[kind(r), r["op"]].append(r)
    out = {}
    for name, rs in groups.items():
        field = "object_bytes" if name[1] in ("PutObject", "UploadPart") else "resp_bytes"
        out[name] = (len(rs), sum(not ok(r) for r in rs), [r[field] or 0 for r in rs if ok(r)])
    return out


if __name__ == "__main__":
    for (k, op), (n, failed, sizes) in sorted(table(load(sys.argv[1])).items()):
        line = f"{k:14} {op:24} {n:6}  failed {failed}"
        if op in ("PutObject", "UploadPart", "GetObject") and sizes:
            line += (f"  total {sum(sizes) / MIB:.2f} MiB  p50 {percentile(sizes, 50) / MIB:.4f}"
                     f"  max {max(sizes) / MIB:.4f} MiB")
        print(line)
