#!/usr/bin/env python3
"""Summarize an S3 request trace. Standard library only.

usage: summarize.py TRACE [--puts FULL_TRACE]

--puts gives a longer trace to look up when each object was written, for object age at read.
"""
import argparse
import json
import re
from collections import Counter, defaultdict

MIB = 1024 * 1024


def load(path):
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


def percentile(values, p):
    """Nearest-rank percentile, so every reported number is one that was observed."""
    ordered = sorted(values)
    rank = -(-len(ordered) * p // 100)
    return ordered[max(int(rank), 1) - 1]


def spread(values, unit="", scale=1.0):
    if not values:
        return "none"
    cells = [("min", min(values))] + [(f"p{p}", percentile(values, p)) for p in (50, 90, 99)]
    cells.append(("max", max(values)))
    return "  ".join(f"{n} {v / scale:.3f}{unit}" for n, v in cells) + f"  (n={len(values)})"


def ok(row):
    return row["status"] is not None and 200 <= row["status"] < 300


def summarize(rows, puts=None):
    """Return the figures the report prints. puts: rows used to date objects."""
    rows = sorted(rows, key=lambda r: r["t"])
    good_puts = [r for r in rows if r["op"] == "PutObject" and ok(r)]
    gets = [r for r in rows if r["op"] == "GetObject" and ok(r)]
    dated = [r for r in (rows if puts is None else puts) if r["op"] == "PutObject" and ok(r)]
    written = {r["key"]: r["t"] + (r["ms"] or 0) / 1000 for r in dated}
    sizes = {r["key"]: r["object_bytes"] for r in dated}

    intervals = defaultdict(list)
    last = {}
    for r in good_puts:
        if r["client"] in last:
            intervals[r["client"]].append(r["t"] - last[r["client"]])
        last[r["client"]] = r["t"]

    ranges = []
    for r in gets:
        m = re.fullmatch(r"bytes=(\d+)-(\d+)", r["range"] or "")
        if m:
            ranges.append(int(m.group(2)) - int(m.group(1)) + 1)
    put_bytes = sum(r["object_bytes"] or 0 for r in good_puts)
    return {
        "ops": Counter(r["op"] for r in rows),
        "bytes_in": put_bytes,
        "bytes_out": sum(r["resp_bytes"] for r in gets),
        "status": Counter((r["op"], r["status"]) for r in rows if not ok(r)),
        "errors": sum(1 for r in rows if r["error"]),
        "retries": sum(1 for r in rows if (r["attempt"] or 1) > 1),
        "headers": Counter((r["op"], h) for r in rows for h in r["headers"]),
        "put_sizes": [r["object_bytes"] or 0 for r in good_puts],
        "put_intervals": dict(intervals),
        "puts_by_client": Counter(r["client"] for r in good_puts),
        "gets_by_client": Counter(r["client"] for r in gets),
        "asked": ranges,
        "returned": [r["resp_bytes"] for r in gets],
        "whole_object": sum(1 for r in gets if sizes.get(r["key"]) == r["resp_bytes"]),
        "gets_per_object": list(Counter(r["key"] for r in gets).values()),
        "ages": [r["t"] - written[r["key"]] for r in gets if r["key"] in written],
        "undated": sum(1 for r in gets if r["key"] not in written),
        # Keys named in successful delete requests; per-key failures are not parsed.
        "deleted": sum(len(r.get("deleted_keys", [])) for r in rows if ok(r))
                   + sum(1 for r in rows if r["op"] == "DeleteObject" and ok(r)),
        "requests_per_gib": len(rows) / (put_bytes / (1024 * MIB)) if put_bytes else None,
        "span": rows[-1]["t"] - rows[0]["t"] if rows else 0,
    }


def report(s):
    print("Requests by operation")
    for op, n in s["ops"].most_common():
        print(f"  {op:26} {n}")
    if not s["ops"]:
        print("  none")
        return
    print(f"  first to last request: {s['span']:.1f} s")
    print(f"Bytes written {s['bytes_in'] / MIB:.2f} MiB, bytes read {s['bytes_out'] / MIB:.2f} MiB")
    if s["requests_per_gib"]:
        print(f"Requests per GiB written: {s['requests_per_gib']:.0f}")
    print(f"Failed: {dict(s['status']) or 'none'}   connection errors: {s['errors']}   retries: {s['retries']}")
    print(f"PUT size       {spread(s['put_sizes'], ' MiB', MIB)}")
    for client, gaps in sorted(s["put_intervals"].items()):
        print(f"PUT interval   {client}: {spread(gaps, ' s')}")
    print(f"PUTs by client {dict(s['puts_by_client'])}   GETs by client {dict(s['gets_by_client'])}")
    print(f"GET asked for  {spread(s['asked'], ' MiB', MIB)}")
    print(f"GET returned   {spread(s['returned'], ' MiB', MIB)}   whole object: {s['whole_object']}")
    print(f"GETs per object read  {spread(s['gets_per_object'])}")
    print(f"Object age at read    {spread(s['ages'], ' s')}   unknown: {s['undated']}")
    print(f"Object deletes requested: {s['deleted']}")
    print("Notable headers")
    for (op, h), n in sorted(s["headers"].items()):
        print(f"  {op:16} {h:34} {n}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("trace")
    ap.add_argument("--puts")
    a = ap.parse_args()
    report(summarize(load(a.trace), load(a.puts) if a.puts else None))
