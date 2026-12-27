#!/usr/bin/env python3
"""Check that every acknowledged record was read back. Exits 1 if any is missing.

usage: check_acks.py PRODUCER_JSONL CONSUMED_TXT
"""
import json
import sys
from collections import Counter


def acknowledged(lines):
    """Return (acknowledged values, number of failed sends) from kafka-verifiable-producer output."""
    acked, failed = [], 0
    for line in lines:
        if not line.startswith("{"):
            continue   # log output mixed in with the results
        event = json.loads(line)
        if event.get("name") == "producer_send_success":
            acked.append(event["value"])
        elif event.get("name") == "producer_send_error":
            failed += 1
    return acked, failed


def compare(acked, read):
    counts = Counter(read)
    return {
        "missing": [v for v in acked if v not in counts],
        "duplicated": sum(1 for n in counts.values() if n > 1),
        # Written, but the producer was never told. Allowed: the client cannot know.
        "unacknowledged_but_read": len(set(read) - set(acked)),
    }


if __name__ == "__main__":
    with open(sys.argv[1]) as f:
        acked, failed = acknowledged(f)
    with open(sys.argv[2]) as f:
        read = [line.strip() for line in f if line.strip()]
    result = compare(acked, read)
    print(f"acknowledged {len(acked)}  failed sends {failed}  read {len(read)}")
    print(f"MISSING {len(result['missing'])}  duplicated {result['duplicated']}  "
          f"read but never acknowledged {result['unacknowledged_but_read']}")
    if not acked:
        sys.exit("no acknowledged records: the test proved nothing")
    if result["missing"]:
        print("first missing:", result["missing"][:10])
        sys.exit(1)
