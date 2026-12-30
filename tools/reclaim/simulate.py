#!/usr/bin/env python3
"""Simulate reclaiming space in append-only data files. Tracks sizes and times, stores no data.

Objects arrive at a steady rate and fill one file after another. Every hour, one pass deletes the
files without live objects, and copies the live objects out of files that are dead enough, the
deadest first, into files of their own.

    python3 tools/reclaim/simulate.py OUTPUT.csv            # everything
    python3 tools/reclaim/simulate.py --trial OUTPUT.csv    # one seed, without the disk sizes
    python3 tools/reclaim/simulate.py --minimums OUTPUT.csv # two minimums for a full disk
    python3 tools/reclaim/simulate.py --starts OUTPUT.csv   # every hour, or only on a full disk
    python3 tools/reclaim/simulate.py --roomy OUTPUT.csv    # the same with more room, for longer

Simplifications: a file holds only whole objects, all of them count as written when the file is
full, and the file being filled is not counted.
"""

import collections
import csv
import itertools
import multiprocessing
import random
import sys
import time

HOUR = 3600
DAY = 24 * HOUR
MIB_PER_TIB = 1024 * 1024
FILE_MIB = 1024
OBJECT_MIB = 8.5
TIB_PER_DAY = 1
DAYS, MEASURED_DAYS = 28, 7

PER_FILE = int(FILE_MIB // OBJECT_MIB)
FILE_SECONDS = DAY * PER_FILE * OBJECT_MIB / (TIB_PER_DAY * MIB_PER_TIB)

FULL = 0.75  # above this share of the disk, files are copied at a lower dead share
FULL_TRIGGER = 0.2


class DataFile:
    """How many objects a file holds, and how many of them expire at each time."""

    def __init__(self, objects):
        self.size = sum(objects.values())
        self.live = self.size
        self.expiring = sorted(objects.items(), reverse=True)  # the next one is last

    def expire(self, now):
        while self.expiring and self.expiring[-1][0] <= now:
            self.live -= self.expiring.pop()[1]

    def dead_share(self):
        return 1 - self.live / self.size


def run(
    parts,
    trigger,
    seed,
    disk_tib=None,
    full_trigger=FULL_TRIGGER,
    start_at=0,
    days=DAYS,
    measured_days=MEASURED_DAYS,
):
    """Simulate one workload. `parts` lists (share of the bytes, seconds kept). `trigger` is the
    dead share that starts a copy, or None for never. `full_trigger` replaces it on a full disk.
    A pass runs only while more than `start_at` of the disk is used. Only the last `measured_days`
    of the `days` count in the results."""
    rng = random.Random(seed)
    weights = list(itertools.accumulate(share for share, _ in parts))
    kept = [seconds for _, seconds in parts]
    disk = disk_tib * MIB_PER_TIB / OBJECT_MIB if disk_tib else None  # in objects

    files = []
    copies = collections.Counter()  # the file that copies go to, until it is full
    used = written = copied = 0
    written_files = 0
    dead_shares, live_sizes, fullness, fullest = [], [], [], 0

    def note_use(objects):
        nonlocal fullest
        if disk and measuring:
            fullest = max(fullest, objects / disk)

    for now in range(HOUR, days * DAY + 1, HOUR):
        measuring = now > (days - measured_days) * DAY
        while (written_files + 1) * FILE_SECONDS <= now:
            written_files += 1
            chosen = rng.choices(kept, cum_weights=weights, k=PER_FILE)
            full_at = written_files * FILE_SECONDS
            objects = {full_at + k: n for k, n in collections.Counter(chosen).items()}
            files.append(DataFile(objects))
            used += PER_FILE
            written += PER_FILE if measuring else 0
        note_use(used)

        for file in files:
            file.expire(now)
        live = sum(file.live for file in files)
        live += sum(count for expiry, count in copies.items() if expiry > now)
        before = 1 - live / used

        if disk and used <= start_at * disk:
            if measuring:
                dead_shares.append((before, before))
                live_sizes.append(live)
                fullness.append(used / disk)
            continue

        used -= sum(file.size for file in files if not file.live)
        files = [file for file in files if file.live]
        assert used == sum(file.size for file in files) + copies.total()

        if trigger is not None:
            lowest = min(trigger, full_trigger) if disk else trigger
            candidates = [file for file in files if file.dead_share() >= lowest]
            candidates.sort(key=DataFile.dead_share, reverse=True)
            gone = set()
            for file in candidates:
                full = disk and used > FULL * disk
                if file.dead_share() < trigger and not full:
                    break
                for expiry, count in file.expiring:
                    while count:
                        moved = min(count, PER_FILE - copies.total())
                        copies[expiry] += moved
                        count -= moved
                        if copies.total() == PER_FILE:
                            files.append(DataFile(copies))
                            copies = collections.Counter()
                used += file.live
                copied += file.live if measuring else 0
                note_use(used)  # the copy exists before the old file is deleted
                used -= file.size
                gone.add(id(file))
            files = [file for file in files if id(file) not in gone]

        if measuring:
            dead_shares.append((before, 1 - live / used))
            live_sizes.append(live)
            fullness.append(used / disk if disk else 0)

    return {
        "dead_mean": sum(map(sum, dead_shares)) / (2 * len(dead_shares)),
        "dead_max": max(map(max, dead_shares)),
        "copied_per_written": copied / written,
        "live_mean_tib": sum(live_sizes) / len(live_sizes) * OBJECT_MIB / MIB_PER_TIB,
        "full_mean": sum(fullness) / len(fullness),
        "full_max": fullest,
        "ran_out": fullest > 1,
    }


def days(*parts):
    return [(share, kept * DAY) for share, kept in parts]


WORKLOADS = {
    "W1": days((1, 1)),
    "W2": days((0.75, 1), (0.25, 7)),
    "W3": days((0.6, 1), (0.4, 7)),
    "W4": days((0.5, 1), (0.5, 7)),
    "W5": days(*((1 / 8, kept) for kept in (1 / 24, 3 / 24, 6 / 24, 12 / 24, 1, 2, 4, 7))),
}
TRIGGERS = {"never": None, "50%": 0.5, "2/3": 2 / 3, "75%": 0.75}
LIVE_SHARES = (0.5, 0.65, 0.8)  # of the disk
ROOMY_LIVE_SHARES = (0.2, 0.35)
ROOMY_DAYS = (84, 56)  # simulated and measured: a roomy disk takes days to fill and be cleaned
SEEDS = range(1, 6)


def run_named(case):
    workload, trigger, live_share, seed, minimum, start_at, *length = case
    parts = WORKLOADS[workload]
    live_tib = TIB_PER_DAY * sum(share * kept / DAY for share, kept in parts)
    disk_tib = live_tib / live_share if live_share else None
    result = run(parts, TRIGGERS[trigger], seed, disk_tib, minimum, start_at, *length)
    names = {"workload": workload, "trigger": trigger, "live_share": live_share or "", "seed": seed}
    names |= {"minimum": round(minimum, 3), "start_at": start_at}
    return names | result


def main():
    mode, output = sys.argv[1], sys.argv[-1]
    seeds = SEEDS[:1] if mode == "--trial" else SEEDS
    limited = [(w, "2/3", share, s) for w in WORKLOADS for share in LIVE_SHARES for s in seeds]
    if mode == "--minimums":
        cases = [(*c, m, 0) for c in limited if c[0] in ("W3", "W4", "W5") for m in (0.2, 1 / 3)]
    elif mode == "--starts":
        cases = [(*c, 1 / 3, at) for c in limited if c[0] in ("W3", "W4", "W5") for at in (0, 0.75)]
    elif mode == "--roomy":
        cases = [
            (w, "2/3", share, s, 1 / 3, at, *ROOMY_DAYS)
            for w in ("W3", "W4", "W5")
            for share in ROOMY_LIVE_SHARES
            for s in seeds
            for at in (0, 0.75)
        ]
    else:
        cases = [(w, t, None, s, FULL_TRIGGER, 0) for w in WORKLOADS for t in TRIGGERS for s in seeds]
        if mode != "--trial":
            cases += [(*c, FULL_TRIGGER, 0) for c in limited]
    started = time.monotonic()
    with open(output, "x", newline="") as file, multiprocessing.Pool(8) as pool:
        rows = pool.map(run_named, cases, chunksize=1)
        writer = csv.DictWriter(file, rows[0])
        writer.writeheader()
        writer.writerows(rows)
    print(f"{len(rows)} runs in {time.monotonic() - started:.0f} s, saved in {output}")


if __name__ == "__main__":
    main()
