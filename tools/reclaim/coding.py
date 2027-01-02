#!/usr/bin/env python3
"""Simulate converting old data files from three copies to 6 data and 3 parity pieces.

    python3 tools/reclaim/coding.py OUTPUT.csv            # everything
    python3 tools/reclaim/coding.py --trial OUTPUT.csv    # one seed

Files fill and expire as in simulate.py, on a disk that never gets full. A file whose newest object
reaches the conversion age is rewritten without its dead objects, and the old form is deleted one
pass later. As a control, the same can be done with three copies as the new form.
"""

import collections
import csv
import heapq
import itertools
import math
import multiprocessing
import random
import sys
import time

from simulate import DAY, FILE_SECONDS, HOUR, MIB_PER_TIB, OBJECT_MIB, PER_FILE, DataFile

COPIES, CODED = 3, 1.5  # bytes on disk per byte of an object
TRIGGER = 2 / 3  # a file with this share of dead objects is copied
DAYS, MEASURED_DAYS = 28, 7


class Output:
    """Collects objects that are copied out of files, until they fill a file."""

    def __init__(self, ratio):
        self.ratio = ratio
        self.objects = collections.Counter()
        self.newest = 0


def run(parts, age, new_ratio, seed, interval=HOUR / 6):
    """`parts` lists (share of the bytes, seconds kept). Files are rewritten `age` seconds after they
    were filled, at `new_ratio` bytes on disk per byte, or never if `age` is None."""
    rng = random.Random(seed)
    weights = list(itertools.accumulate(share for share, _ in parts))
    kept = [seconds for _, seconds in parts]

    due = []  # (number of the pass, tie breaker, file)
    numbers = itertools.count()
    young, old = Output(COPIES), Output(new_ratio)
    space = live = pending = 0.0  # in objects. `pending` is deleted in the next pass
    files_written = client = written = converting = 0
    spaces, lives = [], []

    def schedule(file):
        times = [file.expiring[-1][0]] if file.expiring else []
        if age is not None and not file.converted:
            times.append(file.newest + age)
        if times:
            heapq.heappush(due, (math.ceil(min(times) / interval), next(numbers), file))

    def add_file(objects, ratio, newest, converted):
        file = DataFile(objects)
        file.ratio, file.newest, file.converted = ratio, newest, converted
        schedule(file)

    def move(file, output):
        nonlocal space
        space += file.live * output.ratio
        output.newest = max(output.newest, file.newest)
        for expiry, count in file.expiring:
            while count:
                moved = min(count, PER_FILE - output.objects.total())
                output.objects[expiry] += moved
                count -= moved
                if output.objects.total() == PER_FILE:
                    add_file(output.objects, output.ratio, output.newest, output is old)
                    output.objects = collections.Counter()
                    output.newest = file.newest if count else 0

    passes = round(DAYS * DAY / interval)
    for number in range(1, passes + 1):
        now = number * interval
        measuring = now > (DAYS - MEASURED_DAYS) * DAY
        while (files_written + 1) * FILE_SECONDS <= now:
            files_written += 1
            filled = files_written * FILE_SECONDS
            chosen = rng.choices(kept, cum_weights=weights, k=PER_FILE)
            objects = {filled + k: n for k, n in collections.Counter(chosen).items()}
            space += PER_FILE * COPIES
            live += PER_FILE
            client += PER_FILE if measuring else 0
            add_file(objects, COPIES, filled, False)
        before = space

        space -= pending
        pending = 0.0
        while due and due[0][0] <= number:
            _, _, file = heapq.heappop(due)
            was_live = file.live
            file.expire(now)
            live -= was_live - file.live
            size = file.size * file.ratio
            if not file.live:
                space -= size
            elif age is not None and not file.converted and file.newest + age <= now:
                move(file, old)
                pending += size
                converting += file.live * new_ratio if measuring else 0
            elif file.dead_share() >= TRIGGER:
                output = old if file.converted else young
                move(file, output)
                space -= size
                written += file.live * output.ratio if measuring else 0
            else:
                schedule(file)
        if measuring:
            spaces.append((before, space))
            lives.append(live)

    tib = OBJECT_MIB / MIB_PER_TIB
    return {
        "space_mean_tib": sum(map(sum, spaces)) / (2 * len(spaces)) * tib,
        "space_max_tib": max(map(max, spaces)) * tib,
        "live_mean_tib": sum(lives) / len(lives) * tib,
        "written": COPIES + (written + converting) / client,  # per byte that clients stored
        "written_converting": converting / client,
    }


WORKLOADS = {
    "W1": [(0.5, HOUR), (0.5, 3 * HOUR)],
    "W2": [(0.5, HOUR), (0.5, DAY)],
    "W3": [(1, DAY)],
    "W4": [(0.9, HOUR), (0.1, 7 * DAY)],
    "W5": [(1, 3 * DAY)],
    "W6": [(1, 7 * DAY)],
}
AGES = {"never": None, "1 h": HOUR, "6 h": 6 * HOUR, "24 h": DAY}
SEEDS = range(1, 6)


def run_named(case):
    workload, age, form, seed = case
    ratio = CODED if form == "coded" else COPIES
    names = {"workload": workload, "age": age, "form": form, "seed": seed}
    return names | run(WORKLOADS[workload], AGES[age], ratio, seed)


def main():
    seeds = SEEDS[:1] if "--trial" in sys.argv else SEEDS
    cases = [
        (workload, age, form, seed)
        for workload in WORKLOADS
        for age in AGES
        for form in (("copies",) if age == "never" else ("copies", "coded"))
        for seed in seeds
    ]
    started = time.monotonic()
    with open(sys.argv[-1], "x", newline="") as file, multiprocessing.Pool(8) as pool:
        rows = pool.map(run_named, cases, chunksize=1)
        writer = csv.DictWriter(file, rows[0])
        writer.writeheader()
        writer.writerows(rows)
    print(f"{len(rows)} runs in {time.monotonic() - started:.0f} s, saved in {sys.argv[-1]}")


if __name__ == "__main__":
    main()
