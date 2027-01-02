#!/usr/bin/env python3
"""Counts what happened to the PUTs of one run of run-stalls.sh.  usage: analyze.py RUN_DIR"""
import collections, datetime, gzip, os, re, sys

run = sys.argv[1]
def lines(name):
    path = os.path.join(run, name)
    opened = gzip.open(path + ".gz", "rb") if os.path.exists(path + ".gz") else open(path, "rb")
    return (line.decode("latin-1").rstrip("\r\n") for line in opened)

packet = re.compile(r"^(\d+\.\d+) \S+ +(?:In|Out) +IP (\S+) > (\S+): Flags")
put = re.compile(r"PUT (/\S+) HTTP/1\.1$")
answer = re.compile(r"HTTP/1\.1 (\d{3}) ")
puts, open_put = [], {}
for line in lines("requests.txt"):
    if m := packet.match(line):
        time, source, target = float(m[1]), m[2], m[3]
    elif m := put.search(line):
        p = {"at": time, "name": m[1].rsplit("/", 1)[-1], "status": None, "size": 0, "told": False}
        puts.append(p); open_put[source] = p
    elif (m := answer.search(line)) and target in open_put:
        if m[1] == "100": open_put[target]["told"] = True
        else:
            p = open_put.pop(target); p["status"] = int(m[1]); p["took"] = time - p["at"]
    elif line.lower().startswith("x-amz-decoded-content-length:") and source in open_put:
        open_put[source]["size"] = int(line.split(":")[1])

logged = re.compile(r"^\[(\S+ \S+),(\d+)\].*Error uploading ([\w-]+).*?(giving up|retrying)")
failed_calls, lost = 0, {}
for line in lines("brokers.txt"):
    if m := logged.match(line):
        failed_calls += 1
        if m[4] == "giving up":
            t = datetime.datetime.strptime(m[1], "%Y-%m-%d %H:%M:%S").replace(tzinfo=datetime.timezone.utc)
            lost[m[3]] = t.timestamp() + int(m[2]) / 1000
stalls = [(float(l.split()[0]), int(l.split()[3]) / 1000) for l in lines("server.txt") if " stall of " in l]

def row(label, chosen):
    c = collections.Counter("no answer" if p["status"] is None else p["status"] for p in chosen)
    names = {p["name"] for p in chosen}
    refused = {p["name"] for p in chosen if p["status"] == 503}
    n = len(chosen)
    print(f"{label}: {n} PUTs of {len(names)} objects; 200: {c[200]}, 503: {c[503]}"
          f" ({100 * c[503] / max(n, 1):.1f}%), no answer seen: {c['no answer']},"
          f" other: {n - c[200] - c[503] - c['no answer']}; objects with a 503: {len(refused)}"
          f" ({100 * len(refused) / max(len(names), 1):.1f}%)")
row("whole run", puts)
row("during stalls", [p for p in puts if any(s <= p["at"] < s + d for s, d in stalls)])
for s, d in stalls:
    row(f"  stall at {s:.1f}", [p for p in puts if s <= p["at"] < s + d])
    print(f"    given up within 15 s of its start: {sum(s <= t < s + 15 for t in lost.values())}")
print(f"failed calls logged: {failed_calls}; objects lost for good: {len(lost)}")
if stalls:
    ends = [s for s, _ in stalls[1:]] + [float("inf")]
    print(f"stalls with a loss: {sum(any(s <= t < e for t in lost.values()) for (s, _), e in zip(stalls, ends))} of {len(stalls)}")
    first, stored = {}, {}
    for p in puts:
        first.setdefault(p["name"], p["at"])
        if p["status"] == 200: stored[p["name"]] = p["at"] + p["took"]
    waits = sorted(stored[n] - t for n, t in first.items() if n in stored and any(s <= t < s + d for s, d in stalls))
    if waits: print(f"time until stored, for {len(waits)} objects first sent in a stall: median {waits[len(waits)//2]:.2f} s, longest {waits[-1]:.2f} s")
slow = sorted(p["took"] for p in puts if p["status"] == 200)
if slow: print(f"time of PUTs with a 200: median {slow[len(slow)//2]:.3f} s, 99% {slow[len(slow)*99//100]:.3f} s, longest {slow[-1]:.3f} s")
