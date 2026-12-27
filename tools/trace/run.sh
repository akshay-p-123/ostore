#!/usr/bin/env bash
# Start a traced stack, and record one run at a time. See README.md.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
export OSTORE_ROOT=$ROOT KAFKA_VERSION=4.4.0-0.53
export PATH="$PATH:/Applications/Docker.app/Contents/Resources/bin"
SYSTEM=${TRACE_SYSTEM:-inkless}   # inkless (experiment 001) or automq (experiment 002)
case $SYSTEM in
  inkless)
    DATA=$ROOT/docs/experiments/data/001
    DEMO=$ROOT/third_party/inkless/docker/examples/docker-compose-files/inkless
    FILES=(-f "$DEMO/docker-compose.yml" -f "$DEMO/docker-compose.s3-local.yml" -f "$ROOT/tools/trace/compose.trace.yml")
    BOOTSTRAP=broker:19092
    SERVICES=(broker broker2 proxy client) ;;
  automq)
    DATA=$ROOT/docs/experiments/data/002
    DEMO=$ROOT/third_party/automq
    FILES=(-f "$DEMO/docker-compose.yaml" -f "$ROOT/tools/trace/compose.automq.yml")
    BOOTSTRAP=server1:9092
    SERVICES=(server1 proxy client) ;;
  *) echo "unknown TRACE_SYSTEM: $SYSTEM" >&2; exit 2 ;;
esac

dc() { docker compose --project-directory "$DEMO" "${FILES[@]}" "$@"; }
now() { dc exec -T proxy python3 -c 'import time; print(time.time())'; }
metrics() {
  [ "$SYSTEM" = inkless ] || return 0   # AutoMQ's demo exposes no metrics endpoint
  for b in broker broker2; do
    dc exec -T "$b" sh -c 'wget -qO- localhost:7070/metrics || curl -s localhost:7070/metrics' \
      | grep -i inkless > "$1/metrics-$2-$b.txt"
  done
}

case "${1:-}" in
  up) dc up -d --wait "${SERVICES[@]}" ;;
  down) dc down -v ;;   # deletes the containers and every object in the store
  dc) shift; dc "$@" ;;
  record)               # record NAME COMMAND...: save everything that happens while COMMAND runs
    name=$2; shift 2
    out=$DATA/$name
    mkdir "$out"        # fails if the run exists, so results are never overwritten
    printf '%q ' "$@" > "$out/command.txt"
    dc config > "$out/compose.yml"
    { date -u; sw_vers; uname -m; sysctl -n machdep.cpu.brand_string
      docker info --format 'Docker {{.ServerVersion}}, {{.NCPU}} CPUs, {{.MemTotal}} bytes'
      git -C "$ROOT" rev-parse HEAD
      if [ "$SYSTEM" = inkless ]; then git -C "$DEMO" rev-parse HEAD; fi
      dc images; } > "$out/environment.txt"
    metrics "$out" before
    start=$(now)
    status=0; "$@" > "$out/output.txt" 2>&1 || status=$?
    end=$(now)
    metrics "$out" after
    dc exec -T client timeout 50 /opt/kafka/bin/kafka-consumer-groups.sh \
      --bootstrap-server "$BOOTSTRAP" --describe --all-groups > "$out/groups.txt" 2>&1 || true
    python3 - "$DATA/session/trace.jsonl" "$start" "$end" > "$out/trace.jsonl" <<'PY'
import json, sys
path, start, end = sys.argv[1], float(sys.argv[2]), float(sys.argv[3])
for line in open(path):
    if start <= json.loads(line)["t"] < end:
        sys.stdout.write(line)
PY
    echo "start $start end $end exit $status" | tee "$out/times.txt"
    python3 "$ROOT/tools/trace/summarize.py" "$out/trace.jsonl" --puts "$DATA/session/trace.jsonl" \
      | tee "$out/summary.txt"
    exit "$status" ;;
  *) echo "usage: run.sh up | down | dc ARGS... | record NAME COMMAND..." >&2; exit 2 ;;
esac
