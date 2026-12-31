#!/bin/bash
# Measures what a PUT worker spends its time on, inside the Linux container, one run at a time:
#   tools/dev/run.sh tools/bench/put.sh check    seconds, at a low rate, to check the program
#   tools/dev/run.sh tools/bench/put.sh trial    the disk alone and one short run at the full rate
#   tools/dev/run.sh tools/bench/put.sh full     the approved plan
# Test data goes to a new directory in /build, which must be on the disk being measured. Results
# go to a new directory, set in `results` below.
set -euo pipefail
case "${1:-}" in
  check) rate=100 seconds=3 warmup=1 disk=2 repetitions=1 ;;
  trial) rate=1280 seconds=10 warmup=3 disk=10 repetitions=1 ;;
  full) rate=1280 seconds=60 warmup=10 disk=10 repetitions=3 ;;
  *) echo "usage: put.sh check|trial|full" >&2; exit 2 ;;
esac

cmake -S /work -B /build/bench -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DOSTORE_BENCH=ON >/dev/null
cmake --build /build/bench --target put_bench

data=$(mktemp -d /build/put-bench.XXXXXX)
trap 'rm -r "${data:?}"' EXIT
results=/work/docs/experiments/data/005/$(date -u +%Y%m%dT%H%M%SZ)-$1
mkdir -p "$results"
{
  echo "commit $(git -c safe.directory=/work -C /work rev-parse HEAD)"
  echo "changed files:"; git -c safe.directory=/work -C /work status --short
  uname -a; nproc; grep -m1 'model name' /proc/cpuinfo || true; free -m
  df -hT "$data"; lsblk -o NAME,MODEL,SIZE,ROTA,TYPE 2>/dev/null || true
  grep -H . /sys/block/*/queue/write_cache 2>/dev/null || true
  openssl version
} > "$results/environment.txt"

failed=0
run() {  # name kind settings...
  local name=$1 kind=$2; shift 2
  local command=(/build/bench/put_bench "$kind" "$data/run" "$results/$name.csv" "$@")
  echo "${command[*]}" >> "$results/commands.txt"
  echo "== $name"
  "${command[@]}" > "$results/$name.txt" 2> "$results/$name.err" || {
    failed=1; echo "FAILED"; cat "$results/$name.err"; }
  rm -r "${data:?}/run"
}

load=(rate=$rate seconds=$seconds warmup=$warmup)
for ((i = 1; i <= repetitions; ++i)); do
  run "$i-disk-1" disk seconds=$disk threads=1
  run "$i-disk-8" disk seconds=$disk threads=8
  run "$i-put" put "${load[@]}"
  # What do the clocks inside a PUT cost?
  if [ "$1" != full ]; then run "$i-put-untimed" put "${load[@]}" timing=0; fi
done
echo "results in ${results#/work/}"
exit $failed
