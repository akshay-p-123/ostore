#!/bin/bash
# Compares our metadata store with RocksDB inside the Linux container, one run at a time:
#   tools/dev/run.sh tools/bench/metadata.sh trial    a few minutes, to check the benchmark
#   tools/dev/run.sh tools/bench/metadata.sh full     the approved plan
# Test data goes to a new directory in /build, which must be on the disk being measured. Results
# go to a new directory, set in `results` below.
set -euo pipefail
case "${1:-}" in
  trial) names=100000 short=5 long=20 repetitions=1 ;;
  full) names=1000000 short=60 long=300 repetitions=3 ;;
  *) echo "usage: metadata.sh trial|full" >&2; exit 2 ;;
esac

cmake -S /work -B /build/bench -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DOSTORE_BENCH=ON >/dev/null
cmake --build /build/bench --target metadata_bench >/dev/null

data=$(mktemp -d /build/metadata-bench.XXXXXX)
results=/work/docs/experiments/data/003/$(date -u +%Y%m%dT%H%M%SZ)-$1
mkdir -p "$results"
{
  echo "commit $(git -c safe.directory=/work -C /work rev-parse HEAD)"
  echo "changed files:"; git -c safe.directory=/work -C /work status --short
  uname -a; nproc; grep -m1 'model name' /proc/cpuinfo || true; free -m
  df -hT "$data"; lsblk -o NAME,MODEL,SIZE,ROTA,TYPE 2>/dev/null || true
  # "write back" means the disk has a cache that a flush must empty
  grep -H . /sys/block/*/queue/write_cache 2>/dev/null || true
} > "$results/environment.txt"

failed=0
run() {  # name engine settings...
  local name=$1 engine=$2; shift 2
  local command=(/build/bench/metadata_bench "$engine" "$data/run" "$results/$name.csv" "$@")
  echo "${command[*]}" >> "$results/commands.txt"
  echo "== $name"
  "${command[@]}" > "$results/$name.txt" 2> "$results/$name.err" || {
    failed=1; echo "FAILED"; cat "$results/$name.err"; }
  # The settings RocksDB really used, including the ones we did not set.
  cp "$data"/run/OPTIONS-* "$results/" 2>/dev/null &&
    cat "$results"/OPTIONS-* > "$results/$name.options" && rm "$results"/OPTIONS-*
  grep -E '^(flushes_per_second|flush_p50_us|flush_p99_us|puts_per_second|put_p50_us|put_p99_us|put_max_us|get_p99_us|writes_per_flush|puts_not_sent|wrong_gets|lost_after_reopening) ' \
    "$results/$name.txt" || true
  rm -r "${data:?}/run"
}

engines=(ours rocksdb-matched rocksdb-default)
for ((i = 1; i <= repetitions; ++i)); do
  for engine in "${engines[@]}"; do
    # The disk's speed can change between runs, so measure it next to each engine.
    run "$i-disk-$engine" disk seconds=$short
    run "$i-A-$engine" "$engine" names=$names seconds=$short clients=1
    run "$i-B-$engine" "$engine" names=$names seconds=$short clients=64
    run "$i-C-$engine" "$engine" names=$names seconds=$long clients=64 rate=1280
  done
  engines=("${engines[@]:1}" "${engines[0]}")  # another engine goes first next time
done
rmdir "$data"
echo "results: $results"
exit $failed
