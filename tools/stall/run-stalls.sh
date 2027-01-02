#!/usr/bin/env bash
# Measures what Inkless does when flushes stall: a new store, 1 minute of warm-up, then the stalls.
# usage: run-stalls.sh STALL_MS WAIT_MS BODY_MEMORY_MIB STALLS SECONDS_APART OUTPUT_DIR
# STALL_MS 0 means no stalls. WAIT_MS is how long a PUT may wait for body memory.
set -euo pipefail
stall=$1 wait_ms=$2 memory=$3 stalls=$4 apart=$5 out=$6
here=$(cd "$(dirname "$0")" && pwd); run=$here/run.sh
export PATH="$PATH:/Applications/Docker.app/Contents/Resources/bin"
export SERVER_COMMAND="/build/release/stall_server /data 9000 $memory $stall $wait_ms"
mkdir "$out"
cleanup() { docker stop ostore-stall-capture >/dev/null 2>&1 || true; "$run" down >/dev/null 2>&1 || true; }
trap cleanup EXIT
"$run" down >/dev/null 2>&1
"$run" up > "$out/up.txt" 2>&1
{ git -C "$here" log --format=%H -1; git -C "$here" status --short; echo "$SERVER_COMMAND"; docker version --format 'docker {{.Server.Version}}'
  docker info --format 'cpus={{.NCPU}} memory={{.MemTotal}} kernel={{.KernelVersion}}'; sw_vers; sysctl -n hw.model machdep.cpu.brand_string; pmset -g batt; } > "$out/setup.txt"
"$run" config > "$out/compose.txt"
"$here/capture.sh" "$("$run" ps -q storage)" > "$out/requests.txt" 2> "$out/capture.txt" &
"$here/load.sh" $((60 + stalls * apart)) 128 "$out" & load=$!
sleep 60
for _ in $(seq "$stalls"); do
  [ "$stall" = 0 ] || "$run" kill -s SIGUSR1 storage >/dev/null 2>&1
  (docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' >> "$out/stats.txt") &
  sleep "$apart"
done
wait $load
sleep 5
docker stop ostore-stall-capture >/dev/null
"$run" logs --no-color --no-log-prefix broker broker2 | gzip > "$out/brokers.txt.gz"
"$run" logs --no-color --no-log-prefix storage > "$out/server.txt"
gzip "$out/requests.txt"
