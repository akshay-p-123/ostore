#!/usr/bin/env bash
# Run 3 load: two unthrottled producers of 10 KiB records, no consumers.
# usage: load-high.sh TOPIC SECONDS
set -uo pipefail
topic=$1 seconds=$2
bootstrap=broker:19092
if [ "${TRACE_SYSTEM:-inkless}" = automq ]; then bootstrap=server1:9092; fi
producer() {
  "$(dirname "$0")/run.sh" dc exec -T -e KAFKA_HEAP_OPTS=-Xmx768M client timeout "$seconds" \
    /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$topic" --num-records 100000000 \
    --record-size 10240 --throughput -1 --producer-props bootstrap.servers="$bootstrap" \
    acks=all batch.size=1000000 linger.ms=100 max.request.size=64000000 buffer.memory=268435456
}
producer & a=$!
producer & b=$!
for p in $a $b; do
  wait $p; rc=$?
  case $rc in 124|143) ;; *) echo "producer ended early with status $rc"; exit 1 ;; esac   # killed by timeout
done
