#!/usr/bin/env bash
# Sends records at a fixed rate from two producers, spread evenly over both brokers.
# usage: load.sh SECONDS MIB_PER_SECOND OUTPUT_DIR     (the rate is the total of both)
set -euo pipefail
seconds=$1 rate=$2 out=$3
run=$(cd "$(dirname "$0")" && pwd)/run.sh
"$run" exec -T -e EXTRA_ARGS= -e KAFKA_JMX_PORT= -e JMX_PORT= -e KAFKA_HEAP_OPTS=-Xmx256M broker \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:19092 --create --if-not-exists \
  --topic load --partitions 12 --config diskless.enable=true
each=$((rate * 1024 * 1024 / 10240 / 2))   # records of 10 KiB per second and producer
pids=()
for n in 1 2; do
  "$run" exec -T -e KAFKA_HEAP_OPTS=-Xmx768M client /opt/kafka/bin/kafka-producer-perf-test.sh \
    --topic load --num-records $((each * seconds)) --record-size 10240 --throughput $each \
    --producer-props bootstrap.servers=broker:19092,broker2:19092 acks=all batch.size=1000000 \
    linger.ms=100 max.request.size=64000000 buffer.memory=268435456 > "$out/producer-$n.txt" 2>&1 &
  pids+=($!)
done
for p in "${pids[@]}"; do wait "$p"; done
