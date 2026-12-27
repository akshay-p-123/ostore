#!/usr/bin/env bash
# Run 2 load: 1 MiB/s of 1 KiB records, with two consumer groups reading as it is written.
# usage: load-live.sh TOPIC SECONDS GROUP_PREFIX [PRODUCER_PROPERTY...]
set -euo pipefail
topic=$1 seconds=$2 group=$3 records=$(($2 * 1024))
shift 3
bootstrap=broker:19092
if [ "${TRACE_SYSTEM:-inkless}" = automq ]; then bootstrap=server1:9092; fi
client() { "$(dirname "$0")/run.sh" dc exec -T client "$@"; }

for g in "$group-a" "$group-b"; do
  client /opt/kafka/bin/kafka-consumer-perf-test.sh --bootstrap-server "$bootstrap" \
    --topic "$topic" --group "$g" --messages "$records" --timeout 60000 > "/tmp/ostore-$g.log" 2>&1 &
done
sleep 10   # let both groups join before the first record
client /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$topic" --num-records "$records" \
  --record-size 1024 --throughput 1024 --producer-props bootstrap.servers="$bootstrap" \
  acks=all batch.size=1000000 linger.ms=100 "$@"
wait
for g in "$group-a" "$group-b"; do echo "== $g"; tail -2 "/tmp/ostore-$g.log"; rm "/tmp/ostore-$g.log"; done
