#!/usr/bin/env bash
# Run 5: objects holding two topics, then expire one topic, then the other.
# usage: load-retention.sh OUTPUT_DIR
set -euo pipefail
out=$1
here=$(cd "$(dirname "$0")" && pwd)
run="$here/run.sh"
kafka() { "$run" dc exec -T -e EXTRA_ARGS= -e KAFKA_JMX_PORT= -e JMX_PORT= -e KAFKA_HEAP_OPTS=-Xmx256M broker /opt/kafka/bin/"$@"; }
step() { echo "$(date +%s) $(date -u +%H:%M:%S) $*"; }
produce() {   # topic records-per-second seconds
  "$run" dc exec -T client /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$1" \
    --num-records $(($2 * $3)) --record-size 1024 --throughput "$2" \
    --producer-props bootstrap.servers=broker:19092 acks=all batch.size=1000000 linger.ms=100 | tail -1
}
snapshot() {  # label
  "$run" dc exec -T postgres psql -U admin -d inkless --csv < "$here/snapshot.sql" > "$out/files-$1.csv"
  for t in keep expire; do
    echo "== $1 $t earliest"; kafka kafka-get-offsets.sh --bootstrap-server broker:19092 --topic "$t" --time -2
    echo "== $1 $t latest";   kafka kafka-get-offsets.sh --bootstrap-server broker:19092 --topic "$t" --time -1
  done > "$out/offsets-$1.txt"
}
expire_now() {
  kafka kafka-configs.sh --bootstrap-server broker:19092 --alter --entity-type topics --entity-name "$1" --add-config retention.ms=60000
}

for t in keep expire; do
  kafka kafka-topics.sh --bootstrap-server broker:19092 --create --topic "$t" --partitions 6 --config diskless.enable=true
done
step "produce: keep for 80 s, expire for 60 s inside that window"
produce keep 500 80 & long=$!
sleep 10
produce expire 500 60
wait $long
snapshot 0-written
step "set retention of 'expire' to 60 s"; expire_now expire
sleep 360
snapshot 1-one-expired
step "set retention of 'keep' to 60 s"; expire_now keep
sleep 360
snapshot 2-both-expired
step done
