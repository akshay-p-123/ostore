#!/usr/bin/env bash
# Experiment 002, crash run: kill the AutoMQ node during writes, restart it, then check that every
# acknowledged record can still be read.
# usage: load-crash.sh TOPIC OUTPUT_DIR
set -euo pipefail
topic=$1 out=$2
here=$(cd "$(dirname "$0")" && pwd)
run="$here/run.sh"
step() { echo "$(date +%s) $*"; }
client() { "$run" dc exec -T client "$@"; }

# Prints one JSON line per record, saying whether it was acknowledged. It does not retry.
client /opt/kafka/bin/kafka-verifiable-producer.sh --bootstrap-server server1:9092 \
  --topic "$topic" --max-messages 20000 --throughput 1000 --acks -1 > "$out/producer.jsonl" 2>&1 &
producer=$!
sleep 12
step kill
"$run" dc kill -s KILL server1
sleep 3
step start
"$run" dc start server1
wait $producer || true
for _ in $(seq 1 30); do
  if client timeout 10 /opt/kafka/bin/kafka-topics.sh --bootstrap-server server1:9092 --list > /dev/null 2>&1; then break; fi
  sleep 2
done
step answering
client /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server server1:9092 --topic "$topic" \
  --from-beginning --timeout-ms 20000 > "$out/consumed.txt" 2> "$out/consumer-errors.txt" || true
step consumed
python3 "$here/check_acks.py" "$out/producer.jsonl" "$out/consumed.txt"
