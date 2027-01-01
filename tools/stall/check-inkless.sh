#!/usr/bin/env bash
# Part 1 of experiment 006: writes records through Inkless, reads them back after a restart of the
# brokers so that nothing is cached, compares them, and then deletes them.
# usage: check-inkless.sh OUTPUT_DIR
set -euo pipefail
out=$1; here=$(cd "$(dirname "$0")" && pwd); run=$here/run.sh
mkdir "$out"
client() { "$run" exec -T -e KAFKA_HEAP_OPTS=-Xmx768M client bash -c "$1"; }
# Only the tools in the broker's image know Inkless's topic settings.
topics() { "$run" exec -T -e EXTRA_ARGS= -e KAFKA_JMX_PORT= -e JMX_PORT= -e KAFKA_HEAP_OPTS=-Xmx256M broker \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:19092 "$@"; }
"$here/capture.sh" "$("$run" ps -q storage)" > "$out/requests.txt" 2> "$out/capture.txt" & capture=$!
trap 'docker stop ostore-stall-capture >/dev/null 2>&1 || true' EXIT
b='--bootstrap-server broker:19092,broker2:19092'; k=/opt/kafka/bin
topics --create --topic check --partitions 12 --config diskless.enable=true
client "awk 'BEGIN { srand(1); for (i = 0; i < 200000; i++) { s = i \":\"; while (length(s) < 500) s = s int(rand() * 1e9); print s } }' > /tmp/sent
  $k/kafka-console-producer.sh $b --topic check --producer-property acks=all --producer-property batch.size=1000000 --producer-property linger.ms=100 --producer-property request.timeout.ms=10000 --producer-property delivery.timeout.ms=20000 < /tmp/sent"
"$run" restart broker broker2 && "$run" up >/dev/null 2>&1
client "$k/kafka-console-consumer.sh $b --topic check --from-beginning --max-messages 200000 --timeout-ms 20000 > /tmp/received
  sort /tmp/sent | sha256sum; sort /tmp/received | sha256sum; wc -l /tmp/sent /tmp/received" | tee "$out/records.txt"
topics --delete --topic check
for _ in $(seq 60); do grep -q 'POST /' "$out/requests.txt" && break; sleep 2; done
sleep 5
docker stop ostore-stall-capture >/dev/null; wait $capture || true
"$run" logs --no-color broker broker2 storage > "$out/logs.txt" 2>&1
echo "requests:"; grep -aoE '(PUT|GET|POST|HEAD|DELETE) /[^ ]* HTTP' "$out/requests.txt" | awk '{print $1}' | sort | uniq -c
echo "responses:"; grep -aoE 'HTTP/1\.1 [0-9]{3}' "$out/requests.txt" | sort | uniq -c
echo "headers:"; grep -aioE '(x-amz-content-sha256: [A-Z-]+[A-Z0-9-]*|^range: bytes)' "$out/requests.txt" | tr -d '\r' | sed -E 's/: [0-9a-f]{64}$/: a hash/' | sort | uniq -c | head
echo "upload errors:"; grep -c 'Error uploading' "$out/logs.txt" || true
