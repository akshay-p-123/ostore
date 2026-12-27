#!/usr/bin/env bash
# Experiment 002 run 8: alternate a trickle and a burst on one partition, so that a small object is
# followed by one too large to merge with it in memory (over 32 MiB together). That is when
# AutoMQ's compaction code uses a server-side copy.
# usage: load-compaction.sh TOPIC
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
produce() {   # records-per-second seconds
  "$here/run.sh" dc exec -T client /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$1" \
    --num-records $(($2 * $3)) --record-size 1024 --throughput "$2" \
    --producer-props bootstrap.servers=server1:9092 acks=all batch.size=1000000 linger.ms=100 | tail -1
}
for round in 1 2; do
  echo "$(date +%s) round $round: trickle"; produce "$1" 30 130
  echo "$(date +%s) round $round: burst";   produce "$1" 8192 30
done
echo "$(date +%s) waiting for compaction"
sleep 150
echo "$(date +%s) done"
