#!/usr/bin/env bash
# Runs Inkless against our server.
#   tools/stall/run.sh up        start
#   tools/stall/run.sh down      stop, and delete the containers and every object in their store
#   tools/stall/run.sh ARGS...   anything else goes to docker compose
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
export KAFKA_VERSION=4.4.0-0.53
export PATH="$PATH:/Applications/Docker.app/Contents/Resources/bin"
DEMO=$ROOT/third_party/inkless/docker/examples/docker-compose-files/inkless
dc() {
  docker compose -f "$DEMO/docker-compose.yml" -f "$DEMO/docker-compose.s3-local.yml" \
    -f "$ROOT/tools/stall/compose.yml" "$@"
}
case "${1:-}" in
  up) dc up -d --wait broker broker2 client ;;
  down) dc down -v ;;
  *) dc "$@" ;;
esac
