#!/bin/bash
# Compares our server with S3, or tests the comparison against two copies of our server.
#   tools/compare/run.sh test
#   tools/compare/run.sh s3 BUCKET REGION [--seed N] [--steps N] [--every]
# The servers run in containers, hold no data afterwards, and can only be reached from this machine.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
case "${1:-}" in test|s3) ;; *) echo "usage: run.sh test | s3 BUCKET REGION [options]" >&2; exit 2 ;; esac

"$ROOT/tools/dev/run.sh" bash -c '
  cmake -S /work -B /build/release -G Ninja -DCMAKE_BUILD_TYPE=Release >/dev/null &&
  cmake --build /build/release --target ostore_server'

# The key only guards these servers, for as long as they run.
export OSTORE_ACCESS_KEY_ID=compare
OSTORE_SECRET_ACCESS_KEY=$(openssl rand -hex 20)
export OSTORE_SECRET_ACCESS_KEY

containers=()
trap '[ ${#containers[@]} -eq 0 ] || docker stop "${containers[@]}" >/dev/null' EXIT
start() {  # sets `port`
  local id
  id=$(docker run --detach --rm --init --publish 127.0.0.1::9000 --volume ostore-build:/build:ro \
    --env OSTORE_ACCESS_KEY_ID --env OSTORE_SECRET_ACCESS_KEY ostore-dev \
    bash -c 'mkdir /tmp/data && exec /build/release/ostore_server /tmp/data --address 0.0.0.0 --port 9000')
  containers+=("$id")
  for _ in $(seq 50); do
    if docker logs "$id" 2>&1 | grep -q 'listening on'; then
      port=$(docker port "$id" 9000/tcp | head -1 | sed 's/.*://')
      return
    fi
    sleep 0.2
  done
  echo "the server did not start:" >&2; docker logs "$id" >&2; exit 1
}

start; export OSTORE_PORT_A=$port
if [ "$1" = test ]; then
  start; export OSTORE_PORT_B=$port
  cd "$HERE" && python3 -m unittest -v test_compare
else
  shift
  python3 "$HERE/compare.py" "$@"
fi
