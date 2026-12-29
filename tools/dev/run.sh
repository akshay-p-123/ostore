#!/bin/bash
# Run a command in the Linux development container. With no command, open a shell.
#   tools/dev/run.sh g++ --version
# The project is at /work. /build is a Docker volume on the Linux disk: keep build
# output and test data there, not in /work, which is shared with macOS.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
export PATH=$PATH:/Applications/Docker.app/Contents/Resources/bin
# CI loads a finished image instead, and sets this.
[ -n "${OSTORE_IMAGE_READY:-}" ] ||
  docker build --quiet --tag ostore-dev "$ROOT/tools/dev" >/dev/null
tty=(); [ -t 0 ] && [ -t 1 ] && tty=(--tty)
[ $# -gt 0 ] || set -- bash
exec docker run --rm --init --interactive ${tty[@]+"${tty[@]}"} \
  --volume "$ROOT:/work" --volume ostore-build:/build ostore-dev "$@"
