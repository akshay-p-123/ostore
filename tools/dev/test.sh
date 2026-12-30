#!/bin/bash
# Build and run all tests in the Linux container, twice at the same time: once checking memory
# errors and undefined behavior, once checking data races.
#   tools/dev/test.sh           both
#   tools/dev/test.sh address   only the first, showing the output as it comes
#   tools/dev/test.sh thread    only the second
set -euo pipefail
case "${1:-both}" in both|address|thread) ;; *) echo "unknown check: $1" >&2; exit 2 ;; esac
exec "$(dirname "$0")/run.sh" bash -c '
  # Two builds share the CPUs.
  jobs=$(($(nproc) / 2)); [ $jobs -ge 4 ] || jobs=4
  check() {
    sanitizers=$1; [ "$1" = thread ] || sanitizers=address,undefined
    mkdir -p "/build/$1/tmp"
    cmake -S /work -B "/build/$1" -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DOSTORE_SANITIZE="$sanitizers" &&
      cmake --build "/build/$1" &&
      TEST_TMPDIR="/build/$1/tmp" ctest --test-dir "/build/$1" --output-on-failure -j $jobs
  }
  if [ "$1" != both ]; then check "$1"; exit; fi
  mkdir -p /build/address /build/thread
  check address > /build/address/output.txt 2>&1 & first=$!
  check thread > /build/thread/output.txt 2>&1 & second=$!
  failed=0
  wait $first || failed=1
  wait $second || failed=1
  for name in address thread; do
    echo "== $name"
    if [ $failed = 0 ]; then tail -n 3 "/build/$name/output.txt"; else cat "/build/$name/output.txt"; fi
  done
  exit $failed' test.sh "${1:-both}"
