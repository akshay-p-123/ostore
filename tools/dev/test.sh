#!/bin/bash
# Build and run all tests in the Linux container, twice at the same time: once checking memory
# errors and undefined behavior, once checking data races.
set -euo pipefail
exec "$(dirname "$0")/run.sh" bash -c '
  check() {
    mkdir -p "/build/$1/tmp"
    { cmake -S /work -B "/build/$1" -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DOSTORE_SANITIZE="$2" &&
      cmake --build "/build/$1" &&
      TEST_TMPDIR="/build/$1/tmp" ctest --test-dir "/build/$1" --output-on-failure -j 4
    } > "/build/$1/output.txt" 2>&1
  }
  check address address,undefined & first=$!
  check thread thread & second=$!
  failed=0
  wait $first || failed=1
  wait $second || failed=1
  for name in address thread; do
    echo "== $name"
    if [ $failed = 0 ]; then tail -n 3 "/build/$name/output.txt"; else cat "/build/$name/output.txt"; fi
  done
  exit $failed'
