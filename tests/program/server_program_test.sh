#!/bin/bash
# Runs the server program as a user would, with curl as the client.
#   server_program_test.sh PROGRAM
set -euo pipefail
program=$1
dir=$(mktemp -d -p "${TEST_TMPDIR:-/tmp}")
pid=
trap '[ -z "$pid" ] || kill -9 "$pid" 2>/dev/null || true; rm -rf "$dir"' EXIT
fail() { echo "FAILED: $1" >&2; cat "$dir/log" >&2 || true; exit 1; }

export OSTORE_ACCESS_KEY_ID=test-id OSTORE_SECRET_ACCESS_KEY=test-secret-value

# Runs the program with settings that it must refuse: status 2, and a message naming the cause.
refuses() {
  local cause=$1 status=0; shift
  timeout 20 "$@" > "$dir/log" 2>&1 || status=$?
  [ $status = 2 ] || fail "status $status instead of 2 for: $*"
  grep -q -- "$cause" "$dir/log" || fail "no mention of $cause for: $*"
}
mkdir "$dir/store"
refuses OSTORE_ACCESS_KEY_ID env -u OSTORE_ACCESS_KEY_ID "$program" "$dir/store"
refuses OSTORE_SECRET_ACCESS_KEY env OSTORE_SECRET_ACCESS_KEY= "$program" "$dir/store"
refuses usage "$program"
refuses --port "$program" "$dir/store" --port 65536
refuses --port "$program" "$dir/store" --port 12x
refuses --body-memory-mib "$program" "$dir/store" --body-memory-mib 0
refuses --unknown "$program" "$dir/store" --unknown 1
refuses --port "$program" "$dir/store" --port

start() {
  "$program" "$dir/store" --port 0 "$@" > "$dir/log" 2>&1 &
  pid=$!
  port=
  for _ in $(seq 200); do
    port=$(sed -n 's/^listening on 127\.0\.0\.1:\([0-9]*\)$/\1/p' "$dir/log")
    [ -z "$port" ] || return 0
    kill -0 $pid 2>/dev/null || fail "the server ended while starting"
    sleep 0.1
  done
  fail "the server did not say that it is listening"
}
stop() {  # SIGNAL
  local status=0
  kill -"$1" $pid
  wait $pid || status=$?
  pid=
  [ $status = 0 ] || fail "status $status after SIG$1"
}
# Prints the status. The body goes to $dir/answer.
request() {  # SECRET PATH [CURL OPTIONS...]
  local secret=$1 path=$2; shift 2
  curl --silent --show-error --max-time 20 --output "$dir/answer" --write-out '%{http_code}' \
    --aws-sigv4 aws:amz:us-east-1:s3 --user "test-id:$secret" "$@" "http://127.0.0.1:$port$path"
}
expect() {  # STATUS ACTUAL WHAT
  [ "$1" = "$2" ] || { cat "$dir/answer" >&2; fail "$3: status $2 instead of $1"; }
}

head -c 2000000 /dev/urandom > "$dir/object"
start
expect 200 "$(request test-secret-value /bucket/a --upload-file "$dir/object")" "PUT"
expect 403 "$(request wrong /bucket/a)" "GET with a wrong secret"
stop TERM

# The object is still there after a restart, and the memory limit is used: 2 MB do not fit in 1 MiB.
start --body-memory-mib 1
expect 200 "$(request test-secret-value /bucket/a)" "GET after a restart"
cmp "$dir/object" "$dir/answer" || fail "the object changed"
expect 400 "$(request test-secret-value /bucket/b --upload-file "$dir/object")" "PUT above the limit"
grep -q EntityTooLarge "$dir/answer" || fail "no EntityTooLarge"
! grep -q test-secret-value "$dir/log" || fail "the secret was printed"
stop INT
echo passed
