#!/usr/bin/env bash
# Prints the start of every request to the server and of every response, until it is stopped.
# usage: capture.sh SERVER_CONTAINER
set -euo pipefail
payload='tcp[((tcp[12:1]&0xf0)>>2):4]'   # the first 4 bytes after the TCP header
exec docker run --rm --init --name ostore-stall-capture --network "container:$1" ostore-tcpdump \
  tcpdump -i any -n -l -A -tt -s 2000 \
  "tcp port 9000 and ($payload=0x50555420 or $payload=0x47455420 or $payload=0x504f5354 or $payload=0x48545450)"
