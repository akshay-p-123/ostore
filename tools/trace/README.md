# S3 request trace

Records every S3 request that Inkless sends to its object store. A proxy sits between the brokers and the store and writes one JSON line per request. It never writes credentials or signatures.

## Setup

You need Docker, Python 3 and the pinned Inkless checkout:

```
git clone --depth 1 --branch inkless-release-0.53 https://github.com/aiven/inkless.git third_party/inkless
```

## Use

```
tools/trace/run.sh up                      # start brokers, database, store and proxy
tools/trace/run.sh record NAME COMMAND...  # record while COMMAND runs
tools/trace/run.sh down                    # stop, and delete all stored objects
```

`record` saves the trace, summary, command, settings, versions, broker metrics and consumer offsets in a directory called `NAME`, under `DATA` as set in `run.sh`. It refuses to overwrite an existing run.

Loads to record: `load-live.sh`, `load-high.sh`, and `load-retention.sh` with `snapshot.sql`.

`CACHE_MAX_COUNT=100 tools/trace/run.sh up` restarts the brokers with a smaller cache.

For AutoMQ, set `TRACE_SYSTEM=automq`. It needs AutoMQ 1.7.5's `docker/docker-compose.yaml` in `third_party/automq/`. `kinds.py` splits its requests by purpose, and `load-crash.sh` with `check_acks.py` checks for lost records after a crash.

Tests: `cd tools/trace && python3 -m unittest`

## Versions

Inkless 0.53 (Kafka 4.4.0), mitmproxy 12.3.2, PostgreSQL 17.2, `pgsty/minio` RELEASE.2026-08-04T00-00-00Z, and Kafka 4.0.0 command-line clients.
