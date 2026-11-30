#!/usr/bin/env bash
# Experiment: does mq keep its messages across a restart?
#   1. run the journal unit tests (no Docker needed)
#   2. if the docker-compose stack is up: park a message in the DLQ,
#      hard-kill mq, and check the message is still there afterwards.
set -euo pipefail
cd "$(dirname "$0")/.."
say() { printf '\n\033[1;36m== %s\033[0m\n' "$*"; }

say "unit tests: restart, DLQ survival, compaction, torn tail, checksums"
go test -count=1 -run Journal -v ./internal/mq/ | grep -E '^(=== RUN|--- |ok|FAIL)'

if ! docker compose ps --status running mq 2>/dev/null | grep -q mq; then
  echo; echo "stack not running: 'make up' first to try the live restart too."; exit 0
fi

say "rebuild the Go image so the running mq has the journal"
docker build -q -f deploy/docker/go.Dockerfile -t martinet-go:dev . >/dev/null
docker compose up -d mq courier 2>/dev/null || docker compose up -d mq
sleep 3
make -s build
CTL=./bin/martinetctl
T="durable$(date +%s)"

say "subscribe a dead endpoint and publish one event"
$CTL subscribe -tenant "$T" -url http://sink:8088/gone
sleep 6
$CTL publish -tenant "$T" -type order.created -data '{"order":1}'
sleep 12

say "queues before the crash"
$CTL mq
$CTL dlq list -n 5

say "kill -9 mq and bring it back"
docker compose kill -s KILL mq
docker compose up -d mq
sleep 3
docker compose logs --tail=20 mq | grep -i journal || true

say "queues after the crash (the DLQ entry should still be here)"
$CTL mq
$CTL dlq list -n 5
