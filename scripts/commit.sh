#!/usr/bin/env bash
# Commit the durable-mq change under your own git identity.
set -euo pipefail
cd "$(dirname "$0")/.."
echo "committing as: $(git config user.name) <$(git config user.email)>"
go test -count=1 ./internal/mq/
git add internal/mq/broker.go internal/mq/journal.go internal/mq/journal_test.go \
        cmd/mq/main.go docker-compose.yml deploy/docker/go.Dockerfile README.md scripts/mq-restart.sh scripts/commit.sh
git commit -m "mq: survive restarts with an append-only journal

Every put/recv/ack is appended to a JSON-lines journal (MQ_DATA_DIR).
On startup it is replayed, then compacted to one record per live message.
In-flight leases come back as ready, which keeps at-least-once delivery.
A torn last line from a crash is dropped. MQ_FSYNC=1 also fsyncs."
git log --oneline -1
