#!/usr/bin/env bash
# Commit the journal-checksum, Parquet-lab and README changes as three
# commits under your own git identity. Does not push.
set -euo pipefail
cd "$(dirname "$0")/.."
echo "committing as: $(git config user.name) <$(git config user.email)> on $(git branch --show-current)"

gofmt -l cmd internal parquet | grep . && { echo "run 'make fmt' first" >&2; exit 1; }
go vet ./...
go test -count=1 ./...

# commit <message> <paths...>: commits exactly these paths, whatever else is staged.
commit() {
  local msg=$1; shift
  git add -- "$@"
  git commit -q -m "$msg" -- "$@"
  git log --oneline -1
}

commit "mq: checksum every journal line

Each journal line is now '<crc32c> <json>', like carnet's WAL. Replay
tells a torn last line (crash mid-write, dropped) apart from a complete
line with a bad checksum (disk corruption): only that record is skipped,
and the journal as found is kept as mq.journal.corrupt before compaction.
Before, the first bad line stopped replay and compaction then erased
everything after it. Old journals without checksums still load and are
rewritten in the new format. mq logs what replay found at startup." \
  internal/mq/journal.go internal/mq/journal_test.go cmd/mq/main.go scripts/mq-restart.sh

commit "parquet: column encodings from scratch, benchmarked on attempts

PLAIN, RLE_DICTIONARY, DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY and
DELTA_BYTE_ARRAY, checked byte-for-byte against parquet-go in tests.
A small columnar file (columns, then a footer) picks the smallest
encoding per column. parquetlab bench compares size, speed and memory;
archive reads the attempts log into a column file; cat reads one column
without touching the rest." \
  parquet cmd/parquetlab go.mod go.sum Makefile .gitignore

commit "README: one webhook through the system, experiment by experiment

New intro. Adds Experiment 0 (one webhook, start to finish) and orders
the rest so each starts where the last left off: queue, crash survival,
retries, circuit breaker, storage engine, BigQuery, Parquet encodings." \
  README.md scripts/commit.sh

echo
git status --short
