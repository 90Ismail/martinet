#!/usr/bin/env bash
# Commit Experiments 9 and 10 under your own git identity, with no co-author.
# Does not push.
set -euo pipefail
cd "$(dirname "$0")/.."
echo "committing as: $(git config user.name) <$(git config user.email)> on $(git branch --show-current)"

[ -z "$(gofmt -l cmd internal parquet)" ] || { echo "run 'make fmt' first" >&2; exit 1; }
go vet ./...
go test ./...

git add .mcp.json Makefile README.md cmd gen internal proto scripts
git commit -q -m "Experiments 9 and 10: an AI agent on call, and a broken network

martinet-mcp serves the DLQ, delivery history and endpoint health to an
AI agent as MCP tools, with replays that are safe to retry.

Futures over a gRPC stream, tested behind a proxy that loses requests,
loses responses and cuts connections. mq drops repeated send IDs, so a
resend is safe. A trace of every send is stored with Parquet encodings."

if git log -1 --format='%an %ae %cn %ce %B' | grep -iE 'claude|anthropic|co-authored-by'; then
  echo "the commit credits someone else; undo with: git reset --soft HEAD~1" >&2
  exit 1
fi
git log -1 --stat --format='%h  %an  %s'
