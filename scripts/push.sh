#!/usr/bin/env bash
# Push main to github.com/90Ismail/martinet. A plain push: never forces,
# never amends, and stops if GitHub has commits you don't have locally.
set -euo pipefail
cd "$(dirname "$0")/.."

[ "$(git branch --show-current)" = main ] || { echo "not on main" >&2; exit 1; }
[ -z "$(git status --porcelain --untracked-files=no)" ] || { echo "uncommitted changes; run scripts/commit.sh first" >&2; git status --short; exit 1; }

if ! gh auth status >/dev/null 2>&1; then
  gh auth login
fi
LOGIN=$(gh api user -q .login)
[ "$LOGIN" = 90Ismail ] || { echo "gh is logged in as '$LOGIN', not 90Ismail. Run: gh auth login" >&2; exit 1; }
gh auth setup-git >/dev/null 2>&1 || true # let git push use gh's credentials

git fetch -q origin
read -r AHEAD BEHIND < <(git rev-list --left-right --count main...origin/main)
if [ "$BEHIND" -gt 0 ]; then
  echo "GitHub has $BEHIND commit(s) that aren't here. Run 'git pull --rebase origin main' first." >&2
  exit 1
fi
if [ "$AHEAD" -eq 0 ]; then
  echo "nothing to push: GitHub is already up to date"
  exit 0
fi

echo "pushing $AHEAD commit(s) to origin/main:"
git log --oneline origin/main..main
git push origin main

echo
echo "Done: https://github.com/$LOGIN/martinet"
