#!/usr/bin/env bash
set -euo pipefail
# Auto-backup: commit and push any repository changes
# Repo root: /home/pi/.openclaw/workspace/sefu
# cd to repo root (relative to this script)
cd "$(cd "$(dirname "$0")/.." && pwd)"

# Ensure we have a remote
if ! git remote get-url origin >/dev/null 2>&1; then
  echo "No git remote 'origin' configured" >&2
  exit 1
fi

# Stage changes
git add -A

# Commit only if there are staged changes
if ! git diff --cached --quiet; then
  ts=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
  git commit -m "Auto backup: ${ts}"
  # Try push; if it fails (e.g. missing GitHub key), exit gracefully
  if ! git push origin main; then
    echo "Backup commit saved locally; push failed (likely missing GitHub SSH key)." >&2
    exit 2
  fi
else
  echo "No changes to commit"
fi
