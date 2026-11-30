#!/usr/bin/env bash
# Weekly sync between local Pi4 repo and GitHub (Openclaw-Pi4)
# - Stages and commits local changes (if any)
# - Rebases on origin/main and pushes
# - Logs to openclaw/logs/weekly_sync.log (via cron)

export PATH=/home/pi/.local/bin:/usr/local/bin:/usr/bin:/bin
export HOME=/home/pi
set -euo pipefail

REPO_ROOT="/home/pi/.openclaw/workspace/sefu"
BRANCH="main"
cd "$REPO_ROOT"

# Ensure git safe.directory (in case of cron/root contexts)
git config --global --add safe.directory "$REPO_ROOT" || true

# Prepare GitHub auth if gh is available
if command -v gh >/dev/null 2>&1; then
  gh auth setup-git -h github.com >/dev/null 2>&1 || true
fi

# Fetch latest
git fetch origin || true

# Stage everything and commit if needed
git add -A
if ! git diff --cached --quiet; then
  ts=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
  git commit -m "chore(sync): weekly sync ${ts}"
fi

# Try rebase with autostash; fall back to manual stash if not supported
if git pull --rebase --autostash origin "$BRANCH"; then
  :
else
  echo "autostash pull not supported; using manual stash" >&2
  STASHED=false
  if ! git diff --quiet || ! git diff --cached --quiet; then
    git stash push -u -m "weekly-sync-autostash-$(date -u +%Y%m%dT%H%M%SZ)" || true
    STASHED=true
  fi
  git pull --rebase origin "$BRANCH" || { echo "pull --rebase failed" >&2; exit 1; }
  if [ "$STASHED" = true ]; then
    git stash pop || { echo "stash pop had conflicts; please resolve manually" >&2; exit 1; }
  fi
fi

# Push
GIT_TERMINAL_PROMPT=0 git push origin "$BRANCH"

echo "Weekly sync completed at $(date -u +%Y-%m-%dT%H:%M:%SZ)"
