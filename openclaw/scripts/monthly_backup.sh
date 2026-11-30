#!/usr/bin/env bash
export PATH=/home/pi/.local/bin:/usr/local/bin:/usr/bin:/bin
export HOME=/home/pi
if command -v gh >/dev/null 2>&1; then gh auth setup-git -h github.com >/dev/null 2>&1 || true; fi
set -euo pipefail

# Configuration
WORKSPACE_ROOT="/home/pi/.openclaw/workspace/sefu"
BACKUP_REMOTE="https://github.com/petruvlad123/backup.git"
CLONE_DIR="$WORKSPACE_ROOT/backup_repo"
TMP_DIR="$WORKSPACE_ROOT/tmp/backups"
STAMP_MONTH="$(date +%Y-%m)"
STAMP_ISO="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
ARCHIVE_NAME="pi4_backup_${STAMP_MONTH}.tar.gz"
ARCHIVE_PATH="$TMP_DIR/$ARCHIVE_NAME"

# What to include (relative to WORKSPACE_ROOT)
INCLUDES=(
  openclaw
  productie
  dashboard_repo
  data
  README.md
  dashboard.html
)

# Ensure dirs
mkdir -p "$TMP_DIR"

# Build archive from workspace root with exclusions
cd "$WORKSPACE_ROOT"

# Tar excludes: VCS, caches, virtual envs, inbound media, backup clone itself, tmp
EXCLUDES=(
  "--exclude=.git"
  "--exclude=**/.git"
  "--exclude=**/.cache/**"
  "--exclude=**/__pycache__/**"
  "--exclude=**/.venv/**"
  "--exclude=**/node_modules/**"
  "--exclude=media/inbound/**"
  "--exclude=backup_repo/**"
  "--exclude=tmp/**"
)

# Build manifest
MANIFEST="$TMP_DIR/manifest_${STAMP_MONTH}.txt"
{
  echo "Pi4 monthly snapshot"
  echo "Timestamp: $STAMP_ISO"
  echo "Workspace: $WORKSPACE_ROOT"
  echo "Included paths:"
  for p in "${INCLUDES[@]}"; do
    echo " - $p"
  done
} > "$MANIFEST"

# Create tar.gz archive
# shellcheck disable=SC2068
if tar -czf "$ARCHIVE_PATH" ${EXCLUDES[@]} -C "$WORKSPACE_ROOT" ${INCLUDES[@]}; then
  :
else
  echo "ERROR: tar failed" >&2
  exit 1
fi

# Prepare backup repo clone
if [ ! -d "$CLONE_DIR/.git" ]; then
  rm -rf "$CLONE_DIR"
  git clone "$BACKUP_REMOTE" "$CLONE_DIR"
fi

# Reset clone to remote main (or initialize empty)
if git -C "$CLONE_DIR" rev-parse --verify origin/main >/dev/null 2>&1; then
  git -C "$CLONE_DIR" fetch origin
  git -C "$CLONE_DIR" checkout -B main origin/main || git -C "$CLONE_DIR" checkout -B main
else
  git -C "$CLONE_DIR" checkout -B main || true
fi

# Wipe previous contents (keep .git)
find "$CLONE_DIR" -mindepth 1 -maxdepth 1 ! -name .git -exec rm -rf {} +

# Add new snapshot artifacts
cp -f "$ARCHIVE_PATH" "$CLONE_DIR/$ARCHIVE_NAME"
cat > "$CLONE_DIR/README.md" <<MD
# Pi4 Backup

- Latest snapshot: $STAMP_MONTH  
- Created at: $STAMP_ISO (UTC)

This repository is rewritten on each monthly run to keep only the latest snapshot (force-push on main).
MD

cp -f "$MANIFEST" "$CLONE_DIR/manifest.txt"

# Commit and force-push
cd "$CLONE_DIR"
git add -A
if git diff --cached --quiet; then
  echo "No changes to commit."
else
  git commit -m "snapshot: $STAMP_MONTH"
fi
GIT_TERMINAL_PROMPT=0 git push origin main --force

# Cleanup temp older than 90 days
find "$TMP_DIR" -type f -mtime +90 -delete || true

echo "Backup completed: $ARCHIVE_NAME"
