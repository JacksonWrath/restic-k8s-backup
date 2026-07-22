set -euo pipefail
mkdir -p "$RESTIC_REPOSITORY"
REPO_EXISTS=false
if restic -r "$RESTIC_REPOSITORY" cat config >/dev/null 2>&1; then
  REPO_EXISTS=true
fi
if [ "$REPO_EXISTS" = "false" ]; then
  if [ "${RESTORE_ONLY:-false}" = "true" ]; then
    echo "Restore-only mode and repository does not exist. Skipping backup."
    exit "$RESTIC_EXIT_SUCCESS"
  fi
  echo "Initializing new restic repository..."
  restic -r "$RESTIC_REPOSITORY" init
elif [ "${CHECK_EMPTY_SAFETY:-false}" = "true" ]; then
  IS_EMPTY=true
  if [ -d /data ]; then
    FILE_COUNT=$(find /data -mindepth 1 -maxdepth 1 ! -name 'lost+found' | wc -l)
    if [ "$FILE_COUNT" -ne 0 ]; then
      IS_EMPTY=false
    fi
  fi
  if [ "$IS_EMPTY" = "true" ]; then
    echo "SAFETY_CHECK: REPO_EXISTS_AND_PVC_EMPTY"
    exit "$RESTIC_EXIT_REPOSITORY_EXISTS_EMPTY"
  else
    echo "SAFETY_CHECK: REPO_EXISTS_AND_PVC_NOT_EMPTY"
    exit "$RESTIC_EXIT_REPOSITORY_EXISTS_NOT_EMPTY"
  fi
fi
if [ "${RESTORE_ONLY:-false}" = "true" ]; then
  echo "Restore-only mode: skipping backup execution."
  exit "$RESTIC_EXIT_SUCCESS"
fi
restic -r "$RESTIC_REPOSITORY" backup /data --host "$RESTIC_HOST" --tag "$TARGET_NS" --tag "$TARGET_PVC"
restic -r "$RESTIC_REPOSITORY" forget --keep-daily "$KEEP_DAILY" --keep-weekly "$KEEP_WEEKLY" --prune
