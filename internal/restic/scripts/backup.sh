set -euo pipefail
mkdir -p "$RESTIC_REPOSITORY"
REPO_EXISTS=false
if restic -r "$RESTIC_REPOSITORY" cat config >/dev/null 2>&1; then
  REPO_EXISTS=true
fi
if [ "$REPO_EXISTS" = "false" ]; then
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
BACKUP_OUTPUT=$(restic -r "$RESTIC_REPOSITORY" backup /data --host "$RESTIC_HOST" --tag "$TARGET_NS" --tag "$TARGET_PVC" --json)
printf '%s\n' "$BACKUP_OUTPUT"
SNAPSHOT_ID=$(printf '%s\n' "$BACKUP_OUTPUT" | sed -n 's/.*"snapshot_id":"\([^"]*\)".*/\1/p' | tail -n 1)
if [ -z "$SNAPSHOT_ID" ]; then
  echo "restic backup succeeded without reporting a snapshot ID" >&2
  exit "$RESTIC_EXIT_FAILURE"
fi
restic -r "$RESTIC_REPOSITORY" forget --keep-daily "$KEEP_DAILY" --keep-weekly "$KEEP_WEEKLY" --prune
printf '{"version":1,"stage":"backup","outcome":"succeeded","snapshotId":"%s"}\n' "$SNAPSHOT_ID" > /dev/termination-log
