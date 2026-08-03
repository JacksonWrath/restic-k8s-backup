set -euo pipefail
BACKUP_OUTPUT=$(restic -r "$RESTIC_REPOSITORY" backup /data --host "$RESTIC_HOST" \
  --tag "$RESTIC_TAG_IDENTITY" --tag "$RESTIC_TAG_SCOPE" \
  --tag "$RESTIC_TAG_NAMESPACE" --tag "$RESTIC_TAG_PVC" \
  --tag "$RESTIC_TAG_PIPELINE" --tag "$TARGET_NS" --tag "$TARGET_PVC" --json)
printf '%s\n' "$BACKUP_OUTPUT"
SNAPSHOT_ID=$(printf '%s\n' "$BACKUP_OUTPUT" | sed -n 's/.*"snapshot_id":"\([^"]*\)".*/\1/p' | tail -n 1)
if [ "${#SNAPSHOT_ID}" -ne 64 ] || printf '%s' "$SNAPSHOT_ID" | grep -q '[^0-9a-f]'; then
  echo "restic backup succeeded without reporting a full lowercase snapshot ID" >&2
  exit "$RESTIC_EXIT_FAILURE"
fi
COMPLETED_AT=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
printf '{"version":1,"stage":"backup","outcome":"succeeded","snapshotId":"%s","repositoryScope":"%s","namespace":"%s","pvc":"%s","pipelineId":"%s","completedAt":"%s"}\n' \
  "$SNAPSHOT_ID" "$REPOSITORY_SCOPE" "$TARGET_NS" "$TARGET_PVC" "$PIPELINE_ID" "$COMPLETED_AT" > /dev/termination-log
