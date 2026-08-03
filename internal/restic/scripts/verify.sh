set -euo pipefail
if [ "${MUTATE_VERIFICATION_SNAPSHOT:-false}" = "true" ]; then
  echo "Mutating snapshot clone before restore verification (test mode)..."
  printf 'corrupted snapshot sentinel\n' > /snapshot/configs/restore-check.txt
  sync
fi
rm -rf /restore-target/data
mkdir -p /restore-target
restic -r "$RESTIC_REPOSITORY" restore "$RESTIC_SNAPSHOT_ID" --target /restore-target
if [ ! -d /restore-target/data ]; then
  echo "restic restore did not recreate /restore-target/data" >&2
  exit "$RESTIC_EXIT_FAILURE"
fi
if ! diff -qr /snapshot /restore-target/data; then
  echo "[RESTORE_VERIFICATION_FAILED] restored data does not match snapshot marker" >&2
  exit "$RESTIC_EXIT_VERIFICATION_MISMATCH"
fi
COMPLETED_AT=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
printf '{"version":1,"stage":"verify","outcome":"succeeded","snapshotId":"%s","repositoryScope":"%s","namespace":"%s","pvc":"%s","pipelineId":"%s","completedAt":"%s"}\n' \
  "$RESTIC_SNAPSHOT_ID" "$REPOSITORY_SCOPE" "$TARGET_NS" "$TARGET_PVC" "$PIPELINE_ID" "$COMPLETED_AT" > /dev/termination-log
