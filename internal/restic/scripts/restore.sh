set -euo pipefail
SNAPSHOT_ID="$RESTIC_SNAPSHOT_ID"
if [ "${BOOTSTRAP_RESTORE:-false}" = "true" ]; then
  if [ ! -d /target ] || find /target -mindepth 1 -maxdepth 1 ! -name 'lost+found' -print -quit | grep -q .; then
    printf '{"version":1,"stage":"restore","outcome":"needs-attention","snapshotId":"%s"}\n' "$SNAPSHOT_ID" > /dev/termination-log
    exit "$RESTIC_EXIT_REPOSITORY_EXISTS_NOT_EMPTY"
  fi
fi
restic -r "$RESTIC_REPOSITORY" restore "${SNAPSHOT_ID}:/data" --target /target
printf '{"version":1,"stage":"restore","outcome":"succeeded","snapshotId":"%s"}\n' "$SNAPSHOT_ID" > /dev/termination-log
