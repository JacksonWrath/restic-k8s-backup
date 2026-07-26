set -euo pipefail
SNAPSHOT_ID="$RESTIC_SNAPSHOT_ID"
if [ "$SNAPSHOT_ID" = "latest" ]; then
  SNAPSHOT_ID=$(restic -r "$RESTIC_REPOSITORY" snapshots --latest 1 --json | grep -o '"id":"[^"]*' | head -n 1 | cut -d'"' -f4)
else
  SNAPSHOT_ID=$(restic -r "$RESTIC_REPOSITORY" snapshots "$SNAPSHOT_ID" --json | grep -o '"id":"[^"]*' | head -n 1 | cut -d'"' -f4)
fi
if [ -z "$SNAPSHOT_ID" ]; then
  echo "unable to resolve restore selector to an exact Restic snapshot ID" >&2
  exit "$RESTIC_EXIT_FAILURE"
fi
echo "Resolving restore snapshot ID to: $SNAPSHOT_ID"
restic -r "$RESTIC_REPOSITORY" restore "$SNAPSHOT_ID" --target /target
echo "Tagging snapshot with restore timestamp..."
restic -r "$RESTIC_REPOSITORY" tag --add "restored-at:$(date -Iseconds)" "$SNAPSHOT_ID"
printf '{"version":1,"stage":"restore","outcome":"succeeded","snapshotId":"%s"}\n' "$SNAPSHOT_ID" > /dev/termination-log
