set -euo pipefail
SNAPSHOT_ID="$RESTIC_SNAPSHOT_ID"
if [ "$SNAPSHOT_ID" = "latest" ]; then
  SNAPSHOT_ID=$(restic -r "$RESTIC_REPOSITORY" snapshots --latest 1 --json | grep -o '"id":"[^"]*' | head -n 1 | cut -d'"' -f4)
fi
echo "Resolving restore snapshot ID to: $SNAPSHOT_ID"
restic -r "$RESTIC_REPOSITORY" restore "$SNAPSHOT_ID" --target /target
echo "Tagging snapshot with restore timestamp..."
restic -r "$RESTIC_REPOSITORY" tag --add "restored-at:$(date -Iseconds)" "$SNAPSHOT_ID"
echo "RESTORE_SUCCESS_SNAPSHOT_ID: $SNAPSHOT_ID"
