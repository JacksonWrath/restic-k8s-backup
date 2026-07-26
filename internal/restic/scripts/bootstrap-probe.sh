set -euo pipefail

if [ ! -f "$RESTIC_REPOSITORY/config" ]; then
  printf '{"version":1,"stage":"bootstrap-probe","outcome":"no-op","probeStatus":"repository-missing"}\n' > /dev/termination-log
  exit "$RESTIC_EXIT_SUCCESS"
fi

if ! restic -r "$RESTIC_REPOSITORY" cat config >/dev/null 2>&1; then
  printf '{"version":1,"stage":"bootstrap-probe","outcome":"failed","probeStatus":"failed","detail":"repository config could not be read"}\n' > /dev/termination-log
  exit "$RESTIC_EXIT_FAILURE"
fi

IS_EMPTY=true
if [ -d /data ]; then
  FILE_COUNT=$(find /data -mindepth 1 -maxdepth 1 ! -name 'lost+found' | wc -l)
  if [ "$FILE_COUNT" -ne 0 ]; then
    IS_EMPTY=false
  fi
fi

if [ "$IS_EMPTY" = "true" ]; then
  printf '{"version":1,"stage":"bootstrap-probe","outcome":"succeeded","probeStatus":"eligible"}\n' > /dev/termination-log
  exit "$RESTIC_EXIT_SUCCESS"
fi

printf '{"version":1,"stage":"bootstrap-probe","outcome":"needs-attention","probeStatus":"safety-lock-rejected"}\n' > /dev/termination-log
exit "$RESTIC_EXIT_REPOSITORY_EXISTS_NOT_EMPTY"
