#!/usr/bin/env bash

set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/../../.." && pwd)"

profile="${MINIKUBE_PROFILE:-restic-e2e-test}"
driver="${MINIKUBE_DRIVER:-docker}"
cpus="${MINIKUBE_CPUS:-3}"
memory="${MINIKUBE_MEMORY:-4096}"
namespace="default"
image_repo="${IMAGE_REPO:-homelab/backup-orchestrator}"
image_tag="${IMAGE_TAG:-local}"
image_ref="${image_repo}:${image_tag}"
job_prefix="${JOB_PREFIX:-manual-test-run}"
job_timeout="${JOB_TIMEOUT:-10m}"
run_restore_test="${RUN_RESTORE_TEST:-1}"
restore_verification_interval="${RESTORE_VERIFICATION_INTERVAL:-1s}"

# No temporary manifest files required since we use Tanka

log() {
  printf '\n[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*"
}

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    printf 'Missing required command: %s\n' "$1" >&2
    exit 1
  fi
}

ensure_minikube_running() {
  local status_output
  status_output="$(minikube status --profile="${profile}" 2>/dev/null || true)"

  if grep -q 'host: Running' <<<"${status_output}" &&
    grep -q 'kubelet: Running' <<<"${status_output}" &&
    grep -q 'apiserver: Running' <<<"${status_output}"; then
    log "Minikube profile ${profile} already running; skipping start"
    kubectl config use-context "${profile}" >/dev/null 2>&1 || true
    return 0
  fi

  log "Starting minikube profile ${profile}"
  minikube start --profile="${profile}" --driver="${driver}" --cpus="${cpus}" --memory="${memory}"
  kubectl config use-context "${profile}" >/dev/null 2>&1 || true
}

# No render_manifest function needed; Tanka handles deployment directly

wait_for_jsonpath() {
  local description="$1"
  local jsonpath="$2"
  local expected="$3"
  local timeout_seconds="${4:-180}"
  local interval_seconds=5
  local elapsed=0

  while true; do
    local current
    current="$(kubectl get ${description} -o "jsonpath=${jsonpath}" 2>/dev/null || true)"
    if [[ "${current}" == "${expected}" ]]; then
      return 0
    fi

    if (( elapsed >= timeout_seconds )); then
      printf 'Timed out waiting for %s to reach %s (last value: %s)\n' "${description}" "${expected}" "${current}" >&2
      return 1
    fi

    sleep "${interval_seconds}"
    elapsed=$((elapsed + interval_seconds))
  done
}

wait_for_job_pod() {
  local job_name="$1"
  local timeout_seconds="${2:-180}"
  local interval_seconds=3
  local elapsed=0

  while true; do
    if kubectl get pods -n "${namespace}" -l "job-name=${job_name}" -o name | grep -q .; then
      return 0
    fi

    if (( elapsed >= timeout_seconds )); then
      printf 'Timed out waiting for pod from job %s\n' "${job_name}" >&2
      return 1
    fi

    sleep "${interval_seconds}"
    elapsed=$((elapsed + interval_seconds))
  done
}

start_job_log_stream() {
  local job_name="$1"

  (
    if ! wait_for_job_pod "${job_name}" 300; then
      exit 0
    fi

    printf '\n===== Live logs: job/%s =====\n' "${job_name}" >&2
    kubectl logs -n "${namespace}" -f "job/${job_name}" --all-containers=true >&2 || true
  ) &

  printf '%s\n' "$!"
}

stop_job_log_stream() {
  local stream_pid="${1:-}"
  if [[ -z "${stream_pid}" ]]; then
    return
  fi

  kill "${stream_pid}" >/dev/null 2>&1 || true
  wait "${stream_pid}" >/dev/null 2>&1 || true
}

dump_job_debug() {
  local job_name="$1"

  printf '\n===== Debug: job/%s =====\n' "${job_name}" >&2
  kubectl get job -n "${namespace}" "${job_name}" -o wide >&2 || true
  kubectl describe job -n "${namespace}" "${job_name}" >&2 || true

  local pods
  pods="$(kubectl get pods -n "${namespace}" -l "job-name=${job_name}" -o name 2>/dev/null || true)"
  if [[ -z "${pods}" ]]; then
    printf 'No pods found for job/%s\n' "${job_name}" >&2
    return
  fi

  while IFS= read -r pod_ref; do
    [[ -z "${pod_ref}" ]] && continue
    printf '\n----- %s -----\n' "${pod_ref}" >&2
    kubectl get -n "${namespace}" "${pod_ref}" -o wide >&2 || true
    kubectl describe -n "${namespace}" "${pod_ref}" >&2 || true
    kubectl logs -n "${namespace}" "${pod_ref}" --all-containers=true >&2 || true
    kubectl logs -n "${namespace}" "${pod_ref}" --all-containers=true --previous >&2 || true
  done <<<"${pods}"
}

dump_labelled_resource_debug() {
  local kind="$1"
  local selector="$2"

  printf '\n===== Debug: %s selector=%s =====\n' "${kind}" "${selector}" >&2
  kubectl get "${kind}" -n "${namespace}" -l "${selector}" -o wide >&2 || true
}

wait_for_job_condition() {
  local job_name="$1"
  local condition="$2"
  local timeout="${3:-${job_timeout}}"
  local stream_pid=""

  stream_pid="$(start_job_log_stream "${job_name}")"

  if ! kubectl wait -n "${namespace}" --for="condition=${condition}" --timeout="${timeout}" "job/${job_name}"; then
    stop_job_log_stream "${stream_pid}"
    printf 'Timed out waiting for job/%s condition=%s\n' "${job_name}" "${condition}" >&2
    dump_job_debug "${job_name}"
    return 1
  fi

  stop_job_log_stream "${stream_pid}"
}

reset_test_resources() {
  log "Resetting leftover test resources"
  kubectl delete jobs -n "${namespace}" -l 'app=backup-orchestrator' --ignore-not-found
  kubectl delete jobs -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc' --ignore-not-found
  kubectl delete pods -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc' --ignore-not-found --now
  kubectl delete pod mock-app -n "${namespace}" --ignore-not-found --now
  kubectl delete pod restore-validator -n "${namespace}" --ignore-not-found --now
  kubectl delete pod r6-active-seeder r6-inventory-observer -n "${namespace}" --ignore-not-found --now
  kubectl delete pod r8-compatible-cleanup r8-incompatible-cleanup -n "${namespace}" --ignore-not-found --now
  kubectl delete pods -n "${namespace}" -l 'job-name=restore-job-test' --ignore-not-found --now
  kubectl delete job restore-job-test -n "${namespace}" --ignore-not-found
  kubectl delete jobs -n "${namespace}" -l 'app=restic-snapshot-inspection' --ignore-not-found
  kubectl delete secret backup-restic-credentials -n "${namespace}" --ignore-not-found

  kubectl patch pv local-nfs-pv -p '{"spec":{"claimRef":null}}' --type=merge 2>/dev/null || true

  kubectl delete volumesnapshot -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc' --ignore-not-found

  kubectl delete pvc -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc' --ignore-not-found
  kubectl delete pvc mock-app-restore-pvc -n "${namespace}" --ignore-not-found
  kubectl delete pvc r6-active-pvc r6-queued-pvc -n "${namespace}" --ignore-not-found
  kubectl delete pvc backup-nfs-pvc -n "${namespace}" --ignore-not-found
  kubectl delete pvc global-nfs-pvc -n "${namespace}" --ignore-not-found

  kubectl delete pv local-nfs-pv backup-nfs-pv-default --ignore-not-found

  minikube ssh --profile="${profile}" "sudo rm -rf /tmp/restic-nfs-test" || true
}

run_active_runner_inventory_validation() {
  local active_pvc="r6-active-pvc"
  local queued_pvc="r6-queued-pvc"
  local seeder_pod="r6-active-seeder"
  local observer_pod="r6-inventory-observer"
  local runner_job=""

  log "Running active-runner inventory validation"
  kubectl delete pod -n "${namespace}" "${seeder_pod}" "${observer_pod}" --ignore-not-found --now
  kubectl delete jobs -n "${namespace}" -l "backup.restic.io/source-pvc in (${active_pvc},${queued_pvc})" --ignore-not-found
  kubectl delete volumesnapshot -n "${namespace}" -l "backup.restic.io/source-pvc in (${active_pvc},${queued_pvc})" --ignore-not-found
  kubectl delete pvc -n "${namespace}" -l "backup.restic.io/source-pvc in (${active_pvc},${queued_pvc})" --ignore-not-found
  kubectl delete pvc -n "${namespace}" "${active_pvc}" "${queued_pvc}" --ignore-not-found
  kubectl label pvc -n "${namespace}" mock-app-pvc backup.restic.io/enabled=false --overwrite

  kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: ${active_pvc}
  namespace: ${namespace}
  labels:
    backup.restic.io/enabled: "true"
  annotations:
    backup.restic.io/restore-trigger: "latest"
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: csi-hostpath-sc
  resources:
    requests:
      storage: 1Gi
EOF
  kubectl wait -n "${namespace}" --for=jsonpath='{.status.phase}'=Bound --timeout=180s "pvc/${active_pvc}"

  kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${seeder_pod}
  namespace: ${namespace}
spec:
  restartPolicy: Never
  serviceAccountName: backup-orchestrator
  containers:
    - name: backup-orchestrator
      image: ${image_ref}
      imagePullPolicy: IfNotPresent
      args:
        - --namespace=${namespace}
        - --restic-secret-namespace=${namespace}
        - --nfs-server=127.0.0.1
        - --nfs-path=/tmp/restic-nfs-test
        - --nfs-csi-driver=hostPath
        - --default-snapshot-class=csi-hostpath-snapclass
        - --restic-secret-name=restic-repo-passwords
        - --restic-secret-key=default-password
        - --restic-image=invalid.example/r6-pending:never
        - --cluster-name=minikube
        - --max-concurrent-jobs=1
      env:
        - name: JOB_NAME
          value: ${seeder_pod}
        - name: POD_NAMESPACE
          valueFrom:
            fieldRef:
              fieldPath: metadata.namespace
        - name: RESTORE_VERIFICATION_INTERVAL
          value: ${restore_verification_interval}
EOF

  local elapsed=0
  while [[ -z "${runner_job}" && "${elapsed}" -lt 90 ]]; do
    runner_job="$(kubectl get jobs -n "${namespace}" -l "backup.restic.io/source-pvc=${active_pvc},backup.restic.io/stage=restore" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
    if [[ -n "${runner_job}" ]]; then
      break
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  if [[ -z "${runner_job}" ]]; then
    printf 'Seeder did not create the active restore runner for %s.\n' "${active_pvc}" >&2
    kubectl logs -n "${namespace}" "pod/${seeder_pod}" >&2 || true
    exit 1
  fi
  wait_for_job_pod "${runner_job}"
  if kubectl get job -n "${namespace}" "${runner_job}" -o jsonpath='{.status.conditions[*].type}' | grep -Eq 'Complete|Failed'; then
    printf 'Inventory fixture runner %s became terminal before restart validation.\n' "${runner_job}" >&2
    exit 1
  fi

  kubectl delete pod -n "${namespace}" "${seeder_pod}" --ignore-not-found --now
  kubectl label pvc -n "${namespace}" "${active_pvc}" backup.restic.io/enabled=false --overwrite
  kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: ${queued_pvc}
  namespace: ${namespace}
  labels:
    backup.restic.io/enabled: "true"
  annotations:
    backup.restic.io/snapshot-class: "csi-hostpath-snapclass"
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: csi-hostpath-sc
  resources:
    requests:
      storage: 1Gi
EOF
  kubectl wait -n "${namespace}" --for=jsonpath='{.status.phase}'=Bound --timeout=180s "pvc/${queued_pvc}"

  kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${observer_pod}
  namespace: ${namespace}
spec:
  restartPolicy: Never
  serviceAccountName: backup-orchestrator
  containers:
    - name: backup-orchestrator
      image: ${image_ref}
      imagePullPolicy: IfNotPresent
      args:
        - --namespace=${namespace}
        - --restic-secret-namespace=${namespace}
        - --nfs-server=127.0.0.1
        - --nfs-path=/tmp/restic-nfs-test
        - --nfs-csi-driver=hostPath
        - --default-snapshot-class=csi-hostpath-snapclass
        - --restic-secret-name=restic-repo-passwords
        - --restic-secret-key=default-password
        - --restic-image=restic/restic:0.18.1
        - --cluster-name=minikube
        - --max-concurrent-jobs=1
      env:
        - name: JOB_NAME
          value: ${observer_pod}
        - name: POD_NAMESPACE
          valueFrom:
            fieldRef:
              fieldPath: metadata.namespace
        - name: RESTORE_VERIFICATION_INTERVAL
          value: ${restore_verification_interval}
        - name: RUNNER_PENDING_TIMEOUT_TEST
          value: 5s
EOF

  elapsed=0
  while ! kubectl logs -n "${namespace}" "pod/${observer_pod}" 2>/dev/null | grep -q 'reattaching inventoried active runner'; do
    if (( elapsed >= 90 )); then
      printf 'Restarted orchestrator did not reattach the disabled PVC runner.\n' >&2
      kubectl logs -n "${namespace}" "pod/${observer_pod}" >&2 || true
      exit 1
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  if ! kubectl wait -n "${namespace}" --for=jsonpath='{.status.phase}'=Failed --timeout=60s "pod/${observer_pod}"; then
    printf 'Observer did not stop after the active runner Pending timeout.\n' >&2
    kubectl logs -n "${namespace}" "pod/${observer_pod}" >&2 || true
    exit 1
  fi
  if ! kubectl logs -n "${namespace}" "pod/${observer_pod}" 2>/dev/null | grep -q 'capacity remains reserved after non-terminal observation'; then
    printf 'Observer did not report that Pending runner capacity remained reserved.\n' >&2
    kubectl logs -n "${namespace}" "pod/${observer_pod}" >&2 || true
    exit 1
  fi
  for kind in jobs pvc volumesnapshot; do
    if kubectl get "${kind}" -n "${namespace}" -l "backup.restic.io/source-pvc=${queued_pvc}" -o name | grep -q .; then
      printf 'Queued PVC %s created %s while disabled PVC runner consumed the only slot.\n' "${queued_pvc}" "${kind}" >&2
      exit 1
    fi
  done
  kubectl get job -n "${namespace}" "${runner_job}" >/dev/null

  kubectl delete pod -n "${namespace}" "${observer_pod}" --ignore-not-found --now
  kubectl delete job -n "${namespace}" "${runner_job}" --ignore-not-found
  kubectl delete pvc -n "${namespace}" "${active_pvc}" "${queued_pvc}" --ignore-not-found
  kubectl label pvc -n "${namespace}" mock-app-pvc backup.restic.io/enabled=true --overwrite
  log "Active-runner inventory and Pending-observation validation passed"
}

run_nfs_cleanup_validation() {
  local compatible_cleanup_pod="r8-compatible-cleanup"
  local incompatible_cleanup_pod="r8-incompatible-cleanup"

  log "Running configuration-aware NFS cleanup validation"
  kubectl delete pod -n "${namespace}" "${compatible_cleanup_pod}" "${incompatible_cleanup_pod}" --ignore-not-found --now

  kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${compatible_cleanup_pod}
  namespace: ${namespace}
spec:
  restartPolicy: Never
  serviceAccountName: backup-orchestrator
  containers:
    - name: backup-orchestrator
      image: ${image_ref}
      imagePullPolicy: IfNotPresent
      args:
        - --cleanup-managed-resources
        - --namespace=${namespace}
        - --nfs-server=127.0.0.1
        - --nfs-path=/tmp/restic-nfs-test
        - --nfs-csi-driver=hostPath
EOF
  if ! kubectl wait -n "${namespace}" --for=jsonpath='{.status.phase}'=Succeeded --timeout="${job_timeout}" "pod/${compatible_cleanup_pod}"; then
    printf 'Explicit cleanup did not remove the compatible managed NFS pair.\n' >&2
    kubectl logs -n "${namespace}" "pod/${compatible_cleanup_pod}" >&2 || true
    exit 1
  fi
  if kubectl get pvc -n "${namespace}" backup-nfs-pvc >/dev/null 2>&1 ||
    kubectl get pv backup-nfs-pv-default >/dev/null 2>&1; then
    printf 'Compatible managed NFS resources remain after explicit cleanup.\n' >&2
    exit 1
  fi

  kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolume
metadata:
  name: backup-nfs-pv-default
  labels:
    backup.restic.io/managed-by: restic-backup-orchestrator
    backup.restic.io/orchestrated-by: restic-backup-orchestrator
    backup.restic.io/stage: nfs
    backup.restic.io/nfs-pv-name: backup-nfs-pv-default
    backup.restic.io/nfs-pvc-name: backup-nfs-pvc
spec:
  capacity:
    storage: 100Ti
  accessModes:
    - ReadWriteMany
  persistentVolumeReclaimPolicy: Retain
  storageClassName: manual
  volumeMode: Filesystem
  claimRef:
    namespace: ${namespace}
    name: backup-nfs-pvc
  hostPath:
    path: /tmp/restic-nfs-incompatible
    type: DirectoryOrCreate
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: backup-nfs-pvc
  namespace: ${namespace}
  labels:
    backup.restic.io/managed-by: restic-backup-orchestrator
    backup.restic.io/orchestrated-by: restic-backup-orchestrator
    backup.restic.io/stage: nfs
    backup.restic.io/nfs-pv-name: backup-nfs-pv-default
    backup.restic.io/nfs-pvc-name: backup-nfs-pvc
spec:
  accessModes:
    - ReadWriteMany
  resources:
    requests:
      storage: 100Ti
  storageClassName: manual
  volumeMode: Filesystem
  volumeName: backup-nfs-pv-default
EOF

  kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${incompatible_cleanup_pod}
  namespace: ${namespace}
spec:
  restartPolicy: Never
  serviceAccountName: backup-orchestrator
  containers:
    - name: backup-orchestrator
      image: ${image_ref}
      imagePullPolicy: IfNotPresent
      args:
        - --cleanup-managed-resources
        - --namespace=${namespace}
        - --nfs-server=127.0.0.1
        - --nfs-path=/tmp/restic-nfs-test
        - --nfs-csi-driver=hostPath
EOF
  if ! kubectl wait -n "${namespace}" --for=jsonpath='{.status.phase}'=Failed --timeout="${job_timeout}" "pod/${incompatible_cleanup_pod}"; then
    printf 'Explicit cleanup did not reject the incompatible managed NFS pair.\n' >&2
    kubectl logs -n "${namespace}" "pod/${incompatible_cleanup_pod}" >&2 || true
    exit 1
  fi
  local incompatible_logs
  incompatible_logs="$(kubectl logs -n "${namespace}" "pod/${incompatible_cleanup_pod}")"
  printf '%s\n' "${incompatible_logs}"
  if ! grep -q 'incompatible immutable configuration and was left untouched' <<<"${incompatible_logs}"; then
    printf 'Incompatible NFS cleanup failure was not actionable.\n' >&2
    exit 1
  fi
  kubectl get pvc -n "${namespace}" backup-nfs-pvc >/dev/null
  kubectl get pv backup-nfs-pv-default >/dev/null

  kubectl delete pod -n "${namespace}" "${compatible_cleanup_pod}" "${incompatible_cleanup_pod}" --ignore-not-found --now
  kubectl delete pvc -n "${namespace}" backup-nfs-pvc --ignore-not-found
  kubectl delete pv backup-nfs-pv-default --ignore-not-found
  log "Configuration-aware NFS cleanup validation passed"
}

delete_restore_validation_resources() {
  kubectl delete pods -n "${namespace}" -l 'job-name=restore-job-test' --ignore-not-found --now
  kubectl delete job restore-job-test -n "${namespace}" --ignore-not-found
  kubectl delete jobs -n "${namespace}" -l 'app=restic-snapshot-inspection' --ignore-not-found
  kubectl delete pod restore-validator -n "${namespace}" --ignore-not-found --now
  kubectl patch pv local-nfs-pv -p '{"spec":{"claimRef":null}}' --type=merge 2>/dev/null || true
  kubectl delete pvc mock-app-restore-pvc -n "${namespace}" --ignore-not-found
  kubectl delete pv local-nfs-pv --ignore-not-found
}

assert_restic_snapshot_discoverable() {
  local snapshot_id="$1"
  local inspection_job="restic-snapshot-inspection-${RANDOM}"

  kubectl apply -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: ${inspection_job}
  namespace: ${namespace}
  labels:
    app: restic-snapshot-inspection
spec:
  backoffLimit: 0
  template:
    metadata:
      labels:
        app: restic-snapshot-inspection
    spec:
      restartPolicy: Never
      containers:
        - name: restic
          image: restic/restic:0.18.1
          env:
            - name: RESTIC_REPOSITORY
              value: /mnt/restic-nfs/default-mock-app-pvc
            - name: RESTIC_SNAPSHOT_ID
              value: "${snapshot_id}"
            - name: RESTIC_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: restic-repo-passwords
                  key: default-password
          volumeMounts:
            - name: nfs-volume
              mountPath: /mnt/restic-nfs
          command: ["/bin/sh", "-c"]
          args:
            - |
              set -eu
              restic -r "\${RESTIC_REPOSITORY}" snapshots "\${RESTIC_SNAPSHOT_ID}" --json |
                grep -F "\"id\":\"\${RESTIC_SNAPSHOT_ID}\"" >/dev/null
      volumes:
        - name: nfs-volume
          persistentVolumeClaim:
            claimName: backup-nfs-pvc
EOF

  if ! wait_for_job_condition "${inspection_job}" "complete"; then
    printf 'Recorded restore snapshot ID is no longer discoverable: %s\n' "${snapshot_id}" >&2
    dump_job_debug "${inspection_job}"
    return 1
  fi
  kubectl delete job -n "${namespace}" "${inspection_job}" --ignore-not-found
}

run_restore_validation() {
  local sentinel_path="/data/configs/restore-check.txt"
  local restored_sentinel_path="/target/configs/restore-check.txt"

  log "Running restore validation"
  delete_restore_validation_resources

  kubectl apply -f "${script_dir}/local-restore-test.yaml"
  wait_for_job_condition "restore-job-test" "complete"
  kubectl logs -n "${namespace}" job/restore-job-test

  kubectl apply -f "${script_dir}/restore-validator.yaml"
  kubectl wait -n "${namespace}" --for=condition=Ready --timeout=180s pod/restore-validator

  if ! kubectl exec -n "${namespace}" mock-app -- test -f "${sentinel_path}"; then
    printf 'Source sentinel file is missing: %s\n' "${sentinel_path}" >&2
    exit 1
  fi

  if ! kubectl exec -n "${namespace}" restore-validator -- test -f "${restored_sentinel_path}"; then
    printf 'Restored sentinel file is missing: %s\n' "${restored_sentinel_path}" >&2
    exit 1
  fi

  local source_sentinel_hash
  local restored_sentinel_hash
  source_sentinel_hash="$(kubectl exec -n "${namespace}" mock-app -- sha256sum "${sentinel_path}" | awk '{print $1}')"
  restored_sentinel_hash="$(kubectl exec -n "${namespace}" restore-validator -- sha256sum "${restored_sentinel_path}" | awk '{print $1}')"

  if [[ "${source_sentinel_hash}" != "${restored_sentinel_hash}" ]]; then
    printf 'Restored sentinel file does not match the source snapshot marker.\n' >&2
    exit 1
  fi

  kubectl exec -n "${namespace}" restore-validator -- test -s /target/logs/app.log
  kubectl exec -n "${namespace}" restore-validator -- test -f /target/configs/settings.conf

  log "Restore validation passed"
  delete_restore_validation_resources
}

run_reconstruction_spec_validation() {
  local compatible_pipeline="r3-compatible"
  local compatible_snapshot="r3-compatible-snapshot"
  local compatible_job="${job_prefix}-r3-compatible-$(date '+%Y%m%d%H%M%S')"
  local incompatible_pipeline="r3-incompatible"
  local incompatible_snapshot="r3-incompatible-snapshot"
  local incompatible_source="r3-other-pvc"
  local incompatible_job="${job_prefix}-r3-incompatible-$(date '+%Y%m%d%H%M%S')"

  log "Running immutable reconstruction validation"
  kubectl delete volumesnapshot -n "${namespace}" "${compatible_snapshot}" "${incompatible_snapshot}" --ignore-not-found
  kubectl delete pvc -n "${namespace}" "${incompatible_source}" --ignore-not-found

  kubectl apply -f - <<EOF
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata:
  name: ${compatible_snapshot}
  namespace: ${namespace}
  labels:
    backup.restic.io/managed-by: restic-backup-orchestrator
    backup.restic.io/source-pvc: mock-app-pvc
    backup.restic.io/pipeline-id: ${compatible_pipeline}
    backup.restic.io/operation: backup
    backup.restic.io/stage: snapshot
    backup.restic.io/snapshot-name: ${compatible_snapshot}
  annotations:
    backup.restic.io/source-pvc-full: mock-app-pvc
    backup.restic.io/snapshot-name-full: ${compatible_snapshot}
spec:
  volumeSnapshotClassName: csi-hostpath-snapclass
  source:
    persistentVolumeClaimName: mock-app-pvc
EOF
  wait_for_jsonpath "volumesnapshot/${compatible_snapshot} -n ${namespace}" '{.status.readyToUse}' 'true'
  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${compatible_job}"
  wait_for_job_condition "${compatible_job}" "complete"
  local compatible_logs
  compatible_logs="$(kubectl logs -n "${namespace}" "job/${compatible_job}" -c backup-orchestrator)"
  printf '%s\n' "${compatible_logs}"
  if ! grep -q 'phase=snapshot-ready' <<<"${compatible_logs}"; then
    printf 'Compatible snapshot was not reconstructed as snapshot-ready work.\n' >&2
    exit 1
  fi
  if kubectl get volumesnapshot -n "${namespace}" "${compatible_snapshot}" >/dev/null 2>&1; then
    printf 'Compatible reconstructed pipeline was not finalized and cleaned.\n' >&2
    exit 1
  fi

  kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: ${incompatible_source}
  namespace: ${namespace}
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: csi-hostpath-sc
  resources:
    requests:
      storage: 1Gi
---
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata:
  name: ${incompatible_snapshot}
  namespace: ${namespace}
  labels:
    backup.restic.io/managed-by: restic-backup-orchestrator
    backup.restic.io/source-pvc: mock-app-pvc
    backup.restic.io/pipeline-id: ${incompatible_pipeline}
    backup.restic.io/operation: backup
    backup.restic.io/stage: snapshot
    backup.restic.io/snapshot-name: ${incompatible_snapshot}
  annotations:
    backup.restic.io/source-pvc-full: mock-app-pvc
    backup.restic.io/snapshot-name-full: ${incompatible_snapshot}
spec:
  volumeSnapshotClassName: csi-hostpath-snapclass
  source:
    persistentVolumeClaimName: ${incompatible_source}
EOF
  kubectl wait -n "${namespace}" --for=jsonpath='{.status.phase}'=Bound --timeout=180s "pvc/${incompatible_source}"
  kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${incompatible_job}
  namespace: ${namespace}
  labels:
    app: backup-orchestrator-r3-reconstruction
    backup.restic.io/source-pvc: mock-app-pvc
spec:
  restartPolicy: Never
  serviceAccountName: backup-orchestrator
  containers:
    - name: backup-orchestrator
      image: ${image_ref}
      imagePullPolicy: IfNotPresent
      args:
        - --restic-secret-namespace=${namespace}
        - --nfs-server=127.0.0.1
        - --nfs-path=/tmp/restic-nfs-test
        - --nfs-csi-driver=hostPath
        - --default-snapshot-class=csi-hostpath-snapclass
        - --restic-secret-name=restic-repo-passwords
        - --restic-secret-key=default-password
        - --restic-image=restic/restic:0.18.1
        - --cluster-name=minikube
        - --max-concurrent-jobs=3
      env:
        - name: JOB_NAME
          value: ${incompatible_job}
        - name: POD_NAMESPACE
          valueFrom:
            fieldRef:
              fieldPath: metadata.namespace
        - name: RESTORE_VERIFICATION_INTERVAL
          value: ${restore_verification_interval}
EOF
  if ! kubectl wait -n "${namespace}" --for=jsonpath='{.status.phase}'=Failed --timeout="${job_timeout}" "pod/${incompatible_job}"; then
    printf 'Metadata-correct snapshot with the wrong source PVC was not rejected.\n' >&2
    kubectl describe pod -n "${namespace}" "${incompatible_job}" >&2 || true
    exit 1
  fi
  local incompatible_logs
  incompatible_logs="$(kubectl logs -n "${namespace}" "pod/${incompatible_job}" -c backup-orchestrator)"
  printf '%s\n' "${incompatible_logs}"
  if ! grep -q 'VolumeSnapshot source PVC' <<<"${incompatible_logs}"; then
    printf 'Wrong-source reconstruction failure was not actionable.\n' >&2
    exit 1
  fi
  kubectl delete pod -n "${namespace}" "${incompatible_job}" --ignore-not-found --now
  kubectl get volumesnapshot -n "${namespace}" "${incompatible_snapshot}" >/dev/null
  if kubectl get pvc -n "${namespace}" -l "backup.restic.io/pipeline-id=${incompatible_pipeline}" -o name | grep -q .; then
    printf 'Wrong-source reconstruction unexpectedly created a derived PVC.\n' >&2
    exit 1
  fi
  if kubectl get jobs -n "${namespace}" -l "backup.restic.io/pipeline-id=${incompatible_pipeline}" -o name | grep -q .; then
    printf 'Wrong-source reconstruction unexpectedly created a runner Job.\n' >&2
    exit 1
  fi

  kubectl delete volumesnapshot -n "${namespace}" "${incompatible_snapshot}" --ignore-not-found
  kubectl delete pvc -n "${namespace}" "${incompatible_source}" --ignore-not-found
  log "Immutable reconstruction validation passed"
}

run_finalized_cleanup_reconstruction() {
  local finalized_pipeline
  finalized_pipeline="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-attempt-pipeline-id}')"
  local partial_snapshot="r4-finalized-snapshot"
  local cleanup_job="${job_prefix}-r4-cleanup-$(date '+%Y%m%d%H%M%S')"

  if [[ -z "${finalized_pipeline}" ]]; then
    printf 'Successful backup did not record a durable pipeline identity.\n' >&2
    exit 1
  fi

  log "Running durable-finalization partial-cleanup reconstruction"
  kubectl delete volumesnapshot -n "${namespace}" "${partial_snapshot}" --ignore-not-found
  kubectl apply -f - <<EOF
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata:
  name: ${partial_snapshot}
  namespace: ${namespace}
  labels:
    backup.restic.io/managed-by: restic-backup-orchestrator
    backup.restic.io/source-pvc: mock-app-pvc
    backup.restic.io/pipeline-id: ${finalized_pipeline}
    backup.restic.io/operation: backup
    backup.restic.io/stage: snapshot
    backup.restic.io/snapshot-name: ${partial_snapshot}
  annotations:
    backup.restic.io/source-pvc-full: mock-app-pvc
    backup.restic.io/snapshot-name-full: ${partial_snapshot}
spec:
  volumeSnapshotClassName: csi-hostpath-snapclass
  source:
    persistentVolumeClaimName: mock-app-pvc
EOF
  wait_for_jsonpath "volumesnapshot/${partial_snapshot} -n ${namespace}" '{.status.readyToUse}' 'true'

  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${cleanup_job}"
  wait_for_job_condition "${cleanup_job}" "complete"
  local cleanup_logs
  cleanup_logs="$(kubectl logs -n "${namespace}" "job/${cleanup_job}" -c backup-orchestrator)"
  printf '%s\n' "${cleanup_logs}"
  if ! grep -q 'phase=cleanup-only' <<<"${cleanup_logs}"; then
    printf 'Durably finalized partial pipeline was not reconstructed as cleanup-only.\n' >&2
    exit 1
  fi
  if ! grep -q 'resuming cleanup for durably finalized pipeline' <<<"${cleanup_logs}"; then
    printf 'Durably finalized partial pipeline did not enter resumed cleanup.\n' >&2
    exit 1
  fi
  if kubectl get volumesnapshot -n "${namespace}" "${partial_snapshot}" >/dev/null 2>&1; then
    printf 'Durably finalized partial pipeline left its VolumeSnapshot behind.\n' >&2
    exit 1
  fi
  if kubectl get pvc -n "${namespace}" -l "backup.restic.io/pipeline-id=${finalized_pipeline}" -o name | grep -q .; then
    printf 'Cleanup-only reconstruction unexpectedly created a derived PVC.\n' >&2
    exit 1
  fi
  if kubectl get jobs -n "${namespace}" -l "backup.restic.io/pipeline-id=${finalized_pipeline}" -o name | grep -q .; then
    printf 'Cleanup-only reconstruction unexpectedly created a Restic runner.\n' >&2
    exit 1
  fi
  log "Durable-finalization partial-cleanup reconstruction passed"
}

run_orchestrator_failure_validation() {
  local failure_job_name="${job_prefix}-verify-fail-$(date '+%Y%m%d%H%M%S')"

  log "Running orchestrator restore verification failure validation"
  delete_restore_validation_resources
  tk apply "${script_dir}" \
    --ext-str imageTag="${image_tag}" \
    --ext-str restoreVerificationInterval="${restore_verification_interval}" \
    --ext-str forceVerificationFailure="true" \
    --ext-str restoreOnly="false" \
    --auto-approve=always
  kubectl annotate pvc -n "${namespace}" mock-app-pvc \
    backup.restic.io/last-restore-validation-timestamp- >/dev/null 2>&1 || true

  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${failure_job_name}"
  wait_for_job_pod "${failure_job_name}"

  if ! wait_for_job_condition "${failure_job_name}" "failed"; then
    printf 'Timed out waiting for orchestrator job %s to fail during restore verification.\n' "${failure_job_name}" >&2
    dump_labelled_resource_debug "jobs" 'backup.restic.io/stage=verify,backup.restic.io/source-pvc=mock-app-pvc'
    dump_labelled_resource_debug "pods" 'backup.restic.io/source-pvc=mock-app-pvc'
    dump_labelled_resource_debug "pvc" 'backup.restic.io/source-pvc=mock-app-pvc'
    dump_labelled_resource_debug "volumesnapshot" 'backup.restic.io/source-pvc=mock-app-pvc'
    exit 1
  fi
  local failure_logs
  failure_logs="$(kubectl logs -n "${namespace}" "job/${failure_job_name}" -c backup-orchestrator)"
  printf '%s\n' "${failure_logs}"

  if ! grep -q "restore verification failed" <<<"${failure_logs}"; then
    printf 'Expected orchestrator logs to contain restore verification failure details.\n' >&2
    dump_job_debug "${failure_job_name}"
    exit 1
  fi
  if ! grep -q "backup run failed" <<<"${failure_logs}"; then
    printf 'Expected orchestrator logs to report overall job failure.\n' >&2
    dump_job_debug "${failure_job_name}"
    exit 1
  fi
  if grep -q "failed to clean up static NFS volumes" <<<"${failure_logs}" || grep -q "timeout waiting" <<<"${failure_logs}"; then
    printf 'Orchestrator encountered an unexpected cleanup failure or timeout during verification failure test.\n' >&2
    dump_job_debug "${failure_job_name}"
    exit 1
  fi

  local verify_pod_exit_code
  verify_pod_exit_code="$(kubectl get pod -n "${namespace}" -l 'backup.restic.io/stage=verify,backup.restic.io/source-pvc=mock-app-pvc' -o jsonpath='{.items[0].status.containerStatuses[0].state.terminated.exitCode}' 2>/dev/null || true)"
  if [[ "${verify_pod_exit_code}" != "42" ]]; then
    printf 'Expected verify-job pod container to terminate with exit code 42 (diff mismatch), got exitCode=%s\n' "${verify_pod_exit_code}" >&2
    dump_job_debug "${failure_job_name}"
    exit 1
  fi

  kubectl get job -n "${namespace}" -l 'backup.restic.io/stage=verify,backup.restic.io/source-pvc=mock-app-pvc' -o name | grep -q .
  kubectl get job -n "${namespace}" -l 'backup.restic.io/stage=backup,backup.restic.io/source-pvc=mock-app-pvc' -o name | grep -q .
  kubectl get pvc -n "${namespace}" -l 'backup.restic.io/stage=verify-restore,backup.restic.io/source-pvc=mock-app-pvc' -o name | grep -q .
  kubectl get pvc -n "${namespace}" -l 'backup.restic.io/stage=clone,backup.restic.io/source-pvc=mock-app-pvc' -o name | grep -q .
  kubectl get volumesnapshot -n "${namespace}" -l 'backup.restic.io/stage=snapshot,backup.restic.io/source-pvc=mock-app-pvc' -o name | grep -q .

  log "Orchestrator restore verification failure validation passed"
  delete_restore_validation_resources
}

run_auto_restore_validation() {
  log "Running auto-restore validation on empty PVC"
  delete_restore_validation_resources
  kubectl delete pod mock-app -n "${namespace}" --ignore-not-found --grace-period=0 --force
  kubectl delete pvc mock-app-pvc -n "${namespace}" --ignore-not-found

  kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: mock-app-pvc
  namespace: default
  labels:
    backup.restic.io/enabled: "true"
  annotations:
    backup.restic.io/snapshot-class: "csi-hostpath-snapclass"
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: csi-hostpath-sc
  resources:
    requests:
      storage: 1Gi
EOF

  kubectl wait -n "${namespace}" --for=jsonpath='{.status.phase}'=Bound --timeout=180s pvc/mock-app-pvc

  local auto_restore_job_name="${job_prefix}-auto-restore-$(date '+%Y%m%d%H%M%S')"
  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${auto_restore_job_name}"
  wait_for_job_pod "${auto_restore_job_name}"

  if ! wait_for_job_condition "${auto_restore_job_name}" "complete"; then
    printf 'Timed out waiting for auto-restore job %s to complete.\n' "${auto_restore_job_name}" >&2
    dump_job_debug "${auto_restore_job_name}"
    exit 1
  fi

  local logs
  logs="$(kubectl logs -n "${namespace}" "job/${auto_restore_job_name}" -c backup-orchestrator)"
  printf '%s\n' "${logs}"

  if ! grep -q "safety lock triggered: repository exists and PVC is empty. Launching auto-restore..." <<<"${logs}"; then
    printf 'Expected orchestrator logs to contain safety lock and auto-restore trigger.\n' >&2
    exit 1
  fi

  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-restore-status}' 'Succeeded'
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-restore-operation}' 'bootstrap-restore'
  local backup_status
  backup_status="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-status}')"
  if [[ -n "${backup_status}" ]]; then
    printf 'Auto-restore must not stamp backup success, got last-backup-status=%s\n' "${backup_status}" >&2
    exit 1
  fi
  local restore_snap
  restore_snap="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-restore-snapshot}')"
  if [[ -z "${restore_snap}" ]]; then
    printf 'Expected last-restore-snapshot annotation to be set.\n' >&2
    exit 1
  fi
  assert_restic_snapshot_discoverable "${restore_snap}"

  kubectl apply -f "${script_dir}/mock-app.yaml"
  kubectl wait -n "${namespace}" --for=condition=Ready --timeout=180s pod/mock-app

  if ! kubectl exec -n "${namespace}" mock-app -- test -f "/data/configs/restore-check.txt"; then
    printf 'Auto-restored sentinel file is missing in mock-app!\n' >&2
    exit 1
  fi
  if kubectl exec -n "${namespace}" mock-app -- test -e "/data/data/configs/restore-check.txt"; then
    printf 'Auto-restore recreated an unexpected nested /data directory.\n' >&2
    exit 1
  fi

  log "Auto-restore validation passed"
  delete_restore_validation_resources
}

run_restore_only_probe_validation() {
  local missing_pvc="restore-only-missing-pvc"

  log "Running restore-only bootstrap probe validation"
  tk apply "${script_dir}" \
    --ext-str imageTag="${image_tag}" \
    --ext-str restoreVerificationInterval="${restore_verification_interval}" \
    --ext-str forceVerificationFailure="false" \
    --ext-str restoreOnly="true" \
    --auto-approve=always

  kubectl delete pvc -n "${namespace}" "${missing_pvc}" --ignore-not-found
  kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: ${missing_pvc}
  namespace: ${namespace}
  labels:
    backup.restic.io/enabled: "true"
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: csi-hostpath-sc
  resources:
    requests:
      storage: 1Gi
EOF

  local missing_job_name="${job_prefix}-restore-only-missing-$(date '+%Y%m%d%H%M%S')"
  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${missing_job_name}"
  wait_for_job_condition "${missing_job_name}" "complete"
  wait_for_jsonpath "pvc/${missing_pvc} -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-attempt-operation}' 'bootstrap-probe'
  wait_for_jsonpath "pvc/${missing_pvc} -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-attempt-status}' 'RepositoryMissing'

  local missing_backup_status
  missing_backup_status="$(kubectl get pvc "${missing_pvc}" -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-status}')"
  if [[ -n "${missing_backup_status}" ]]; then
    printf 'Missing-repository probe must not stamp backup success, got last-backup-status=%s\n' "${missing_backup_status}" >&2
    exit 1
  fi
  if minikube ssh --profile="${profile}" "test -e /tmp/restic-nfs-test/${namespace}-${missing_pvc}/config"; then
    printf 'Restore-only probe unexpectedly initialized repository for PVC %s.\n' "${missing_pvc}" >&2
    exit 1
  fi
  if kubectl get jobs -n "${namespace}" -l "backup.restic.io/source-pvc=${missing_pvc}" -o name | grep -q .; then
    printf 'Missing-repository probe left a runner Job or started a restore.\n' >&2
    exit 1
  fi
  kubectl delete pvc -n "${namespace}" "${missing_pvc}" --ignore-not-found

  kubectl annotate pvc -n "${namespace}" mock-app-pvc \
    backup.restic.io/last-backup-run- \
    backup.restic.io/last-backup-timestamp- \
    backup.restic.io/last-backup-status- \
    backup.restic.io/last-backup-snapshot- \
    backup.restic.io/last-restore-timestamp- \
    backup.restic.io/last-restore-status- \
    backup.restic.io/last-restore-snapshot- \
    backup.restic.io/last-restore-operation- >/dev/null 2>&1 || true

  tk apply "${script_dir}" \
    --ext-str imageTag="${image_tag}" \
    --ext-str restoreVerificationInterval="${restore_verification_interval}" \
    --ext-str forceVerificationFailure="true" \
    --ext-str restoreOnly="true" \
    --auto-approve=always

  local safety_job_name="${job_prefix}-restore-only-safety-$(date '+%Y%m%d%H%M%S')"
  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${safety_job_name}"
  if ! wait_for_job_condition "${safety_job_name}" "failed"; then
    printf 'Restore-only safety probe did not reject the non-empty PVC.\n' >&2
    dump_job_debug "${safety_job_name}"
    exit 1
  fi
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-attempt-operation}' 'bootstrap-probe'
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-attempt-status}' 'SafetyLockRejected'
  if kubectl get jobs -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc,backup.restic.io/stage=restore' -o name | grep -q .; then
    printf 'Restore-only safety rejection unexpectedly started a restore Job.\n' >&2
    exit 1
  fi

  tk apply "${script_dir}" \
    --ext-str imageTag="${image_tag}" \
    --ext-str restoreVerificationInterval="${restore_verification_interval}" \
    --ext-str forceVerificationFailure="false" \
    --ext-str restoreOnly="false" \
    --auto-approve=always
  log "Restore-only bootstrap probe validation passed"
}

run_manual_restore_trigger_validation() {
  log "Running manual-restore-trigger validation"
  delete_restore_validation_resources
  kubectl delete pod mock-app -n "${namespace}" --ignore-not-found --grace-period=0 --force
  kubectl delete pvc mock-app-pvc -n "${namespace}" --ignore-not-found

  kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: mock-app-pvc
  namespace: default
  labels:
    backup.restic.io/enabled: "true"
  annotations:
    backup.restic.io/snapshot-class: "csi-hostpath-snapclass"
    backup.restic.io/restore-trigger: "latest"
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: csi-hostpath-sc
  resources:
    requests:
      storage: 1Gi
EOF

  kubectl wait -n "${namespace}" --for=jsonpath='{.status.phase}'=Bound --timeout=180s pvc/mock-app-pvc

  tk apply "${script_dir}" \
    --ext-str imageTag="${image_tag}" \
    --ext-str restoreVerificationInterval="${restore_verification_interval}" \
    --ext-str forceVerificationFailure="false" \
    --ext-str restoreOnly="true" \
    --auto-approve=always

  local manual_restore_job_name="${job_prefix}-manual-restore-$(date '+%Y%m%d%H%M%S')"
  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${manual_restore_job_name}"
  wait_for_job_pod "${manual_restore_job_name}"

  if ! wait_for_job_condition "${manual_restore_job_name}" "complete"; then
    printf 'Timed out waiting for manual-restore job %s to complete.\n' "${manual_restore_job_name}" >&2
    dump_job_debug "${manual_restore_job_name}"
    exit 1
  fi

  local logs
  logs="$(kubectl logs -n "${namespace}" "job/${manual_restore_job_name}" -c backup-orchestrator)"
  printf '%s\n' "${logs}"

  if ! grep -q "restore Job completed successfully" <<<"${logs}"; then
    printf 'Expected orchestrator logs to contain successful restore job completion.\n' >&2
    exit 1
  fi

  local trigger_ann
  trigger_ann="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/restore-trigger}')"
  if [[ -n "${trigger_ann}" ]]; then
    printf 'Expected restore-trigger annotation to be removed, got: %s\n' "${trigger_ann}" >&2
    exit 1
  fi

  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-restore-status}' 'Succeeded'
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-restore-operation}' 'restore'
  local backup_status
  backup_status="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-status}')"
  if [[ -n "${backup_status}" ]]; then
    printf 'Manual restore must not stamp backup success, got last-backup-status=%s\n' "${backup_status}" >&2
    exit 1
  fi
  local restore_snap
  restore_snap="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-restore-snapshot}')"
  if [[ -z "${restore_snap}" ]]; then
    printf 'Expected last-restore-snapshot annotation to be set after manual restore.\n' >&2
    exit 1
  fi
  assert_restic_snapshot_discoverable "${restore_snap}"

  kubectl apply -f "${script_dir}/mock-app.yaml"
  kubectl wait -n "${namespace}" --for=condition=Ready --timeout=180s pod/mock-app

  if ! kubectl exec -n "${namespace}" mock-app -- test -f "/data/configs/restore-check.txt"; then
    printf 'Manually restored sentinel file is missing in mock-app!\n' >&2
    exit 1
  fi
  if kubectl exec -n "${namespace}" mock-app -- test -e "/data/data/configs/restore-check.txt"; then
    printf 'Manual restore recreated an unexpected nested /data directory.\n' >&2
    exit 1
  fi

  tk apply "${script_dir}" \
    --ext-str imageTag="${image_tag}" \
    --ext-str restoreVerificationInterval="${restore_verification_interval}" \
    --ext-str forceVerificationFailure="false" \
    --ext-str restoreOnly="false" \
    --auto-approve=always

  log "Manual-restore-trigger validation passed"
}

for cmd in minikube kubectl docker tk jb; do
  require_cmd "${cmd}"
done

ensure_minikube_running
kubectl config use-context "${profile}" >/dev/null

log "Installing Jsonnet dependencies"
(cd "${script_dir}/../.." && jb install)

log "Configuring Tanka environment for profile ${profile}"
tk env set "${script_dir}" --server-from-context="${profile}"

log "Enabling snapshot support"
minikube addons enable volumesnapshots --profile="${profile}"
minikube addons enable csi-hostpath-driver --profile="${profile}"

log "Waiting for CSI snapshot resources"
kubectl wait --for=condition=Established --timeout=180s crd/volumesnapshots.snapshot.storage.k8s.io
wait_for_jsonpath "storageclass/csi-hostpath-sc" '{.metadata.name}' 'csi-hostpath-sc'

log "Applying test fixtures"
reset_test_resources
kubectl apply -f "${script_dir}/csi-hostpath-snapshotclass.yaml"
kubectl apply -f "${script_dir}/restic-secret.yaml"
kubectl apply -f "${script_dir}/mock-app.yaml"

kubectl wait -n "${namespace}" --for=jsonpath='{.status.phase}'=Bound --timeout=180s pvc/mock-app-pvc
kubectl wait -n "${namespace}" --for=condition=Ready --timeout=180s pod/mock-app

log "Building ${image_ref}"
docker build -t "${image_ref}" "${repo_root}"

log "Loading image into minikube"
minikube image load --profile="${profile}" "${image_ref}"

log "Deploying orchestrator via Tanka"
tk apply "${script_dir}" \
  --ext-str imageTag="${image_tag}" \
  --ext-str restoreVerificationInterval="${restore_verification_interval}" \
  --ext-str forceVerificationFailure="false" \
  --ext-str restoreOnly="false" \
  --auto-approve=always

log "Resetting previous run markers"
kubectl annotate pvc -n "${namespace}" mock-app-pvc \
  backup.restic.io/last-backup-run- \
  backup.restic.io/last-backup-status- \
  backup.restic.io/last-restore-validation-timestamp- >/dev/null 2>&1 || true

job_name="${job_prefix}-$(date '+%Y%m%d%H%M%S')"
log "Creating one-off backup job ${job_name}"
kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${job_name}"
wait_for_job_pod "${job_name}"
if ! wait_for_job_condition "${job_name}" "complete"; then
  dump_labelled_resource_debug "jobs" 'backup.restic.io/source-pvc=mock-app-pvc'
  dump_labelled_resource_debug "pods" 'backup.restic.io/source-pvc=mock-app-pvc'
  dump_labelled_resource_debug "pvc" 'backup.restic.io/source-pvc=mock-app-pvc'
  dump_labelled_resource_debug "volumesnapshot" 'backup.restic.io/source-pvc=mock-app-pvc'
  exit 1
fi

log "Backup job logs"
kubectl logs -n "${namespace}" "job/${job_name}" -c backup-orchestrator

log "Verifying backup annotations"
wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-backup-run}' "${job_name}"
wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-backup-status}' 'Succeeded'
backup_snapshot_id="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-snapshot}')"
if [[ -z "${backup_snapshot_id}" ]]; then
  printf 'Expected last-backup-snapshot annotation to contain the exact Restic snapshot ID.\n' >&2
  exit 1
fi
assert_restic_snapshot_discoverable "${backup_snapshot_id}"
wait_for_jsonpath "secret/backup-restic-credentials -n ${namespace}" '{.metadata.labels.backup\.restic\.io/managed-by}' 'restic-backup-orchestrator'
wait_for_jsonpath "secret/backup-restic-credentials -n ${namespace}" '{.metadata.labels.backup\.restic\.io/stage}' 'credentials'
validation_timestamp="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-restore-validation-timestamp}')"
if [[ -z "${validation_timestamp}" ]]; then
  printf 'Expected restore verification timestamp annotation to be set.\n' >&2
  exit 1
fi

run_finalized_cleanup_reconstruction
run_reconstruction_spec_validation
run_active_runner_inventory_validation

if [[ "${run_restore_test}" == "1" ]]; then
  run_restore_validation
  run_restore_only_probe_validation
  run_auto_restore_validation
  run_manual_restore_trigger_validation
  run_orchestrator_failure_validation
fi

run_nfs_cleanup_validation

log "Cleaning up Kubernetes test resources"
delete_restore_validation_resources
kubectl delete secret backup-restic-credentials -n "${namespace}" --ignore-not-found --wait=false
kubectl delete pvc backup-nfs-pvc global-nfs-pvc -n "${namespace}" --ignore-not-found --wait=false
kubectl delete pv backup-nfs-pv-default --ignore-not-found --wait=false
kubectl delete jobs -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc' --ignore-not-found --wait=false
kubectl delete pods -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc' --ignore-not-found --wait=false
kubectl delete pvc -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc' --ignore-not-found --wait=false
kubectl delete volumesnapshot -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc' --ignore-not-found --wait=false
kubectl delete pod mock-app -n "${namespace}" --ignore-not-found --wait=false
kubectl delete pod mock-app -n "${namespace}" --ignore-not-found --grace-period=0 --force
kubectl delete -f "${script_dir}/restore-validator.yaml" --ignore-not-found --wait=false
kubectl delete -f "${script_dir}/local-restore-test.yaml" --ignore-not-found --wait=false
TANKA_DANGEROUS_ALLOW_REDIRECT=true tk show "${script_dir}" \
  --ext-str imageTag="${image_tag}" \
  --ext-str restoreVerificationInterval="${restore_verification_interval}" \
  --ext-str forceVerificationFailure="false" \
  --ext-str restoreOnly="false" | kubectl delete -f - --ignore-not-found --wait=false

TANKA_DANGEROUS_ALLOW_REDIRECT=true tk show "${script_dir}" \
  --ext-str imageTag="${image_tag}" \
  --ext-str restoreVerificationInterval="${restore_verification_interval}" \
  --ext-str forceVerificationFailure="true" \
  --ext-str restoreOnly="false" | kubectl delete -f - --ignore-not-found --wait=false
kubectl delete -f "${script_dir}/mock-app.yaml" --ignore-not-found --wait=false
kubectl delete -f "${script_dir}/restic-secret.yaml" --ignore-not-found --wait=false
kubectl delete -f "${script_dir}/local-nfs-simulation.yaml" --ignore-not-found --wait=false
kubectl delete -f "${script_dir}/csi-hostpath-snapshotclass.yaml" --ignore-not-found --wait=false

log "Minikube test run completed successfully"
printf 'Job name: %s\n' "${job_name}"
