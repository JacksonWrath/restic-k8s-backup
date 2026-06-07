#!/usr/bin/env bash

set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/../.." && pwd)"

profile="${MINIKUBE_PROFILE:-minikube}"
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

rendered_manifest="${RENDERED_MANIFEST_PATH:-$(mktemp "${TMPDIR:-/tmp}/restic-k8s-backup-minikube-XXXXXX.json")}"

cleanup() {
  if [[ -z "${RENDERED_MANIFEST_PATH:-}" ]]; then
    rm -f "${rendered_manifest}"
  fi
}
trap cleanup EXIT

log() {
  printf '\n[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*"
}

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    printf 'Missing required command: %s\n' "$1" >&2
    exit 1
  fi
}

render_manifest() {
  if ! command -v jsonnet >/dev/null 2>&1; then
    printf 'Missing required command: jsonnet\n' >&2
    exit 1
  fi

  jsonnet --ext-str imageTag="${image_tag}" "${script_dir}/deploy.jsonnet" > "${rendered_manifest}"
}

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

run_restore_validation() {
  local sentinel_path="/data/configs/restore-check.txt"
  local restored_sentinel_path="/target/data/configs/restore-check.txt"

  log "Running restore validation"
  kubectl delete job restore-job-test -n "${namespace}" --ignore-not-found
  kubectl delete pod restore-validator -n "${namespace}" --ignore-not-found
  kubectl delete pvc mock-app-restore-pvc -n "${namespace}" --ignore-not-found

  kubectl apply -f "${script_dir}/local-restore-test.yaml"
  kubectl wait -n "${namespace}" --for=condition=complete --timeout="${job_timeout}" job/restore-job-test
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

  kubectl exec -n "${namespace}" restore-validator -- test -s /target/data/logs/app.log
  kubectl exec -n "${namespace}" restore-validator -- test -f /target/data/configs/settings.conf

  log "Restore validation passed"
}

for cmd in minikube kubectl docker; do
  require_cmd "${cmd}"
done

log "Starting minikube profile ${profile}"
minikube start --profile="${profile}" --driver="${driver}" --cpus="${cpus}" --memory="${memory}"
kubectl config use-context "${profile}" >/dev/null

log "Enabling snapshot support"
minikube addons enable volumesnapshots --profile="${profile}"
minikube addons enable csi-hostpath-driver --profile="${profile}"

log "Waiting for CSI snapshot resources"
kubectl wait --for=condition=Established --timeout=180s crd/volumesnapshots.snapshot.storage.k8s.io
wait_for_jsonpath "storageclass/csi-hostpath-sc" '{.metadata.name}' 'csi-hostpath-sc'

log "Applying test fixtures"
kubectl apply -f "${script_dir}/csi-hostpath-snapshotclass.yaml"
kubectl apply -f "${script_dir}/local-nfs-simulation.yaml"
kubectl apply -f "${script_dir}/restic-secret.yaml"
kubectl delete pod mock-app -n "${namespace}" --ignore-not-found --wait=true
kubectl apply -f "${script_dir}/mock-app.yaml"

kubectl wait -n "${namespace}" --for=jsonpath='{.status.phase}'=Bound --timeout=180s pvc/global-nfs-pvc
kubectl wait -n "${namespace}" --for=jsonpath='{.status.phase}'=Bound --timeout=180s pvc/mock-app-pvc
kubectl wait -n "${namespace}" --for=condition=Ready --timeout=180s pod/mock-app

log "Building ${image_ref}"
docker build -t "${image_ref}" "${repo_root}"

log "Loading image into minikube"
minikube image load --profile="${profile}" "${image_ref}"

log "Rendering deployment manifest"
render_manifest
kubectl apply -f "${rendered_manifest}"

log "Resetting previous run markers"
kubectl annotate pvc -n "${namespace}" mock-app-pvc \
  backup.restic.io/last-backup-run- \
  backup.restic.io/last-backup-status- >/dev/null 2>&1 || true

job_name="${job_prefix}-$(date '+%Y%m%d%H%M%S')"
log "Creating one-off backup job ${job_name}"
kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${job_name}"
wait_for_job_pod "${job_name}"
kubectl wait -n "${namespace}" --for=condition=complete --timeout="${job_timeout}" "job/${job_name}"

log "Backup job logs"
kubectl logs -n "${namespace}" "job/${job_name}" -c backup-orchestrator

log "Verifying backup annotations"
wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-backup-run}' "${job_name}"
wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-backup-status}' 'Succeeded'

if [[ "${run_restore_test}" == "1" ]]; then
  run_restore_validation
fi

log "Cleaning up Kubernetes test resources"
kubectl delete -f "${script_dir}/restore-validator.yaml" --ignore-not-found
kubectl delete -f "${script_dir}/local-restore-test.yaml" --ignore-not-found
kubectl delete -f "${rendered_manifest}" --ignore-not-found
kubectl delete -f "${script_dir}/mock-app.yaml" --ignore-not-found
kubectl delete -f "${script_dir}/restic-secret.yaml" --ignore-not-found
kubectl delete -f "${script_dir}/local-nfs-simulation.yaml" --ignore-not-found
kubectl delete -f "${script_dir}/csi-hostpath-snapshotclass.yaml" --ignore-not-found

# Delete any leftover jobs/PVCs/snapshots created during the backup run
kubectl delete jobs -n "${namespace}" -l "backup.restic.io/orchestrated-by=${job_name}" --ignore-not-found
kubectl delete pvc -n "${namespace}" -l "backup.restic.io/orchestrated-by=${job_name}" --ignore-not-found
kubectl delete volumesnapshot -n "${namespace}" -l "backup.restic.io/orchestrated-by=${job_name}" --ignore-not-found

log "Minikube test run completed successfully"
printf 'Job name: %s\n' "${job_name}"
