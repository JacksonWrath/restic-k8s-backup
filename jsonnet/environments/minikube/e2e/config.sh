#!/usr/bin/env bash

e2e_dir="${e2e_dir:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)}"
script_dir="$(cd "${e2e_dir}/.." && pwd)"
repo_root="$(cd "${script_dir}/../../.." && pwd)"

profile="${MINIKUBE_PROFILE:-restic-e2e-test}"
driver="${MINIKUBE_DRIVER:-docker}"
cpus="${MINIKUBE_CPUS:-3}"
memory="${MINIKUBE_MEMORY:-4096}"
namespace="default"
image_repo="${IMAGE_REPO:-homelab/backup-orchestrator}"
image_tag="${IMAGE_TAG:-local}"
image_ref="${image_repo}:${image_tag}"
loaded_image_id=""
job_prefix="${JOB_PREFIX:-manual-test-run}"
job_timeout="${JOB_TIMEOUT:-10m}"
# Exact repository-HEAD recovery is introduced in Phase 6. Keep the legacy
# raw-latest restore scenarios available for that cutover work, but do not run
# them in the Phase 3 acceptance suite by default.
run_restore_test="${RUN_RESTORE_TEST:-0}"
restore_verification_interval="${RESTORE_VERIFICATION_INTERVAL:-1s}"
parallel_tests="${E2E_PARALLEL_TESTS:-1}"

reconstruction_namespace="${E2E_RECONSTRUCTION_NAMESPACE:-restic-e2e-reconstruction}"
inventory_namespace="${E2E_INVENTORY_NAMESPACE:-restic-e2e-inventory}"

isolated_namespaces=(
  "${reconstruction_namespace}"
  "${inventory_namespace}"
)
