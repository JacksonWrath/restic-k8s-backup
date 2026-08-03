#!/usr/bin/env bash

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

reset_test_resources() {
  log "Resetting leftover test resources"
  cleanup_isolated_namespaces

  kubectl delete jobs -n "${namespace}" -l 'app=backup-orchestrator' --ignore-not-found
  kubectl delete jobs -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc' --ignore-not-found
  kubectl delete jobs -n "${namespace}" -l 'backup.restic.io/source-pvc=restore-only-missing-pvc' --ignore-not-found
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
  kubectl delete pvc r3-other-pvc r6-active-pvc r6-queued-pvc restore-only-missing-pvc -n "${namespace}" --ignore-not-found
  kubectl delete pvc backup-nfs-pvc -n "${namespace}" --ignore-not-found
  kubectl delete pvc global-nfs-pvc -n "${namespace}" --ignore-not-found

  kubectl delete pv local-nfs-pv backup-nfs-pv-default --ignore-not-found

  minikube ssh --profile="${profile}" "sudo rm -rf /tmp/restic-nfs-test" || true
}

cleanup_isolated_namespaces() {
  local isolated_namespace
  for isolated_namespace in "${isolated_namespaces[@]}"; do
    kubectl delete namespace "${isolated_namespace}" --ignore-not-found --wait=true --timeout=180s
    kubectl delete clusterrolebinding "backup-orchestrator-${isolated_namespace}" --ignore-not-found
    kubectl delete pv "backup-nfs-pv-${isolated_namespace}" --ignore-not-found
  done
}

setup_cluster() {
  local cmd
  for cmd in minikube kubectl docker tk jb; do
    require_cmd "${cmd}"
  done
  validate_toggle "RUN_RESTORE_TEST" "${run_restore_test}"
  validate_toggle "E2E_PARALLEL_TESTS" "${parallel_tests}"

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
  # A provenance attestation makes the local tag a multi-manifest index. The
  # minikube Docker loader can then retain the old same-tag platform image even
  # with --overwrite, so build a directly loadable single-platform image.
  docker build --provenance=false -t "${image_ref}" "${repo_root}"

	log "Checking combined runner image binaries"
	docker run --rm --entrypoint /bin/sh "${image_ref}" -c \
		'test -x /usr/local/bin/backup-orchestrator && command -v restic >/dev/null'

  log "Loading image into minikube"
  # Terminated test containers can keep the old image referenced after their
  # Kubernetes Pods are deleted. Force-untag only this exact local test image
  # so the subsequent load cannot silently retain stale same-tag content.
  minikube ssh --profile="${profile}" -- docker image rm --force "${image_ref}" >/dev/null 2>&1 || true
  minikube image load --profile="${profile}" --overwrite=true "${image_ref}"
  loaded_image_id="$(minikube ssh --profile="${profile}" -- docker image inspect "${image_ref}" --format '{{.Id}}' | tr -d '\r')"
  if [[ "${loaded_image_id}" != sha256:* ]]; then
    printf 'Unable to resolve loaded image ID for %s: %s\n' "${image_ref}" "${loaded_image_id}" >&2
    return 1
  fi

  log "Deploying orchestrator via Tanka"
  apply_tanka "false" "false"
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

cleanup_cluster() {
  log "Cleaning up Kubernetes test resources"
  delete_restore_validation_resources

  cleanup_isolated_namespaces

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
}
