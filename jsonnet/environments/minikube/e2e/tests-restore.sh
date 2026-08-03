#!/usr/bin/env bash

run_restore_validation() {
  local sentinel_path="/data/configs/restore-check.txt"
  local restored_sentinel_path="/target/configs/restore-check.txt"

  log "Running standalone restore validation"
  delete_restore_validation_resources

  kubectl apply -f "${script_dir}/local-restore-test.yaml"
  wait_for_job_condition "restore-job-test" "complete"
  kubectl logs -n "${namespace}" job/restore-job-test

  kubectl apply -f "${script_dir}/restore-validator.yaml"
  kubectl wait -n "${namespace}" --for=condition=Ready --timeout=180s pod/restore-validator

  if ! kubectl exec -n "${namespace}" mock-app -- test -f "${sentinel_path}"; then
    printf 'Source sentinel file is missing: %s\n' "${sentinel_path}" >&2
    return 1
  fi
  if ! kubectl exec -n "${namespace}" restore-validator -- test -f "${restored_sentinel_path}"; then
    printf 'Restored sentinel file is missing: %s\n' "${restored_sentinel_path}" >&2
    return 1
  fi

  local source_sentinel_hash restored_sentinel_hash
  source_sentinel_hash="$(kubectl exec -n "${namespace}" mock-app -- sha256sum "${sentinel_path}" | awk '{print $1}')"
  restored_sentinel_hash="$(kubectl exec -n "${namespace}" restore-validator -- sha256sum "${restored_sentinel_path}" | awk '{print $1}')"
  if [[ "${source_sentinel_hash}" != "${restored_sentinel_hash}" ]]; then
    printf 'Restored sentinel file does not match the source snapshot marker.\n' >&2
    return 1
  fi

  kubectl exec -n "${namespace}" restore-validator -- test -s /target/logs/app.log
  kubectl exec -n "${namespace}" restore-validator -- test -f /target/configs/settings.conf

  log "Standalone restore validation passed"
  delete_restore_validation_resources
}

run_restore_only_probe_validation() {
  local missing_pvc="restore-only-missing-pvc"

  log "Running restore-only bootstrap probe validation"
  apply_tanka "false" "true"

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

  local missing_job_name
  missing_job_name="$(new_workload_name restore-only-missing)"
  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${missing_job_name}"
  wait_for_job_condition "${missing_job_name}" "complete"
  wait_for_jsonpath "pvc/${missing_pvc} -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-attempt-operation}' 'bootstrap-probe'
  wait_for_jsonpath "pvc/${missing_pvc} -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-attempt-status}' 'RepositoryMissing'

  local missing_backup_status
  missing_backup_status="$(kubectl get pvc "${missing_pvc}" -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-status}')"
  if [[ -n "${missing_backup_status}" ]]; then
    printf 'Missing-repository probe must not stamp backup success, got last-backup-status=%s\n' "${missing_backup_status}" >&2
    return 1
  fi
  if minikube ssh --profile="${profile}" "test -e /tmp/restic-nfs-test/${namespace}-${missing_pvc}/config"; then
    printf 'Restore-only probe unexpectedly initialized repository for PVC %s.\n' "${missing_pvc}" >&2
    return 1
  fi
  if kubectl get jobs -n "${namespace}" -l "backup.restic.io/source-pvc=${missing_pvc}" -o name | grep -q .; then
    printf 'Missing-repository probe left a runner Job or started a restore.\n' >&2
    return 1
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

  apply_tanka "true" "true"

  local safety_job_name
  safety_job_name="$(new_workload_name restore-only-safety)"
  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${safety_job_name}"
  if ! wait_for_job_condition "${safety_job_name}" "failed"; then
    printf 'Restore-only safety probe did not reject the non-empty PVC.\n' >&2
    dump_job_debug "${safety_job_name}"
    return 1
  fi
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-attempt-operation}' 'bootstrap-probe'
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-attempt-status}' 'SafetyLockRejected'
  if kubectl get jobs -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc,backup.restic.io/stage=restore' -o name | grep -q .; then
    printf 'Restore-only safety rejection unexpectedly started a restore Job.\n' >&2
    return 1
  fi

  apply_tanka "false" "false"
  log "Restore-only bootstrap probe validation passed"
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
  kubectl wait -n "${namespace}" --for=jsonpath='{.status.phase}'=Bound --timeout=180s pvc/mock-app-pvc

  local auto_restore_job_name
  auto_restore_job_name="$(new_workload_name auto-restore)"
  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${auto_restore_job_name}"
  wait_for_job_pod "${auto_restore_job_name}"
  if ! wait_for_job_condition "${auto_restore_job_name}" "complete"; then
    printf 'Timed out waiting for auto-restore job %s to complete.\n' "${auto_restore_job_name}" >&2
    dump_job_debug "${auto_restore_job_name}"
    return 1
  fi

  local logs
  logs="$(kubectl logs -n "${namespace}" "job/${auto_restore_job_name}" -c backup-orchestrator)"
  printf '%s\n' "${logs}"
  if ! grep -q "safety lock triggered: repository exists and PVC is empty. Launching auto-restore..." <<<"${logs}"; then
    printf 'Expected orchestrator logs to contain safety lock and auto-restore trigger.\n' >&2
    return 1
  fi

  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-restore-status}' 'Succeeded'
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-restore-operation}' 'bootstrap-restore'
  local backup_status
  backup_status="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-status}')"
  if [[ -n "${backup_status}" ]]; then
    printf 'Auto-restore must not stamp backup success, got last-backup-status=%s\n' "${backup_status}" >&2
    return 1
  fi
  local restore_snap
  restore_snap="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-restore-snapshot}')"
  if [[ -z "${restore_snap}" ]]; then
    printf 'Expected last-restore-snapshot annotation to be set.\n' >&2
    return 1
  fi
  assert_restic_snapshot_discoverable "${restore_snap}"

  kubectl apply -f "${script_dir}/mock-app.yaml"
  kubectl wait -n "${namespace}" --for=condition=Ready --timeout=180s pod/mock-app
  if ! kubectl exec -n "${namespace}" mock-app -- test -f "/data/configs/restore-check.txt"; then
    printf 'Auto-restored sentinel file is missing in mock-app!\n' >&2
    return 1
  fi
  if kubectl exec -n "${namespace}" mock-app -- test -e "/data/data/configs/restore-check.txt"; then
    printf 'Auto-restore recreated an unexpected nested /data directory.\n' >&2
    return 1
  fi

  log "Auto-restore validation passed"
  delete_restore_validation_resources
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
  namespace: ${namespace}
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

  apply_tanka "false" "true"

  local manual_restore_job_name
  manual_restore_job_name="$(new_workload_name manual-restore)"
  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${manual_restore_job_name}"
  wait_for_job_pod "${manual_restore_job_name}"
  if ! wait_for_job_condition "${manual_restore_job_name}" "complete"; then
    printf 'Timed out waiting for manual-restore job %s to complete.\n' "${manual_restore_job_name}" >&2
    dump_job_debug "${manual_restore_job_name}"
    return 1
  fi

  local logs
  logs="$(kubectl logs -n "${namespace}" "job/${manual_restore_job_name}" -c backup-orchestrator)"
  printf '%s\n' "${logs}"
  if ! grep -q "restore Job completed successfully" <<<"${logs}"; then
    printf 'Expected orchestrator logs to contain successful restore job completion.\n' >&2
    return 1
  fi

  local trigger_ann
  trigger_ann="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/restore-trigger}')"
  if [[ -n "${trigger_ann}" ]]; then
    printf 'Expected restore-trigger annotation to be removed, got: %s\n' "${trigger_ann}" >&2
    return 1
  fi

  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-restore-status}' 'Succeeded'
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-restore-operation}' 'restore'
  local backup_status
  backup_status="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-status}')"
  if [[ -n "${backup_status}" ]]; then
    printf 'Manual restore must not stamp backup success, got last-backup-status=%s\n' "${backup_status}" >&2
    return 1
  fi
  local restore_snap
  restore_snap="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-restore-snapshot}')"
  if [[ -z "${restore_snap}" ]]; then
    printf 'Expected last-restore-snapshot annotation to be set after manual restore.\n' >&2
    return 1
  fi
  assert_restic_snapshot_discoverable "${restore_snap}"

  kubectl apply -f "${script_dir}/mock-app.yaml"
  kubectl wait -n "${namespace}" --for=condition=Ready --timeout=180s pod/mock-app
  if ! kubectl exec -n "${namespace}" mock-app -- test -f "/data/configs/restore-check.txt"; then
    printf 'Manually restored sentinel file is missing in mock-app!\n' >&2
    return 1
  fi
  if kubectl exec -n "${namespace}" mock-app -- test -e "/data/data/configs/restore-check.txt"; then
    printf 'Manual restore recreated an unexpected nested /data directory.\n' >&2
    return 1
  fi

  apply_tanka "false" "false"
  log "Manual-restore-trigger validation passed"
}

run_orchestrator_failure_validation() {
  local failure_job_name
  failure_job_name="$(new_workload_name verify-fail)"
  local accepted_snapshot accepted_commit repository_scope
  accepted_snapshot="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-snapshot}')"
  accepted_commit="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-commit}')"
  repository_scope="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-repository-scope}')"

  log "Running orchestrator restore verification failure validation"
  delete_restore_validation_resources
  apply_tanka "true" "false"

  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${failure_job_name}"
  wait_for_job_pod "${failure_job_name}"
  if ! wait_for_job_condition "${failure_job_name}" "failed"; then
    printf 'Timed out waiting for orchestrator job %s to fail during restore verification.\n' "${failure_job_name}" >&2
    dump_labelled_resource_debug "jobs" 'backup.restic.io/stage=verify,backup.restic.io/source-pvc=mock-app-pvc'
    dump_labelled_resource_debug "pods" 'backup.restic.io/source-pvc=mock-app-pvc'
    dump_labelled_resource_debug "pvc" 'backup.restic.io/source-pvc=mock-app-pvc'
    dump_labelled_resource_debug "volumesnapshot" 'backup.restic.io/source-pvc=mock-app-pvc'
    return 1
  fi
  local failure_logs
  failure_logs="$(kubectl logs -n "${namespace}" "job/${failure_job_name}" -c backup-orchestrator)"
  printf '%s\n' "${failure_logs}"

  if ! grep -q "restore verification failed" <<<"${failure_logs}"; then
    printf 'Expected orchestrator logs to contain restore verification failure details.\n' >&2
    dump_job_debug "${failure_job_name}"
    return 1
  fi
  if ! grep -q "backup run failed" <<<"${failure_logs}"; then
    printf 'Expected orchestrator logs to report overall job failure.\n' >&2
    dump_job_debug "${failure_job_name}"
    return 1
  fi
  if grep -q "failed to clean up static NFS volumes" <<<"${failure_logs}" || grep -q "timeout waiting" <<<"${failure_logs}"; then
    printf 'Orchestrator encountered an unexpected cleanup failure or timeout during verification failure test.\n' >&2
    dump_job_debug "${failure_job_name}"
    return 1
  fi

  local verify_pod_exit_code
  verify_pod_exit_code="$(kubectl get pod -n "${namespace}" -l 'backup.restic.io/stage=verify,backup.restic.io/source-pvc=mock-app-pvc' -o jsonpath='{.items[0].status.containerStatuses[0].state.terminated.exitCode}' 2>/dev/null || true)"
  if [[ "${verify_pod_exit_code}" != "42" ]]; then
    printf 'Expected verify-job pod container to terminate with exit code 42 (diff mismatch), got exitCode=%s\n' "${verify_pod_exit_code}" >&2
    dump_job_debug "${failure_job_name}"
    return 1
  fi

  kubectl get job -n "${namespace}" -l 'backup.restic.io/stage=verify,backup.restic.io/source-pvc=mock-app-pvc' -o name | grep -q .
  kubectl get job -n "${namespace}" -l 'backup.restic.io/stage=backup,backup.restic.io/source-pvc=mock-app-pvc' -o name | grep -q .
  kubectl get pvc -n "${namespace}" -l 'backup.restic.io/stage=verify-restore,backup.restic.io/source-pvc=mock-app-pvc' -o name | grep -q .
  kubectl get pvc -n "${namespace}" -l 'backup.restic.io/stage=clone,backup.restic.io/source-pvc=mock-app-pvc' -o name | grep -q .
  kubectl get volumesnapshot -n "${namespace}" -l 'backup.restic.io/stage=snapshot,backup.restic.io/source-pvc=mock-app-pvc' -o name | grep -q .
  if kubectl get job -n "${namespace}" -l 'backup.restic.io/stage=repository-commit,backup.restic.io/source-pvc=mock-app-pvc' -o name | grep -q .; then
    printf 'Failed verification unexpectedly created a repository commit Job.\n' >&2
    return 1
  fi
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-attempt-status}' 'VerificationFailed'
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-backup-snapshot}' "${accepted_snapshot}"
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-backup-commit}' "${accepted_commit}"
  assert_restic_snapshot_discoverable "${accepted_snapshot}" "${accepted_commit}" "${repository_scope}"

  log "Orchestrator restore verification failure validation passed"
  delete_restore_validation_resources
}
