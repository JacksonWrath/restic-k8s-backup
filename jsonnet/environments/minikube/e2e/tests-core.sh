#!/usr/bin/env bash

assert_restic_snapshot_discoverable() {
  local snapshot_id="$1"
  local commit_id="${2:-}"
  local repository_scope="${3:-}"
  local inspection_job="restic-snapshot-inspection-${RANDOM}"

  if [[ -z "${commit_id}" ]]; then
    commit_id="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-commit}')"
  fi
  if [[ -z "${repository_scope}" ]]; then
    repository_scope="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-repository-scope}')"
  fi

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
              value: /mnt/restic-nfs/restic-k8s-backup/v2/${repository_scope}/default/mock-app-pvc/repository
            - name: REPOSITORY_METADATA
              value: /mnt/restic-nfs/restic-k8s-backup/v2/${repository_scope}/default/mock-app-pvc/metadata
            - name: RESTIC_SNAPSHOT_ID
              value: "${snapshot_id}"
            - name: REPOSITORY_COMMIT_ID
              value: "${commit_id}"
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
              test -f "\${REPOSITORY_METADATA}/repository.json"
              test -f "\${REPOSITORY_METADATA}/commits/\${REPOSITORY_COMMIT_ID}.json"
              test -f "\${REPOSITORY_METADATA}/HEAD.json"
              grep -F "\"repositoryScope\":\"${repository_scope}\"" "\${REPOSITORY_METADATA}/repository.json" >/dev/null
              grep -F "\"commitId\":\"\${REPOSITORY_COMMIT_ID}\"" "\${REPOSITORY_METADATA}/HEAD.json" >/dev/null
              grep -F "\"snapshotId\":\"\${RESTIC_SNAPSHOT_ID}\"" "\${REPOSITORY_METADATA}/HEAD.json" >/dev/null
              grep -F "\"backupPipelineId\":\"\${REPOSITORY_COMMIT_ID}\"" "\${REPOSITORY_METADATA}/commits/\${REPOSITORY_COMMIT_ID}.json" >/dev/null
              grep -F "\"snapshotId\":\"\${RESTIC_SNAPSHOT_ID}\"" "\${REPOSITORY_METADATA}/commits/\${REPOSITORY_COMMIT_ID}.json" >/dev/null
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

assert_combined_runner_stages() {
  local orchestrator_job="$1"
  local orchestrator_pod expected_image_id
  orchestrator_pod="$(kubectl get pods -n "${namespace}" -l "job-name=${orchestrator_job}" -o jsonpath='{.items[0].metadata.name}')"
  local image_wait=0
  expected_image_id=""
  while [[ -z "${expected_image_id}" && "${image_wait}" -lt 60 ]]; do
    expected_image_id="$(kubectl get pod -n "${namespace}" "${orchestrator_pod}" -o jsonpath='{.status.containerStatuses[?(@.name=="backup-orchestrator")].imageID}' 2>/dev/null || true)"
    [[ -n "${expected_image_id}" ]] && break
    sleep 1
    image_wait=$((image_wait + 1))
  done
  if [[ -z "${expected_image_id}" ]]; then
    printf 'Could not resolve the loaded combined image ID from orchestrator Pod %s.\n' "${orchestrator_pod}" >&2
    return 1
  fi
  if [[ "${expected_image_id}" != "docker://${loaded_image_id}" ]]; then
    printf 'Live orchestrator imageID %s does not match newly loaded node imageID docker://%s.\n' "${expected_image_id}" "${loaded_image_id}" >&2
    return 1
  fi

  local stages=(repository-inspect repository-initialize backup verify repository-commit retention)
  local elapsed=0
  local observed_count=0
  local observed_stages=""
  local stage pod_name pod_image pod_image_id
  while (( elapsed < 240 )); do
    for stage in "${stages[@]}"; do
      [[ " ${observed_stages} " == *" ${stage} "* ]] && continue
      pod_name="$(kubectl get pods -n "${namespace}" -l "backup.restic.io/source-pvc=mock-app-pvc,backup.restic.io/stage=${stage}" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
      [[ -z "${pod_name}" ]] && continue
      pod_image="$(kubectl get pod -n "${namespace}" "${pod_name}" -o jsonpath='{.spec.containers[0].image}')"
      pod_image_id="$(kubectl get pod -n "${namespace}" "${pod_name}" -o jsonpath='{.status.containerStatuses[0].imageID}')"
      if [[ "${pod_image}" != "${image_ref}" ]]; then
        printf 'Runner stage %s uses image %s, expected combined image %s.\n' "${stage}" "${pod_image}" "${image_ref}" >&2
        return 1
      fi
      [[ -z "${pod_image_id}" ]] && continue
      if [[ "${pod_image_id}" != "${expected_image_id}" ]]; then
        printf 'Runner stage %s imageID %s does not match loaded combined imageID %s.\n' "${stage}" "${pod_image_id}" "${expected_image_id}" >&2
        return 1
      fi
      observed_stages="${observed_stages} ${stage}"
      observed_count=$((observed_count + 1))
    done
    if (( observed_count == ${#stages[@]} )); then
      log "All Phase 4 runner stages used the newly loaded combined image ${expected_image_id}"
      return 0
    fi
    if kubectl get job -n "${namespace}" "${orchestrator_job}" -o jsonpath='{.status.conditions[*].type}' | grep -Eq 'Complete|Failed'; then
      break
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  printf 'Did not observe every combined-image runner stage; observed:%s\n' "${observed_stages}" >&2
  dump_labelled_resource_debug "pods" 'backup.restic.io/source-pvc=mock-app-pvc'
  return 1
}

run_backup_validation() {
  log "Resetting previous run markers"
  kubectl annotate pvc -n "${namespace}" mock-app-pvc \
    backup.restic.io/last-backup-run- \
    backup.restic.io/last-backup-status- \
    backup.restic.io/last-restore-validation-timestamp- >/dev/null 2>&1 || true

  job_name="$(new_workload_name backup)"
  log "Creating one-off backup job ${job_name}"
  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${job_name}"
  wait_for_job_pod "${job_name}"
  assert_combined_runner_stages "${job_name}"
  if ! wait_for_job_condition "${job_name}" "complete"; then
    dump_labelled_resource_debug "jobs" 'backup.restic.io/source-pvc=mock-app-pvc'
    dump_labelled_resource_debug "pods" 'backup.restic.io/source-pvc=mock-app-pvc'
    dump_labelled_resource_debug "pvc" 'backup.restic.io/source-pvc=mock-app-pvc'
    dump_labelled_resource_debug "volumesnapshot" 'backup.restic.io/source-pvc=mock-app-pvc'
    return 1
  fi

  log "Backup job logs"
  kubectl logs -n "${namespace}" "job/${job_name}" -c backup-orchestrator

  log "Verifying backup annotations"
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-backup-run}' "${job_name}"
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-backup-status}' 'Succeeded'
  local backup_snapshot_id
  backup_snapshot_id="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-snapshot}')"
  if [[ ! "${backup_snapshot_id}" =~ ^[0-9a-f]{64}$ ]]; then
    printf 'Expected last-backup-snapshot annotation to contain a full Restic snapshot ID, got: %s\n' "${backup_snapshot_id}" >&2
    return 1
  fi
  local backup_commit_id backup_pipeline_id repository_scope
  backup_commit_id="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-commit}')"
  backup_pipeline_id="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-attempt-pipeline-id}')"
  repository_scope="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-repository-scope}')"
  if [[ "${backup_commit_id}" != "${backup_pipeline_id}" ]]; then
    printf 'Expected repository commit %s to match backup pipeline %s.\n' "${backup_commit_id}" "${backup_pipeline_id}" >&2
    return 1
  fi
  if [[ "${repository_scope}" != "minikube" ]]; then
    printf 'Expected repository scope minikube, got: %s\n' "${repository_scope}" >&2
    return 1
  fi
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-backup-acceptance-mode}' 'pipeline-policy'
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-backup-snapshot-identity-version}' 'typed-v1'
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-backup-verification-status}' 'succeeded'
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-retention-maintenance-id}' "${backup_commit_id}"
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-retention-attempt}' '1'
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-retention-status}' 'succeeded'
  if kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-retention-error}' | grep -q .; then
    printf 'Successful automatic retention retained a failure annotation.\n' >&2
    return 1
  fi
  local retention_root="/tmp/restic-nfs-test/restic-k8s-backup/v2/${repository_scope}/default/mock-app-pvc/metadata/maintenance/retention/${backup_commit_id}"
  minikube ssh --profile="${profile}" "sudo test -f ${retention_root}/attempt-1-intent.json"
  minikube ssh --profile="${profile}" "sudo test -f ${retention_root}/attempt-1-result.json"
  if kubectl get jobs -n "${namespace}" -l "backup.restic.io/source-pvc=mock-app-pvc,backup.restic.io/stage=retention" -o name | grep -q .; then
    printf 'Projected automatic retention left its terminal Job behind.\n' >&2
    return 1
  fi
  assert_restic_snapshot_discoverable "${backup_snapshot_id}" "${backup_commit_id}" "${repository_scope}"
  wait_for_jsonpath "secret/backup-restic-credentials -n ${namespace}" '{.metadata.labels.backup\.restic\.io/managed-by}' 'restic-backup-orchestrator'
  wait_for_jsonpath "secret/backup-restic-credentials -n ${namespace}" '{.metadata.labels.backup\.restic\.io/stage}' 'credentials'
  local validation_timestamp
  validation_timestamp="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-restore-validation-timestamp}')"
  if [[ -z "${validation_timestamp}" ]]; then
    printf 'Expected restore verification timestamp annotation to be set.\n' >&2
    return 1
  fi
}

run_explicit_retention_validation() {
  local commit_id prior_maintenance explicit_pod explicit_maintenance
  commit_id="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-commit}')"
  prior_maintenance="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-retention-maintenance-id}')"
  explicit_pod="$(new_workload_name explicit-retention)"

  log "Running explicit retention-only maintenance against a disabled PVC"
  kubectl label pvc -n "${namespace}" mock-app-pvc backup.restic.io/enabled=false --overwrite
  apply_retention_maintenance_pod "${explicit_pod}" "${namespace}" mock-app-pvc
  if ! wait_for_pod_phase "${explicit_pod}" Succeeded "${namespace}"; then
    kubectl logs -n "${namespace}" "pod/${explicit_pod}" --all-containers=true >&2 || true
    return 1
  fi
  explicit_maintenance="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-retention-maintenance-id}')"
  if [[ -z "${explicit_maintenance}" || "${explicit_maintenance}" == "${commit_id}" || "${explicit_maintenance}" == "${prior_maintenance}" ]]; then
    printf 'Explicit retention did not allocate a fresh non-automatic maintenance ID: %s\n' "${explicit_maintenance}" >&2
    return 1
  fi
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-retention-commit}' "${commit_id}"
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-retention-attempt}' '1'
  wait_for_jsonpath "pvc/mock-app-pvc -n ${namespace}" '{.metadata.annotations.backup\.restic\.io/last-retention-status}' 'succeeded'
  if kubectl get jobs -n "${namespace}" -l "backup.restic.io/source-pvc=mock-app-pvc,backup.restic.io/stage=retention" -o name | grep -q .; then
    printf 'Explicit retention left a terminal discovery or execution Job behind.\n' >&2
    return 1
  fi
  kubectl delete pod -n "${namespace}" "${explicit_pod}" --ignore-not-found
  kubectl label pvc -n "${namespace}" mock-app-pvc backup.restic.io/enabled=true --overwrite
  log "Explicit disabled-PVC retention validation passed"
}

run_committed_history_contradiction_validation() {
  local prior_pipeline prior_attempt_at prior_projection head_path head_before head_after contradiction_job contradiction_pipeline
  prior_pipeline="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-attempt-pipeline-id}')"
  prior_attempt_at="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-attempt-timestamp}')"
  prior_projection="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-status}|{.metadata.annotations.backup\.restic\.io/last-backup-repository-scope}|{.metadata.annotations.backup\.restic\.io/last-backup-commit}|{.metadata.annotations.backup\.restic\.io/last-backup-snapshot}|{.metadata.annotations.backup\.restic\.io/last-backup-acceptance-mode}|{.metadata.annotations.backup\.restic\.io/last-backup-snapshot-identity-version}|{.metadata.annotations.backup\.restic\.io/last-backup-verification-status}|{.metadata.annotations.backup\.restic\.io/last-restore-validation-timestamp}')"
  head_path="/tmp/restic-nfs-test/restic-k8s-backup/v2/minikube/default/mock-app-pvc/metadata/HEAD.json"
  head_before="$(minikube ssh --profile="${profile}" "sudo sha256sum ${head_path}" | awk '{print $1}')"
  contradiction_pipeline="20260802t235959.000000000z-deadbeefdeadbeef"

  log "Running committed repository/source-PVC contradiction validation"
  kubectl annotate pvc -n "${namespace}" mock-app-pvc \
    "backup.restic.io/last-attempt-pipeline-id=${contradiction_pipeline}" --overwrite >/dev/null
  # The contradiction is expected to fail. Use the harness's existing
  # Never/backoffLimit=0 failure template so Kubernetes does not restart the
  # finite CLI and repeatedly re-project the same NeedsAttention result.
  apply_tanka "true" "false"
  contradiction_job="$(new_workload_name committed-contradiction)"
  kubectl create job -n "${namespace}" --from=cronjob/backup-orchestrator "${contradiction_job}"
  wait_for_job_pod "${contradiction_job}"
  if ! wait_for_job_condition "${contradiction_job}" "failed"; then
    return 1
  fi
  local contradiction_logs
  contradiction_logs="$(kubectl logs -n "${namespace}" "job/${contradiction_job}" -c backup-orchestrator)"
  if ! grep -q 'NeedsAttention\|accepted history disagree' <<<"${contradiction_logs}"; then
    printf 'Committed-history contradiction was not reported as NeedsAttention.\n%s\n' "${contradiction_logs}" >&2
    return 1
  fi
  local kind stage
  for kind in volumesnapshot pvc; do
    if kubectl get "${kind}" -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc' -o name | grep -q .; then
      printf 'Committed-history contradiction created data-path resource kind %s.\n' "${kind}" >&2
      return 1
    fi
  done
  for stage in backup verify repository-initialize repository-commit; do
    if kubectl get jobs -n "${namespace}" -l "backup.restic.io/source-pvc=mock-app-pvc,backup.restic.io/stage=${stage}" -o name | grep -q .; then
      printf 'Committed-history contradiction created forbidden runner stage %s.\n' "${stage}" >&2
      return 1
    fi
  done
  kubectl get jobs -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc,backup.restic.io/stage=repository-inspect' -o name | grep -q .
  if [[ "$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-attempt-status}')" != "NeedsAttention" ]]; then
    printf 'Committed-history contradiction did not persist NeedsAttention.\n' >&2
    return 1
  fi
  if [[ "$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-backup-status}|{.metadata.annotations.backup\.restic\.io/last-backup-repository-scope}|{.metadata.annotations.backup\.restic\.io/last-backup-commit}|{.metadata.annotations.backup\.restic\.io/last-backup-snapshot}|{.metadata.annotations.backup\.restic\.io/last-backup-acceptance-mode}|{.metadata.annotations.backup\.restic\.io/last-backup-snapshot-identity-version}|{.metadata.annotations.backup\.restic\.io/last-backup-verification-status}|{.metadata.annotations.backup\.restic\.io/last-restore-validation-timestamp}')" != "${prior_projection}" ]]; then
    printf 'Committed-history contradiction overwrote prior accepted backup fields.\n' >&2
    return 1
  fi
  head_after="$(minikube ssh --profile="${profile}" "sudo sha256sum ${head_path}" | awk '{print $1}')"
  if [[ -z "${head_before}" || "${head_after}" != "${head_before}" ]]; then
    printf 'Committed-history contradiction changed HEAD: before=%s after=%s.\n' "${head_before}" "${head_after}" >&2
    return 1
  fi

  kubectl delete job -n "${namespace}" -l 'backup.restic.io/source-pvc=mock-app-pvc,backup.restic.io/stage=repository-inspect' --ignore-not-found
  kubectl annotate pvc -n "${namespace}" mock-app-pvc \
    "backup.restic.io/last-attempt-operation=backup" \
    "backup.restic.io/last-attempt-status=Succeeded" \
    "backup.restic.io/last-attempt-pipeline-id=${prior_pipeline}" \
    "backup.restic.io/last-attempt-timestamp=${prior_attempt_at}" --overwrite >/dev/null
  apply_tanka "false" "false"
  log "Committed repository/source-PVC contradiction validation passed"
}

run_finalized_cleanup_reconstruction() {
  local finalized_pipeline
  finalized_pipeline="$(kubectl get pvc/mock-app-pvc -n "${namespace}" -o jsonpath='{.metadata.annotations.backup\.restic\.io/last-attempt-pipeline-id}')"
  local partial_snapshot="r4-finalized-snapshot"
  local cleanup_job
  cleanup_job="$(new_workload_name r4-cleanup)"

  if [[ -z "${finalized_pipeline}" ]]; then
    printf 'Successful backup did not record a durable pipeline identity.\n' >&2
    return 1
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
    return 1
  fi
  if ! grep -q 'resuming cleanup for durably finalized pipeline' <<<"${cleanup_logs}"; then
    printf 'Durably finalized partial pipeline did not enter resumed cleanup.\n' >&2
    return 1
  fi
  if kubectl get volumesnapshot -n "${namespace}" "${partial_snapshot}" >/dev/null 2>&1; then
    printf 'Durably finalized partial pipeline left its VolumeSnapshot behind.\n' >&2
    return 1
  fi
  if kubectl get pvc -n "${namespace}" -l "backup.restic.io/pipeline-id=${finalized_pipeline}" -o name | grep -q .; then
    printf 'Cleanup-only reconstruction unexpectedly created a derived PVC.\n' >&2
    return 1
  fi
  if kubectl get jobs -n "${namespace}" -l "backup.restic.io/pipeline-id=${finalized_pipeline}" -o name | grep -q .; then
    printf 'Cleanup-only reconstruction unexpectedly created a Restic runner.\n' >&2
    return 1
  fi
  log "Durable-finalization partial-cleanup reconstruction passed"
}

run_reconstruction_spec_validation() {
  local test_namespace="${reconstruction_namespace}"
  local source_pvc="r3-source-pvc"
  local compatible_pipeline="20260802t000000.000000000z-0000000000000001"
  local compatible_snapshot="r3-compatible-snapshot"
  local compatible_pod
  compatible_pod="$(new_workload_name r3-compatible)"
  local incompatible_pipeline="20260802t000000.000000000z-0000000000000002"
  local incompatible_snapshot="r3-incompatible-snapshot"
  local incompatible_source="r3-other-pvc"
  local incompatible_pod
  incompatible_pod="$(new_workload_name r3-incompatible)"

  log "Running immutable reconstruction validation in ${test_namespace}"
  prepare_isolated_namespace "${test_namespace}"
  kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: ${source_pvc}
  namespace: ${test_namespace}
  labels:
    backup.restic.io/enabled: "true"
  annotations:
    backup.restic.io/snapshot-class: csi-hostpath-snapclass
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: csi-hostpath-sc
  resources:
    requests:
      storage: 1Gi
EOF
  kubectl wait -n "${test_namespace}" --for=jsonpath='{.status.phase}'=Bound --timeout=180s "pvc/${source_pvc}"

  kubectl apply -f - <<EOF
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata:
  name: ${compatible_snapshot}
  namespace: ${test_namespace}
  labels:
    backup.restic.io/managed-by: restic-backup-orchestrator
    backup.restic.io/source-pvc: ${source_pvc}
    backup.restic.io/pipeline-id: ${compatible_pipeline}
    backup.restic.io/operation: backup
    backup.restic.io/stage: snapshot
    backup.restic.io/snapshot-name: ${compatible_snapshot}
  annotations:
    backup.restic.io/source-pvc-full: ${source_pvc}
    backup.restic.io/snapshot-name-full: ${compatible_snapshot}
spec:
  volumeSnapshotClassName: csi-hostpath-snapclass
  source:
    persistentVolumeClaimName: ${source_pvc}
EOF
  wait_for_jsonpath "volumesnapshot/${compatible_snapshot} -n ${test_namespace}" '{.status.readyToUse}' 'true'
  apply_orchestrator_pod "${compatible_pod}" "${test_namespace}" "${image_ref}" 3
  wait_for_pod_phase "${compatible_pod}" Succeeded "${test_namespace}"
  local compatible_logs
  compatible_logs="$(kubectl logs -n "${test_namespace}" "pod/${compatible_pod}" -c backup-orchestrator)"
  printf '%s\n' "${compatible_logs}"
  if ! grep -q 'phase=snapshot-ready' <<<"${compatible_logs}"; then
    printf 'Compatible snapshot was not reconstructed as snapshot-ready work.\n' >&2
    return 1
  fi
  if kubectl get volumesnapshot -n "${test_namespace}" "${compatible_snapshot}" >/dev/null 2>&1; then
    printf 'Compatible reconstructed pipeline was not finalized and cleaned.\n' >&2
    return 1
  fi

  kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: ${incompatible_source}
  namespace: ${test_namespace}
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: csi-hostpath-sc
  resources:
    requests:
      storage: 1Gi
EOF
  kubectl wait -n "${test_namespace}" --for=jsonpath='{.status.phase}'=Bound --timeout=180s "pvc/${incompatible_source}"

  kubectl apply -f - <<EOF
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata:
  name: ${incompatible_snapshot}
  namespace: ${test_namespace}
  labels:
    backup.restic.io/managed-by: restic-backup-orchestrator
    backup.restic.io/source-pvc: ${source_pvc}
    backup.restic.io/pipeline-id: ${incompatible_pipeline}
    backup.restic.io/operation: backup
    backup.restic.io/stage: snapshot
    backup.restic.io/snapshot-name: ${incompatible_snapshot}
  annotations:
    backup.restic.io/source-pvc-full: ${source_pvc}
    backup.restic.io/snapshot-name-full: ${incompatible_snapshot}
spec:
  volumeSnapshotClassName: csi-hostpath-snapclass
  source:
    persistentVolumeClaimName: ${incompatible_source}
EOF
  wait_for_jsonpath "volumesnapshot/${incompatible_snapshot} -n ${test_namespace}" '{.status.readyToUse}' 'true'
  apply_orchestrator_pod "${incompatible_pod}" "${test_namespace}" "${image_ref}" 3
  wait_for_pod_phase "${incompatible_pod}" Failed "${test_namespace}"
  local incompatible_logs
  incompatible_logs="$(kubectl logs -n "${test_namespace}" "pod/${incompatible_pod}" -c backup-orchestrator)"
  printf '%s\n' "${incompatible_logs}"
  if ! grep -q 'VolumeSnapshot source PVC' <<<"${incompatible_logs}"; then
    printf 'Wrong-source reconstruction failure was not actionable.\n' >&2
    return 1
  fi
  kubectl get volumesnapshot -n "${test_namespace}" "${incompatible_snapshot}" >/dev/null
  if kubectl get pvc -n "${test_namespace}" -l "backup.restic.io/pipeline-id=${incompatible_pipeline}" -o name | grep -q .; then
    printf 'Wrong-source reconstruction unexpectedly created a derived PVC.\n' >&2
    return 1
  fi
  if kubectl get jobs -n "${test_namespace}" -l "backup.restic.io/pipeline-id=${incompatible_pipeline}" -o name | grep -q .; then
    printf 'Wrong-source reconstruction unexpectedly created a runner Job.\n' >&2
    return 1
  fi

  log "Immutable reconstruction validation passed"
}

run_active_runner_inventory_validation() {
  local test_namespace="${inventory_namespace}"
  local active_pvc="r6-active-pvc"
  local queued_pvc="r6-queued-pvc"
  local seeder_pod="r6-active-seeder"
  local observer_pod="r6-inventory-observer"
  local runner_job=""

  log "Running active-runner inventory validation in ${test_namespace}"
  prepare_isolated_namespace "${test_namespace}"
  kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: ${active_pvc}
  namespace: ${test_namespace}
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
  kubectl wait -n "${test_namespace}" --for=jsonpath='{.status.phase}'=Bound --timeout=180s "pvc/${active_pvc}"

  apply_orchestrator_pod "${seeder_pod}" "${test_namespace}" "invalid.example/r6-pending:v1.0.0" 1

  local elapsed=0
  while [[ -z "${runner_job}" && "${elapsed}" -lt 90 ]]; do
    # Phase 5 resolves the user selector to a durable, exact snapshot proof
    # before it creates the target-mounted restore Job. The resolver is the
    # active runner this fixture deliberately leaves Pending.
    runner_job="$(kubectl get jobs -n "${test_namespace}" -l "backup.restic.io/source-pvc=${active_pvc},backup.restic.io/stage=repository-restore-resolve" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
    if [[ -n "${runner_job}" ]]; then
      break
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  if [[ -z "${runner_job}" ]]; then
    printf 'Seeder did not create the active restore-resolution runner for %s.\n' "${active_pvc}" >&2
    kubectl logs -n "${test_namespace}" "pod/${seeder_pod}" >&2 || true
    return 1
  fi
  wait_for_job_pod "${runner_job}" 180 "${test_namespace}"
  if kubectl get job -n "${test_namespace}" "${runner_job}" -o jsonpath='{.status.conditions[*].type}' | grep -Eq 'Complete|Failed'; then
    printf 'Inventory fixture runner %s became terminal before restart validation.\n' "${runner_job}" >&2
    return 1
  fi

  kubectl delete pod -n "${test_namespace}" "${seeder_pod}" --ignore-not-found --now
  kubectl label pvc -n "${test_namespace}" "${active_pvc}" backup.restic.io/enabled=false --overwrite
  kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: ${queued_pvc}
  namespace: ${test_namespace}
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
  kubectl wait -n "${test_namespace}" --for=jsonpath='{.status.phase}'=Bound --timeout=180s "pvc/${queued_pvc}"

  apply_orchestrator_pod "${observer_pod}" "${test_namespace}" "${image_ref}" 1 5s

  elapsed=0
  while ! kubectl logs -n "${test_namespace}" "pod/${observer_pod}" 2>/dev/null | grep -q 'reattaching inventoried runner'; do
    if (( elapsed >= 90 )); then
      printf 'Restarted orchestrator did not reattach the disabled PVC runner.\n' >&2
      kubectl logs -n "${test_namespace}" "pod/${observer_pod}" >&2 || true
      return 1
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  if ! wait_for_pod_phase "${observer_pod}" Failed "${test_namespace}" 60s; then
    printf 'Observer did not stop after the active runner Pending timeout.\n' >&2
    return 1
  fi
  if ! kubectl logs -n "${test_namespace}" "pod/${observer_pod}" 2>/dev/null | grep -q 'capacity remains reserved after non-terminal observation'; then
    printf 'Observer did not report that Pending runner capacity remained reserved.\n' >&2
    return 1
  fi
  local kind
  for kind in jobs pvc volumesnapshot; do
    if kubectl get "${kind}" -n "${test_namespace}" -l "backup.restic.io/source-pvc=${queued_pvc}" -o name | grep -q .; then
      printf 'Queued PVC %s created %s while disabled PVC runner consumed the only slot.\n' "${queued_pvc}" "${kind}" >&2
      return 1
    fi
  done
  kubectl get job -n "${test_namespace}" "${runner_job}" >/dev/null

  kubectl delete job -n "${test_namespace}" "${runner_job}" --ignore-not-found
  log "Active-runner inventory and Pending-observation validation passed"
}
