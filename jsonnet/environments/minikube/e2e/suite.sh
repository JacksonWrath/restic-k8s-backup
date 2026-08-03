#!/usr/bin/env bash

run_shared_read_only_validations() {
  if [[ "${run_restore_test}" != "1" ]]; then
    run_finalized_cleanup_reconstruction
    return
  fi

  if [[ "${parallel_tests}" == "1" ]]; then
    run_parallel_tests \
      "durable cleanup reconstruction:run_finalized_cleanup_reconstruction" \
      "standalone restore:run_restore_validation"
    return
  fi

  run_finalized_cleanup_reconstruction
  run_restore_validation
}

run_parallelizable_validations() {
  if [[ "${parallel_tests}" == "1" ]]; then
    run_parallel_tests \
      "immutable reconstruction:run_reconstruction_spec_validation" \
      "active-runner inventory:run_active_runner_inventory_validation"
    return
  fi

  log "Parallel E2E execution disabled"
  run_reconstruction_spec_validation
  run_active_runner_inventory_validation
}

main() {
  if (( $# != 0 )); then
    printf 'Usage: %s\n' "$0" >&2
    return 2
  fi

  setup_cluster
  run_backup_validation
  run_explicit_retention_validation
  run_committed_history_contradiction_validation

  # Both tests depend on the baseline repository, but the cleanup-only path
  # mutates only a synthetic VolumeSnapshot while the standalone restore reads
  # the repository into its own target PVC.
  run_shared_read_only_validations

  # Candidate verification is part of repository acceptance, not restore
  # selection. Run it before isolated namespaces mount and release the shared
  # hostPath-backed repository simulation.
  run_orchestrator_failure_validation

  # These scenarios use separate namespaces, source PVCs, runner Jobs, copied
  # credentials, and managed NFS pairs. They are the safe concurrency group.
  run_parallelizable_validations
  # The deployed CronJob intentionally scans all namespaces. Remove isolated
  # fixtures before later shared CronJob runs can discover them.
  cleanup_isolated_namespaces

  if [[ "${run_restore_test}" == "1" ]]; then
    # All restore scenarios mutate default/mock-app-pvc or the shared CronJob
    # mode and therefore remain deliberately serialized.
    run_restore_only_probe_validation
    run_auto_restore_validation
    run_manual_restore_trigger_validation
  fi

  # Explicit cleanup deletes the shared managed NFS pair, so it must be last.
  run_nfs_cleanup_validation
  cleanup_cluster

  log "Minikube test run completed successfully"
  printf 'Job name: %s\n' "${job_name}"
}
