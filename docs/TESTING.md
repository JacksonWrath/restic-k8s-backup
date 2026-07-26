# Local Cluster Testing Guide (Minikube)

This document provides a guide for testing the **restic-k8s-backup** application locally in a `minikube` cluster. It covers the E2E automation script, prerequisite CSI snapshot configuration, simulated NFS setups, and testing scenarios.

---

## 1. Automated E2E Run

For automated, single-command validation, run the E2E script:

```bash
make e2e
```

### What it does:
1. **Cluster Setup**: Starts or connects to a `minikube` cluster and enables the `volumesnapshots` and `csi-hostpath-driver` addons.
2. **Mock Environment**: Deploys the mock NFS simulation, repository credentials, and a stateful test application.
3. **Build & Deploy**: Builds the orchestrator container locally and loads it into the minikube registry.
4. **Execution**: Compiles the backup CronJob from Jsonnet, triggers a manual backup run, and verifies that the orchestrator successfully creates snapshots/clones, runs backups, and updates the source PVC annotations.
5. **Built-in Restore Verification**: Forces a short `RESTORE_VERIFICATION_INTERVAL`, verifies that the orchestrator restores into a temporary PVC, validates the contents, and stamps `backup.restic.io/last-restore-validation-timestamp`.
6. **Restore & Validation**: Deploys a mock restore Job, restores data onto a new PVC, launches a verification Pod, and verifies the sha256 checksum of data files.
7. **Orchestrated Restore Validation**: Recreates an empty source PVC for bootstrap restore, then exercises a manual restore trigger. Both paths must stamp restore-specific success metadata and must not stamp backup success.
8. **Negative Restore Validation**: Runs a second orchestrator Job in a test-only failure mode that mutates the snapshot clone before built-in restore verification, then verifies that the orchestrator Job itself fails, reports the verification failure in logs, and preserves the verification artifacts for inspection.
9. **Cleanup**: Automatically cleans up all Kubernetes test resources upon completion.

---

## 2. Prerequisite CSI and Storage Configuration

To run manual validation or debug issues, set up the minikube CSI and NFS simulation:

### Volume Snapshots Addons
Since Minikube's default storage class does not support snapshots, enable the Kubernetes CSI hostpath driver:
```bash
minikube addons enable volumesnapshots
minikube addons enable csi-hostpath-driver
```
Then, register the VolumeSnapshotClass by applying [csi-hostpath-snapshotclass.yaml](file:///Users/daleajackson/Developer/restic-k8s-backup/testing/minikube/csi-hostpath-snapshotclass.yaml).

### NFS Simulation
To simulate external backups, apply [local-nfs-simulation.yaml](file:///Users/daleajackson/Developer/restic-k8s-backup/testing/minikube/local-nfs-simulation.yaml). This provisions a simulated PV/PVC mapping to `/tmp/restic-nfs-test` inside the minikube node.

### Stateful Mock App & Credentials
- Create a test repository password Secret by applying [restic-secret.yaml](file:///Users/daleajackson/Developer/restic-k8s-backup/testing/minikube/restic-secret.yaml).
- Deploy the mock application by applying [mock-app.yaml](file:///Users/daleajackson/Developer/restic-k8s-backup/testing/minikube/mock-app.yaml). This pod continuously writes log data and maintains a sentinel file (`/data/configs/restore-check.txt`) used for integrity validation.

---

## 3. End-to-End Test Scenarios

The E2E suite and manual validation cover the following key resilience scenarios:

### Test Scenario 1: Happy Path E2E Backup
Trigger a one-off backup Job from the orchestrator CronJob and watch the lifecycle. Verify that:
1. A `VolumeSnapshot` is created and transitions to `Ready`.
2. A temporary Clone PVC is provisioned from the snapshot.
3. A Restic Job runs, mounts the clone, initializes/backs up to the NFS target, and forgets/prunes according to the retention settings.
4. When `RESTORE_VERIFICATION_INTERVAL` is set, the orchestrator provisions a temporary restore PVC, restores the exact Restic snapshot ID produced by that backup, compares the restored files to the clone, and stamps `last-restore-validation-timestamp`.
5. Ephemeral resources are cleaned up, and the source PVC receives completion annotations (`last-backup-run`, `last-backup-timestamp`, `last-backup-status: "Succeeded"`).

### Test Scenario 2: Signal Termination & Resumption
Verify that killing the orchestrator pod mid-run does not disrupt running backups.
- Remove run marker annotations from the mock PVC.
- Trigger a backup run and terminate the orchestrator Pod immediately after the restic runner Job has been spawned.
- Verify that the active restic runner Pod continues running to completion independently in the cluster.

### Test Scenario 3: State Reconstruction and Log Re-attachment
Verify that starting a new orchestrator Pod allows it to re-attach to the still-running backup Job from Scenario 2.
- Start a new orchestrator Job (passing the same `JOB_NAME` environment context).
- The logs should output `PVC is in state: JobActive`, and show the orchestrator streaming logs from the running runner Pod and cleaning up normally when complete.

### Test Scenario 4: Offline Job Completion
Verify that the orchestrator handles jobs that finish while it is completely offline.
- Trigger a run, wait until the restic runner Job is spawned, and delete the orchestrator Job.
- Wait for the runner Job to finish execution.
- Launch a new orchestrator instance. Verify it detects `PVC is in state: JobCompleted`, performs final resource cleanup, and stamps successful annotations on the source PVC.

### Test Scenario 5: Skip Redundant Executions
Verify that running the orchestrator twice in the same CronJob invocation doesn't perform redundant work.
- Execute a backup run and let it complete.
- Trigger a second execution using the same `JOB_NAME` environment variable.
- Verify that the orchestrator logs `Skipping PVC: already successfully backed up in run...` and does not spawn new snapshots or jobs.

### Test Scenario 6: Concurrency Semaphore Enforcement
Verify that the orchestrator limits concurrent execution of backup pipelines.
- Create multiple mock PVCs labeled for backup.
- Set `--max-concurrent-jobs=1` in the manifest and run the orchestrator.
- Verify that only one backup Job runs at any single moment. Subsequent pipelines should start sequentially.

### Test Scenario 7: Data Integrity & Restore Verification
Verify that the backed up data can be successfully restored:
1. **Restore**: Apply [local-restore-test.yaml](file:///Users/daleajackson/Developer/restic-k8s-backup/testing/minikube/local-restore-test.yaml) to create `mock-app-restore-pvc` and run a restore Job that pulls from the simulated NFS repository. The job executes `restic restore latest:/data --target /target` to restore the backed-up `/data` subtree at the target PVC root.
2. **Validation**: Apply [restore-validator.yaml](file:///Users/daleajackson/Developer/restic-k8s-backup/testing/minikube/restore-validator.yaml) to mount the restored PVC on a sleeping verification Pod. Run a hash check to compare the restored files with the source:
   ```bash
   kubectl exec -n default mock-app -- sha256sum /data/configs/restore-check.txt
   kubectl exec -n default restore-validator -- sha256sum /target/configs/restore-check.txt
   ```
   Verify that the hashes are identical and the log files are fully restored.
