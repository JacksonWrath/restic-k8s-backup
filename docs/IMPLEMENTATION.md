# Implementation Guide: Restic K8s Backup

This guide details the codebase structure, Go orchestrator CLI design, Kubernetes manifest setup via Jsonnet, and operation procedures (initialization and restoration) for the **restic-k8s-backup** application.

---

## 1. Directory Structure

The project layout separates the Go implementation from the deployment configurations:

* **[cmd/backup-orchestrator](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator)**: Contains the Go implementation of the backup orchestrator. It is modularized into separate files covering:
  - CLI entry point, flag parsing, client initialization ([main.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/main.go))
  - Main loop and execution workflow ([orchestrator_run.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/orchestrator_run.go))
  - State detection and reconstruction ([orchestrator_state.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/orchestrator_state.go))
  - Kubernetes resource creation ([orchestrator_resources.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/orchestrator_resources.go))
  - Restic Job definition and execution ([orchestrator_job.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/orchestrator_job.go))
  - Active resources cleanups ([cleanup.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/cleanup.go))
  - Helper functions ([orchestrator_helpers.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/orchestrator_helpers.go))
  - Types and labels configuration ([orchestrator_types.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/orchestrator_types.go))
* **[jsonnet](file:///Users/daleajackson/Developer/restic-k8s-backup/jsonnet)**: Templates defining the `CronJob`, `RBAC` roles, and default configuration parameters used to deploy the backup orchestrator in a production environment.
* **[testing/minikube](file:///Users/daleajackson/Developer/restic-k8s-backup/testing/minikube)**: Setup configurations, simulated resources, E2E runner scripts, and validation resources for local validation.

---

## 2. Go CLI Design

The orchestrator is written in Go and utilizes the official `client-go` SDK. It runs as a Kubernetes controller that handles the orchestrator lifecycle directly without requiring custom CRD controllers or operators.

### CLI Parameters
The orchestrator accepts command-line parameters to customize the execution context:
- `--namespace`: Target namespace to query for PVCs. Leave empty to scan all namespaces the orchestrator can access.
- `--restic-secret-namespace`: Namespace containing the shared restic password `Secret`. When deployed through Jsonnet, this is set to the controller namespace.
- `--nfs-server`: Hostname or IP address of the external NFS server.
- `--nfs-path`: Export path on the external NFS server.
- `--nfs-subpath`: Optional subpath within the NFS export path.
- `--nfs-csi-driver`: Name of the NFS CSI driver installed on the cluster (defaults to `nfs.csi.k8s.io`).
- `--default-snapshot-class`: Default VolumeSnapshotClass to use for provisioning snapshots (defaults to `rook-ceph-block`).
- `--restic-secret-name` and `--restic-secret-key`: Secret name and key containing the repository password.
- `--restic-image`: Docker image used for the restic runner jobs.
- `--cluster-name`: Host/cluster identifier tagged on snapshots.
- `--default-keep-daily` and `--default-keep-weekly`: Retention settings for forgotten snapshots.
- `--max-concurrent-jobs`: Concurrency limit for parallel backup executions.
- `--dry-run`: Enables dry-run mode where tasks are logged but no changes are made to the cluster.
- `--cleanup-managed-resources`: Instructs the orchestrator to find and delete all Kubernetes resources created/managed by it (labeled with `backup.restic.io/managed-by: restic-backup-orchestrator`) and exit.
- `--log-level`: Logs filtering (e.g. `debug`, `info`, `warn`, `error`).

### Environment Variables
- `JOB_NAME`: Populated from the parent Kubernetes Job via the Downward API so the orchestrator can detect work already completed in the current run.
- `RESTORE_VERIFICATION_INTERVAL`: Optional Go duration string (for example `24h` or `168h`). When set, the orchestrator periodically verifies restic recoverability by restoring the most recent backup into a temporary PVC and comparing it with the snapshot clone before cleanup.

---

## 3. Deployment Manifests (Jsonnet)

Manifest creation is handled declaratively using Jsonnet. The library in [jsonnet/backup.libsonnet](file:///Users/daleajackson/Developer/restic-k8s-backup/jsonnet/backup.libsonnet) exposes a function `backupOrchestrator` which accepts a single configuration object (containing fields such as `namespace`, `targetNamespace`, `snapshotClass`, etc., merged with default values) and generates:
- The **ServiceAccount** and associated **ClusterRole** / **ClusterRoleBinding** detailing least-privilege API permissions required (PVCs, Secrets, Pod logs, Jobs, VolumeSnapshots).
- The **CronJob** resource that executes the orchestrator container on the specified schedule, feeding in the customized flags and tracking execution runs via the Downward API `JOB_NAME` environment variable.

---

## 4. Restic Repository Operations

### Password Secret
Restic requires an encryption password to access repositories. You must provision an Opaque `Secret` containing the repository password in the orchestrator namespace prior to deployment. The orchestrator references this Secret and forwards the password to runner jobs via the `RESTIC_PASSWORD` environment variable.

### Automatic Initialization
When a backup Job is created, it checks whether a restic repository already exists under the corresponding subfolder on the NFS target. If missing, it initializes the repository (`restic init`) before backing up data.

### Periodic Restore Verification
When `RESTORE_VERIFICATION_INTERVAL` is configured and a PVC's `backup.restic.io/last-restore-validation-timestamp` annotation is missing or older than the configured interval, the orchestrator extends the normal backup flow:
1. Keep the snapshot and clone PVC alive after the backup job succeeds.
2. Create a second temporary PVC with the same shape as the source PVC.
3. Launch a verification Job that restores `latest` from restic into that PVC and runs `diff -qr` against the snapshot clone.
4. Only after the comparison succeeds, delete the backup Job, verification Job, clone PVC, verification PVC, and VolumeSnapshot, then stamp the source PVC with both backup success metadata and a fresh `backup.restic.io/last-restore-validation-timestamp`.

If the verification step fails, the orchestrator still reports the overall PVC run as failed, but it now preserves the verification Job, temporary restore PVC, clone PVC, and VolumeSnapshot so you can inspect the failed restore and compare data in-cluster.

### Safety Check and Auto-Restoration
To prevent data loss on cluster recreate:
1. When a targeted PVC lacks backup annotations, the orchestrator sets `CHECK_EMPTY_SAFETY=true` on the Backup Job.
2. The Backup Job checks if a restic repository already exists for the PVC on the NFS share, and inspects if the clone volume is empty (ignoring `lost+found`).
3. If the repository exists:
   - If the PVC is empty, the job exits with **exit code 10**. The orchestrator cleans up the backup resources and triggers an automatic Restore Job for the `latest` snapshot.
   - If the PVC is not empty, the job exits with **exit code 11**. The orchestrator cleans up and fails, preventing overwrites.
4. You can pass `--restore-only` CLI parameter (or `restoreOnly: true` in tanka) to make the orchestrator run in restore-only mode, only processing these restores and skipping regular backups.

---

## 5. Restore Walkthrough

Restoration can be handled automatically, declaratively via annotations, or manually via raw restic CLI commands.

### Declarative Restore (Recommended)
1. **Prepare Workloads**: Scale down the workloads mounting the target PVC (e.g. scale Deployment replicas to `0`) to release file locks.
2. **Trigger Restore**: Annotate the target PVC with a restore trigger:
   ```bash
   # Restore latest snapshot
   kubectl annotate pvc app-data-pvc backup.restic.io/restore-trigger="latest"
   # Or a specific snapshot ID
   kubectl annotate pvc app-data-pvc backup.restic.io/restore-trigger="3a0c598b"
   ```
3. **Execute**: Run the orchestrator. If you only want to process restores and avoid running backups, trigger it in restore-only mode:
   ```bash
   backup-orchestrator --restore-only
   ```
4. **Finalization**: The orchestrator launches the Restore Job, restores the data, tags the snapshot in restic with `restored-at:<timestamp>`, removes the `restore-trigger` annotation from the PVC, and writes success annotations.
5. **Resume Workloads**: Scale your workloads back up.

### Manual CLI Restore (Fallback)
1. **Create a Restore PVC**: Define and apply a target `PersistentVolumeClaim` (e.g., `app-restore-pvc`) with equivalent size to mount the restored data.
2. **Deploy the Restore Job**: Run a one-off Kubernetes Job mounting the target Restore PVC and the global NFS PVC. Specify:
   - `RESTIC_REPOSITORY` pointing to the exact target path (e.g., `/mnt/restic-nfs/repos/<namespace>-<pvc-name>`).
   - `RESTIC_PASSWORD` sourced from the repo password Secret.
   - A shell command that runs `restic restore latest --target /target` to restore the backup data onto the PVC.
3. **Verify and Update Apps**:
   - Check the Job logs to verify restic completed successfully.
   - Delete the temporary Restore Job.
   - Configure application workloads to mount the newly restored PVC.
