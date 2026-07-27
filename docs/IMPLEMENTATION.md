# Implementation Guide: Restic K8s Backup

This guide details the codebase structure, Go orchestrator CLI design, Kubernetes manifest setup via Jsonnet, and operation procedures (initialization and restoration) for the **restic-k8s-backup** application.

The approved contract is maintained in [REFACTOR_PLAN.md](REFACTOR_PLAN.md). This guide describes that target behavior; the plan identifies known implementation gaps and assigns them to later phases. The current code is not a competing specification.

---

## 1. Directory Structure

The project layout separates the Go implementation from the deployment configurations:

* **[cmd/backup-orchestrator](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator)**: Contains the Go implementation of the backup orchestrator. It is modularized into separate files covering:
  - Process wiring, signal handling, client initialization, logging, and exit status ([main.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/main.go))
  - Main loop and execution workflow ([orchestrator_run.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/orchestrator_run.go))
  - State detection and reconstruction ([orchestrator_state.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/orchestrator_state.go))
  - Kubernetes resource creation ([orchestrator_resources.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/orchestrator_resources.go))
  - Restic Job definition and execution ([orchestrator_job.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/orchestrator_job.go))
  - Transactional source-PVC finalization ([orchestrator_finalization.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/orchestrator_finalization.go))
  - Active resources cleanups ([cleanup.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/cleanup.go))
  - Helper functions ([orchestrator_helpers.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/orchestrator_helpers.go))
  - Types and labels configuration ([orchestrator_types.go](file:///Users/daleajackson/Developer/restic-k8s-backup/cmd/backup-orchestrator/orchestrator_types.go))
* **[internal/config](file:///Users/daleajackson/Developer/restic-k8s-backup/internal/config)**: Owns isolated CLI/environment loading, defaults, mode-aware validation, restore-selector validation, and test-only fault-injection settings.
* **[internal/pipeline](file:///Users/daleajackson/Developer/restic-k8s-backup/internal/pipeline)**: Owns pipeline identities, typed phases and outcomes, validated resource-group reconstruction, and legal in-process transitions. State values are opaque so orchestration code cannot assemble incompatible resource combinations.
* **[jsonnet](file:///Users/daleajackson/Developer/restic-k8s-backup/jsonnet)**: Templates defining the `CronJob`, `RBAC` roles, and default configuration parameters used to deploy the backup orchestrator in a production environment.
* **[testing/minikube](file:///Users/daleajackson/Developer/restic-k8s-backup/testing/minikube)**: Setup configurations, simulated resources, E2E runner scripts, and validation resources for local validation.

---

## 2. Go CLI Design

The orchestrator is written in Go and utilizes the official `client-go` SDK. It is a finite command-line process run by a Kubernetes `CronJob`; it is not a long-running controller and does not require custom CRDs or an operator.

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
- `--restic-image`: Version-pinned Docker image used for the restic runner jobs (default `restic/restic:0.18.1`).
- `--cluster-name`: Host/cluster identifier tagged on snapshots.
- `--default-keep-daily` and `--default-keep-weekly`: Retention settings for forgotten snapshots.
- `--max-concurrent-jobs`: Maximum active Restic backup, verification, and restore Jobs. Jobs discovered during restart count toward the same capacity.
- `--dry-run`: Enables dry-run mode where tasks are logged but no changes are made to the cluster.
- `--cleanup-managed-resources`: Runs explicit cleanup in the configured namespace scope and exits. It inventories and preflights the full scope, then deletes owned runners/Pods, derived PVCs, VolumeSnapshots, non-NFS PVs, and target-namespace runner credential Secrets in dependency order. Stable managed NFS infrastructure is last and is removed only after validating both sides of the PV/PVC pair and proving that no active Pod may still mount the claim. Inspection failures, active mounts, and same-named unmanaged resources are left untouched. The operator-owned source password Secret is never removed.
- `--cleanup-timeout`: Positive Go duration bounding the entire explicit managed-resource cleanup command (default `10m`). A deadline or cancellation stops later dependent phases, preserves resources whose safe deletion cannot be proven, and returns an actionable error; cleanup never force-deletes finalizers or unrelated Pods.
- `--log-level`: Logs filtering (e.g. `debug`, `info`, `warn`, `error`).

Configuration is validated before Kubernetes clients are created. Retention values must be non-negative, `--max-concurrent-jobs` must be at least one, duration and log-level values must be valid, and settings used only to create runner Jobs are not required by dry-run or explicit cleanup mode.

### Upgrade boundary for legacy pipeline resources

Ephemeral resources created before the `backup.restic.io/pipeline-id` metadata
was introduced are deliberately not resumed. Discovery reports them as a
`NeedsAttention` state because their relationship cannot be proven without
guessing. Run explicit managed-resource cleanup before deploying across that
upgrade boundary. Resources with a pipeline ID are grouped and validated and
remain resumable across ordinary upgrades.

### Environment Variables
- `JOB_NAME`: Populated from the parent Kubernetes Job via the Downward API so the orchestrator can detect work already completed in the current run.
- `POD_NAMESPACE`: Populated through the Downward API and used as the fallback namespace for the shared Restic password Secret.
- `KUBECONFIG`: Optional out-of-cluster Kubernetes client configuration path.
- `RESTORE_VERIFICATION_INTERVAL`: Optional Go duration string (for example `24h` or `168h`). When set, the orchestrator periodically verifies recoverability by restoring the exact Restic snapshot ID created by the current backup pipeline into a temporary PVC and comparing it with the source clone before cleanup.

---

## 3. Deployment Manifests (Jsonnet)

Manifest creation is handled declaratively using Jsonnet. The library in [jsonnet/backup.libsonnet](file:///Users/daleajackson/Developer/restic-k8s-backup/jsonnet/backup.libsonnet) exposes a function `backupOrchestrator` which accepts a single configuration object (containing fields such as `namespace`, `targetNamespace`, `snapshotClass`, etc., merged with default values) and generates:
- The **ServiceAccount** and associated **ClusterRole** / **ClusterRoleBinding** detailing least-privilege API permissions required (PVCs, Secrets, Pod logs, Jobs, VolumeSnapshots).
- The **CronJob** resource that executes the orchestrator container on the specified schedule, feeding in the customized flags and tracking execution runs via the Downward API `JOB_NAME` environment variable.

The CronJob keeps `spec.concurrencyPolicy: Forbid` so scheduled orchestrator runs do not overlap. Within a run, the scheduler counts every active Restic backup, verification, and restore Job, including work reconstructed after restart. Existing Jobs are observed rather than terminated if they already exceed a reduced limit, and no new runner starts until capacity is available.

### Stable NFS Infrastructure

For every target namespace, normal execution ensures or validates a managed static NFS PV/PVC pair and reuses it across runs. These resources are not ephemeral pipeline artifacts and are not deleted at the end of a normal run. Reconciliation preflights both names before creating either missing resource or repairing a stale binding UID. A resource is reusable only when its ownership metadata and relevant immutable configuration match; same-named unmanaged or incompatible resources cause an actionable error and remain untouched. A stale claim UID is cleared only on a proven-compatible managed PV after the paired PVC has also passed validation. Removal happens only through `--cleanup-managed-resources`, and ownership, resource-read, Pod-list, or active-mount uncertainty fails closed.

---

## 4. Restic Repository Operations

### Password Secret
Restic requires an encryption password to access repositories. You must provision an Opaque source `Secret` containing the repository password in the orchestrator namespace prior to deployment. Before creating Jobs, the orchestrator ensures an owned `backup-restic-credentials` Secret in every target namespace and updates its `password` key when the source value changes. A same-named unmanaged Secret or an incompatible immutable managed Secret is left untouched and fails the run. Runner Jobs populate `RESTIC_PASSWORD` with `SecretKeyRef`, so the password is absent from the Job specification. Normal workflow cleanup retains the target Secret; only `--cleanup-managed-resources` may delete it after ownership validation, and it never deletes the source Secret.

### Restic image upgrades

The default runner image is pinned to `restic/restic:0.18.1`. To upgrade,
review the upstream Restic release notes and repository compatibility, set the
new version in the environment's `resticImage` field, render and review the
manifests, and run the Go checks plus the minikube smoke scenario. Change the
library and CLI defaults only after that version is accepted for all new
deployments; floating tags such as `latest` are not supported defaults.

### Automatic Initialization
When a backup Job is created, it checks whether a restic repository already exists under the corresponding subfolder on the NFS target. If missing, it initializes the repository (`restic init`) before backing up data.

### Periodic Restore Verification
When `RESTORE_VERIFICATION_INTERVAL` is configured and a PVC's `backup.restic.io/last-restore-validation-timestamp` annotation is missing or older than the configured interval, the orchestrator extends the normal backup flow:
1. Keep the snapshot and clone PVC alive after the backup job succeeds.
2. Create a second temporary PVC with the same shape as the source PVC.
3. Capture the exact Restic snapshot ID from the backup result, then launch a verification Job that restores that ID into the temporary PVC and runs `diff -qr` against the snapshot clone.
4. After comparison succeeds, persist backup and verification success metadata on the source PVC, including the exact snapshot identity.
5. Only after durable finalization succeeds, delete the backup Job, verification Job, clone PVC, verification PVC, and VolumeSnapshot.

If verification fails, the orchestrator records `VerificationFailed` as the
latest attempt and preserves the complete pipeline evidence group: backup and
verification Jobs, clone PVC, verification PVC, and VolumeSnapshot. Subsequent
runs reconstruct the same failed result rather than rerunning Restic. Inspect
the retained artifacts, correct the underlying problem, then run
`--cleanup-managed-resources`; the next normal run starts a fresh backup and
verification pipeline. If durable finalization itself fails, the same evidence
remains so a restart can retry the PVC patch before any cleanup.

Runner Jobs have no automatic `ttlSecondsAfterFinished`. Successful Jobs are
deleted by ownership-aware workflow cleanup only after durable PVC
finalization. Completed evidence therefore remains available across an
arbitrarily long interruption; failed verification evidence remains until
explicit managed-resource cleanup.

### Safety Check and Auto-Restoration
To prevent data loss on cluster recreate:
1. When a targeted PVC lacks backup annotations, the bootstrap workflow checks whether a Restic repository exists and whether the source clone is empty (ignoring `lost+found`). This probe is not a successful backup.
2. Bootstrap restore and normal backup remain distinct operations with distinct durable outcomes.
3. If the repository exists:
   - If the PVC is empty, the orchestrator records a bootstrap-required backup attempt and starts a distinct bootstrap Restore Job. The Job resolves `latest` to an exact Restic snapshot ID, and the orchestrator records that restore identity durably before deleting the Job.
   - If the PVC is not empty, the orchestrator fails with a safety-lock outcome, preventing overwrites.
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
   The orchestrator validates this selector before using it in Kubernetes metadata, an environment variable, or a Restic command.
3. **Execute**: Run the orchestrator. If you only want to process restores and avoid running backups, trigger it in restore-only mode:
   ```bash
   backup-orchestrator --restore-only
   ```
4. **Finalization**: The orchestrator launches the Restore Job, restores the data, and durably records the restore-specific outcome and resolved exact snapshot ID before deleting the Job or clearing the trigger. If persistence fails, completed evidence remains for retry.
5. **Resume Workloads**: Scale your workloads back up.

### Manual CLI Restore (Fallback)
1. **Create a Restore PVC**: Define and apply a target `PersistentVolumeClaim` (e.g., `app-restore-pvc`) with equivalent size to mount the restored data.
2. **Deploy the Restore Job**: Run a one-off Kubernetes Job mounting the target Restore PVC and the managed NFS PVC in that namespace. Specify:
   - `RESTIC_REPOSITORY` pointing to the exact target path (e.g., `/mnt/restic-nfs/<namespace>-<pvc-name>`).
   - `RESTIC_PASSWORD` sourced from the namespace-local `backup-restic-credentials` Secret (or another explicitly provisioned Secret for a fully manual workflow).
   - A shell command that runs `restic restore latest:/data --target /target` to restore the backed-up `/data` subtree directly onto the PVC root.
3. **Verify and Update Apps**:
   - Check the Job logs to verify restic completed successfully.
   - Delete the temporary Restore Job.
   - Configure application workloads to mount the newly restored PVC.
