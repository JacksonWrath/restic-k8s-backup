# restic-k8s-backup - The Human's Comment

This is a single-shot orchestrator that snapshots specifically-labeled PVCs, mounts them in a restic backup pod with another static PVC to be the restic repo target, backs up the whole volume, then deletes the snapshot. It can also, at a specified interval, perform a restore and verify the restore matches the snapshot it just backed up. The orchestrator expects to be fired on a schedule using a CronJob.

I wanted a simple utility that backs up my PVCs in my homelab and verifies they're actually valid (looking at you Kasten...), and I wanted it to back them up to an NFS share. Nothing for that seemed to really exist, so I made Gemini and Codex make me one. (Honestly, k8up could do what I want, but is over-complicated for my needs on scheduling, policies, and restoration.)

# AI Slop Follows (with a few more edits of my own) 

A lightweight, highly resilient, and declarative Kubernetes-native backup orchestrator designed for personal Kubernetes clusters (homelabs). It automates point-in-time backups of CSI-compliant PersistentVolumeClaims (PVCs) to an external NFS target using **Restic**.


---

## What it Does

The orchestrator utilizes the **Snapshot-and-Clone** pattern to back up live persistent volumes without disrupting active workloads. It runs as a Go CLI via a Kubernetes `CronJob` and executes the following lifecycle for each targeted PVC:

1. **Discovery**: Scans for PVCs labeled with `backup.restic.io/enabled: "true"`.
2. **Snapshot**: Creates a `VolumeSnapshot` CRD object from the source PVC.
3. **Clone**: Provisions a temporary Clone PVC referencing the snapshot.
4. **Backup**: Launches a temporary Restic runner Job that mounts the Clone PVC (Read-Only) and mounts the shared NFS repository. It runs:
   - `restic init` (if the repository doesn't exist on the NFS share yet).
   - `restic backup` of the clone data.
   - `restic forget` and `restic prune` to enforce retention rules.
5. **Verify (Optional)**: If `restoreVerificationInterval` is set, the orchestrator provisions a temporary restore PVC, restores the exact Restic snapshot ID produced by this pipeline, and runs a `diff` against the clone to verify integrity.
6. **Durable Finalization**: Reads the runner outcome and updates the source PVC with the attempt, result, and exact snapshot identity needed for resumption.
7. **Cleanup**: Only after durable finalization succeeds, deletes the ephemeral Restic Jobs, Clone PVCs, verification PVCs, and VolumeSnapshots. The managed NFS PV/PVC is retained for reuse.

### Key Features
- **Resilience & Resumption**: If the orchestrator is terminated (e.g. node eviction or OOM), a restarted instance reconstructs the pipeline from spec-validated Kubernetes resources and durable source-PVC metadata. It reattaches to running Jobs, resumes finalization, or performs cleanup-only work without rerunning an already finalized pipeline.
- **Concurrency Limiting**: Counts every active Restic backup, verification, restore, and restore-only bootstrap-probe Job against the configured capacity, including Jobs discovered before PVC filtering after a restart.
- **Automated Verification**: Periodically restores backups and compares their contents with the point-in-time clone to check recoverability.

## What it *Doesn't* Do

- **Manifest / k8s state backup** -- After having to rebuild my home cluster twice, I strictly define my cluster state in another repo, and expect that the entire cluster could be recreated from that repo.
- **Application-consistent snapshots** -- Not worth the complexity of making this work, because most of my apps are not HA nor natively support some sort of pause signal. Nothing is busy enough that most snapshots would be invalid; I can just restore the previous week's snapshot.

## Behavioral Contract

The approved behavioral contract is summarized below and maintained in
[docs/DESIGN.md](docs/DESIGN.md). Current code boundaries and verification
procedures are documented in [docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md)
and [docs/TESTING.md](docs/TESTING.md).

- **Success**: A backup succeeds only when Restic creates a snapshot and its exact ID is captured. When verification is due, that same ID must be restored and compared with the clone that was backed up. Restore, bootstrap restore, no-op, and backup outcomes are distinct.
- **Verification recovery**: A failed verification is recorded separately from backup success and retains the complete pipeline evidence for inspection. After correcting the cause, run explicit managed-resource cleanup; the next normal run creates a fresh pipeline.
- **Ownership and identity**: Related ephemeral resources carry management, source, operation, stage, and pipeline identity. A matching name or metadata alone is never sufficient to adopt, mutate, observe as authoritative, or delete a resource: immutable workflow relationships and exact Job/Pod controller UIDs are validated first. Conflicting or incomplete groups require attention rather than a newest-resource guess.
- **Resumption**: Kubernetes resources and durable PVC metadata are the state store. Completed runner evidence remains available until the source PVC result is durably finalized; remaining resources for that finalized pipeline reconstruct as cleanup-only work.
- **Cleanup**: Read the runner outcome first, persist the source PVC result second, and clean up ephemeral resources last. Failed finalization preserves evidence. Cleanup is ownership-aware, ordered, bounded, and fails closed if listing, ownership validation, or active-mount inspection fails.
- **Concurrency**: Every active backup, verification, restore, and bootstrap-probe Job consumes one slot. Inventory happens before PVC selection and restore-only filtering. Existing Jobs are reattached even if a reduced limit is already exceeded, but no new runner starts until capacity is available. A Pending timeout or observation failure keeps the slot reserved and stops queued dispatch for that run. The deployment keeps `CronJob.spec.concurrencyPolicy: Forbid`.
- **NFS infrastructure**: The orchestrator ensures one stable managed NFS PV/PVC pair per target namespace. Normal runs validate and reuse it; only explicit managed-resource cleanup may remove it. Same-named unmanaged or incompatibly configured resources are rejected and left untouched.

---

## Getting Started

Before deploying the orchestrator, you must set up the prerequisite resources in your cluster.

### 1. Prerequisites

#### A. CSI Snapshot Controller & VolumeSnapshotClass
Ensure your Kubernetes cluster has the CSI external-snapshotter and a compatible CSI driver (e.g., Rook-Ceph CSI, CSI Hostpath) installed. You must register a `VolumeSnapshotClass`.

Example `VolumeSnapshotClass` (using Ceph):
```yaml
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshotClass
metadata:
  name: rook-ceph-block
driver: rook-ceph.rbd.csi.ceph.com
deletionPolicy: Delete
parameters:
  clusterID: rook-ceph
  pgAssociatedPoolName: replicapool
```

#### B. External NFS Share & NFS CSI Driver
The cluster **must have the NFS CSI driver (`nfs.csi.k8s.io`) installed**. Configure an external NFS server (or other shared network filesystem) to store the restic repositories.

You provide the NFS server hostname/IP (`nfsServer`) and export path (`nfsPath`). The backup orchestrator ensures a stable, managed static CSI-backed `PersistentVolume` and `PersistentVolumeClaim` in each target namespace. Normal runs validate and reuse these resources; they are removed only by explicit managed-resource cleanup. A same-named unmanaged resource or a managed resource with incompatible immutable configuration is an error and is never adopted or rewritten implicitly.

Configured parameters:
- `nfsServer`: Hostname or IP of the external NFS server (e.g., `10.0.0.50` or `nfs-server.internal`).
- `nfsPath`: Export path on the NFS server (e.g., `/exports/restic-repos`).
- `nfsSubpath` (optional): Optional subpath appended to the export path.
- `nfsCsiDriver`: CSI driver name (defaults to `nfs.csi.k8s.io`).

#### C. Restic Encryption Secret
Restic requires an encryption password to access repositories. Create an Opaque source Secret in the orchestrator's namespace (default namespace: `backup-system`) containing the password:

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: restic-repository-password
  namespace: backup-system
type: Opaque
stringData:
  password: "your-secure-encryption-password-here"
```

Before starting runners, the orchestrator copies this value into its owned
`backup-restic-credentials` Secret in each target namespace. Runner Jobs use a
`SecretKeyRef`; the password is never stored literally in a Job specification.
The source Secret is operator-owned and is never adopted or removed. Target
copies are rotated on normal runs and removed only by explicit managed-resource
cleanup.

### 2. Enable Backups on PVCs

Annotate and label the PVCs you wish to back up. The orchestrator will automatically discover them:

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: app-data-pvc
  namespace: apps
  labels:
    backup.restic.io/enabled: "true"
  annotations:
    # (Optional) Override defaults
    backup.restic.io/snapshot-class: "rook-ceph-block"
    backup.restic.io/retention-keep-daily: "7"
    backup.restic.io/retention-keep-weekly: "4"
spec: ...
```

---

## Configuration & Customization

The orchestrator deployment manifests are declared using **Jsonnet** (compatible with **Tanka**). Sane defaults are specified in [jsonnet/backup.libsonnet](jsonnet/backup.libsonnet).

### Sane Custom Settings (Overrides)

When importing `backup.libsonnet` and calling `backupOrchestrator(config)`, you can override key properties. Below is a list of parameters you might choose to customize:

| Parameter | Default Value | Description / Recommended Overrides |
|---|---|---|
| `schedule` | `'0 2 * * *'` | The CronJob schedule. Default runs daily at 2:00 AM. For active environments, consider setting it to `'0 */12 * * *'` (every 12 hours). |
| `maxConcurrentJobs` | `3` | Maximum active Restic backup, verification, restore, and bootstrap-probe Jobs. For resource-constrained clusters, set this to `1` or `2` to limit CPU/Memory/NFS-IO stress. |
| `restoreVerificationInterval` | `""` (Disabled) | Enable periodic automated recovery testing. Set to a Go duration string like `'168h'` (weekly validation) or `'24h'` (daily validation) to automatically run recovery validation. |
| `restoreOnly` | `false` | If set to `true`, the orchestrator skips regular backups, processes explicit restore triggers, and runs non-backup bootstrap eligibility probes for untriggered state-less PVCs. |
| `targetNamespace` | `""` | Namespace to scan for enabled PVCs. If left empty, the orchestrator scans all namespaces it has RBAC permissions to access. |
| `clusterName` | `'kubernetes'` | A name used to tag Restic snapshots, helping differentiate backups if multiple clusters backup to the same NFS share. |
| `namespace` | `'backup-system'` | The Kubernetes namespace where the orchestrator controller (CronJob, Secret reference) is deployed. |
| `snapshotClass` | `'rook-ceph-block'` | Default VolumeSnapshotClass used if the target PVC doesn't specify one. |
| `nfsServer` | `""` (Required) | Hostname or IP of the external NFS server storing restic repositories. |
| `nfsPath` | `""` (Required) | Export path on the external NFS server. |
| `nfsSubpath` | `""` | Optional subpath appended to the NFS export path. |
| `nfsCsiDriver` | `'nfs.csi.k8s.io'` | CSI driver name used for static NFS PersistentVolumes. |
| `resticSecretName` | `'restic-repository-password'` | Secret name housing the Restic repository encryption password. |
| `resticImage` | `'restic/restic:0.18.1'` | Pinned Restic runner image. Override only with a version tested by the upgrade procedure below. |

---

## Manually Triggering Runs

If you want to trigger the orchestrator immediately without waiting for the CronJob schedule, Kubernetes provides a native mechanism to spawn a one-off `Job` from the `CronJob` template:

### 1. Triggering a Backup Run Immediately
To trigger a backup scan across all PVCs immediately:
```bash
kubectl create job --from=cronjob/backup-orchestrator manual-backup-run -n backup-system
```
This creates a one-off Job named `manual-backup-run` using the CronJob's Pod template and executes it immediately.

### 2. Triggering a Restore Run Immediately
If you have annotated one or more PVCs with a restore trigger (e.g. `backup.restic.io/restore-trigger: "latest"`) and want to process the restores immediately without executing backups on other PVCs:
1. Set the Tanka config parameter `restoreOnly: true` in your environment definition and deploy it. This updates the CronJob manifest to run with the `--restore-only` flag.
2. Trigger the run:
   ```bash
   kubectl create job --from=cronjob/backup-orchestrator manual-restore-run -n backup-system
   ```
3. Set `restoreOnly: false` and re-deploy to revert back to standard scheduling.

### 3. Explicit Managed-Resource Cleanup

Cleanup is a separate maintenance operation, not part of a successful backup run. Invoke the orchestrator image as a one-off Job using its normal ServiceAccount and the `--cleanup-managed-resources` flag. Add `--namespace=<target-namespace>` to restrict cleanup; without it, the command scans every namespace allowed by RBAC. The command has a 10-minute overall deadline by default; use `--cleanup-timeout=<duration>` to select another positive Go duration.

The command inventories and preflights the full cleanup scope before mutation, then deletes owned runner Jobs/Pods, derived PVCs, VolumeSnapshots, non-NFS PVs, and per-target runner credential Secrets in dependency order. To remove stable NFS infrastructure, pass the same `--nfs-server`, `--nfs-path`, optional `--nfs-subpath`, and `--nfs-csi-driver` configuration used by normal reconciliation. Without sufficient configuration, independently validated pipeline cleanup may proceed, but the NFS pair is preserved and the command returns an actionable error. The pair is removed last, only when both resources match the expected immutable configuration and no active Pod may still mount the claim. A timeout or safety failure stops later dependent phases and reports the resources that remain; it never triggers force deletion. The operator-provisioned source credential Secret is never deleted. Same-named unmanaged resources, incompatible managed resources, active mounts, and resources whose ownership or Pod usage cannot be inspected are preserved. Review the one-off Job logs before returning to scheduled operation.

### Upgrading Restic

Restic runner upgrades are deliberate repository changes. Review the upstream
release notes and repository-format compatibility, change the `resticImage`
version in your Jsonnet environment (and the library default only when adopting
that version repository-wide), render the manifests, then run `go test ./...`,
`go vet ./...`, and the minikube smoke scenario before deployment. Do not use a
floating `latest` tag.

---

## Restore Walkthrough

Restoration can be handled automatically by the orchestrator (during disaster recovery), triggered declaratively via annotations, or executed manually as a fallback.

### 1. Automatic Disaster Recovery (Safety Lock Auto-Restore)
If your entire cluster is lost and rebuilt:
1. Re-apply your PersistentVolumeClaims (PVCs) matching the original names and namespaces. They will start empty and lack backup annotations.
2. The orchestrator discovers the PVC and applies the safety lock before any bootstrap restore:
   - During a normal run, the snapshot-and-clone backup preflight detects an existing repository. An empty clone triggers a distinct `bootstrap-restore`; a non-empty clone is rejected rather than overwriting repository history.
   - During `--restore-only`, an untriggered PVC with no durable state first runs a distinct `bootstrap-probe` Job against the live target. The probe never initializes a repository or performs a backup.
   - If the repository exists and the PVC is empty, the orchestrator starts `bootstrap-restore`, resolves `latest` to an exact Restic snapshot ID, and restores `${SNAPSHOT_ID}:/data` to the PVC root.
   - If the repository exists but the PVC is not empty, the orchestrator records `SafetyLockRejected`, starts no Restore Job, and fails the run.
   - If the repository is missing in restore-only mode, the orchestrator records `RepositoryMissing` and skips the PVC without creating a repository or stamping backup success.

### 2. Declarative Restore (Manual Trigger)
To manually trigger a restore of a PVC's data via the orchestrator:
1. Scale down any application workloads mounting the target PVC (e.g. scale deployment replicas to `0`) to release write locks.
2. Annotate the target PVC with a restore trigger specifying `"latest"` or a specific snapshot ID:
   ```bash
   kubectl annotate pvc mock-app-pvc backup.restic.io/restore-trigger="latest"
   # Or a specific snapshot ID:
   kubectl annotate pvc mock-app-pvc backup.restic.io/restore-trigger="3a0c598b"
   ```
3. Run the orchestrator. It transitions the PVC to a distinct restore pipeline, validates and resolves the selector, restores the files, and persists the exact resolved Restic snapshot ID and restore outcome before deleting the Restore Job or clearing the trigger annotation.
4. Scale your application workloads back up.

### 3. Manual CLI Restore (Fallback)
If you need to restore files completely outside the orchestrator:
1. Provision a target PVC (e.g., `app-restore-pvc`) to receive the restored data.
2. Deploy a temporary Kubernetes Job mounting the target PVC (to `/target` in Read-Write) and the stable managed NFS PVC (`backup-nfs-pvc`) from that namespace.
3. Run the restic restore command inside the job:
   ```bash
   restic -r /mnt/restic-nfs/<namespace>-<pvc-name> restore latest:/data --target /target
   ```
   Backups contain the absolute `/data` path, so selecting its snapshot
   subtree places the application files directly at the target PVC root.
4. Point your application manifests to mount the newly restored PVC.

Refer to [docs/DESIGN.md](docs/DESIGN.md) and [docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md) for more details.
