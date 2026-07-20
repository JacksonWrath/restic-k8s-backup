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
5. **Verify (Optional)**: If `restoreVerificationInterval` is set, the orchestrator provisions a temporary restore PVC, restores the backup, and runs a `diff` against the clone to verify integrity.
6. **Cleanup**: Deletes the temporary Restic Jobs, Clone PVCs, and VolumeSnapshots.
7. **Metadata Stamping**: Updates annotations on the source PVC with run history (`backup.restic.io/last-backup-status`, `backup.restic.io/last-backup-timestamp`, and `backup.restic.io/last-backup-run`).

### Key Features
- **Resilience & Resumption**: If the orchestrator is terminated (e.g. node eviction or OOM), a restarted instance reconstructs the pipeline state, re-attaching to running jobs or completing cleanup.
- **Concurrency Limiting**: Limits parallel backup tasks to prevent overwhelming Rook-Ceph storage pools or NFS bandwidth.
- **Automated Verification**: Periodically restores backups and runs file diffs to guarantee data recoverability.

## What it *Doesn't* Do

- **Manifest / k8s state backup** -- After having to rebuild my home cluster twice, I strictly define my cluster state in another repo, and expect that the entire cluster could be recreated from that repo.
- **Application-consistent snapshots** -- Not worth the complexity of making this work, because most of my apps are not HA nor natively support some sort of pause signal. Nothing is busy enough that most snapshots would be invalid; I can just restore the previous week's snapshot.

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

You provide the NFS server hostname/IP (`nfsServer`) and export path (`nfsPath`). The backup orchestrator will dynamically construct temporary static CSI-backed `PersistentVolume`s and `PersistentVolumeClaim`s in target namespaces during execution and clean them up when the run finishes.

Configured parameters:
- `nfsServer`: Hostname or IP of the external NFS server (e.g., `10.0.0.50` or `nfs-server.internal`).
- `nfsPath`: Export path on the NFS server (e.g., `/exports/restic-repos`).
- `nfsSubpath` (optional): Optional subpath appended to the export path.
- `nfsCsiDriver`: CSI driver name (defaults to `nfs.csi.k8s.io`).

#### C. Restic Encryption Secret
Restic requires an encryption password to access repositories. Create an Opaque Secret in the orchestrator's namespace (default namespace: `backup-system`) containing the password:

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
| `maxConcurrentJobs` | `3` | Maximum concurrent backup pipelines. For resource-constrained clusters, set this to `1` or `2` to limit CPU/Memory/NFS-IO stress. |
| `restoreVerificationInterval` | `""` (Disabled) | Enable periodic automated recovery testing. Set to a Go duration string like `'168h'` (weekly validation) or `'24h'` (daily validation) to automatically run recovery validation. |
| `restoreOnly` | `false` | If set to `true`, the orchestrator CronJob runs in restore-only mode, processing pending manual restore triggers and auto-restores while skipping regular backups. |
| `targetNamespace` | `""` | Namespace to scan for annotated PVCs. If left empty, the orchestrator scans all namespaces it has RBAC permissions to access. |
| `clusterName` | `'kubernetes'` | A name used to tag Restic snapshots, helping differentiate backups if multiple clusters backup to the same NFS share. |
| `namespace` | `'backup-system'` | The Kubernetes namespace where the orchestrator controller (CronJob, Secret reference) is deployed. |
| `snapshotClass` | `'rook-ceph-block'` | Default VolumeSnapshotClass used if the target PVC doesn't specify one. |
| `nfsServer` | `""` (Required) | Hostname or IP of the external NFS server storing restic repositories. |
| `nfsPath` | `""` (Required) | Export path on the external NFS server. |
| `nfsSubpath` | `""` | Optional subpath appended to the NFS export path. |
| `nfsCsiDriver` | `'nfs.csi.k8s.io'` | CSI driver name used for static NFS PersistentVolumes. |
| `resticSecretName` | `'restic-repository-password'` | Secret name housing the Restic repository encryption password. |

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

---

## Restore Walkthrough

Restoration can be handled automatically by the orchestrator (during disaster recovery), triggered declaratively via annotations, or executed manually as a fallback.

### 1. Automatic Disaster Recovery (Safety Lock Auto-Restore)
If your entire cluster is lost and rebuilt:
1. Re-apply your PersistentVolumeClaims (PVCs) matching the original names and namespaces. They will start empty and lack backup annotations.
2. The orchestrator will discover the PVCs and execute a pre-backup safety check:
   - If a restic repository exists for the PVC and the PVC is empty, the orchestrator **automatically triggers a restore** of the `latest` snapshot.
   - If the repository exists but the PVC is NOT empty (to prevent overwriting new data), the orchestrator blocks the run and fails the job with a safety lock error.

### 2. Declarative Restore (Manual Trigger)
To manually trigger a restore of a PVC's data via the orchestrator:
1. Scale down any application workloads mounting the target PVC (e.g. scale deployment replicas to `0`) to release write locks.
2. Annotate the target PVC with a restore trigger specifying `"latest"` or a specific snapshot ID:
   ```bash
   kubectl annotate pvc mock-app-pvc backup.restic.io/restore-trigger="latest"
   # Or a specific snapshot ID:
   kubectl annotate pvc mock-app-pvc backup.restic.io/restore-trigger="3a0c598b"
   ```
3. Run the orchestrator. It will immediately transition the PVC to the restore pipeline, deploy a Restore Job, restore the files, tag the snapshot as restored, clear the trigger annotation, and update the PVC annotations.
4. Scale your application workloads back up.

### 3. Manual CLI Restore (Fallback)
If you need to restore files completely outside the orchestrator:
1. Provision a target PVC (e.g., `app-restore-pvc`) to receive the restored data.
2. Deploy a temporary Kubernetes Job mounting the target PVC (to `/target` in Read-Write) and the NFS PVC (`global-nfs-pvc`).
3. Run the restic restore command inside the job:
   ```bash
   restic -r /mnt/restic-nfs/repos/<namespace>-<pvc-name> restore latest --target /target
   ```
4. Point your application manifests to mount the newly restored PVC.

Refer to [docs/DESIGN.md](docs/DESIGN.md) and [docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md) for more details.
