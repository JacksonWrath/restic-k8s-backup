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

- **Manifest / k8s state backup** -- After having to rebuild this cluster twice, I strictly define my cluster state in another repo, and expect that the entire cluster could be recreated from that repo.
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

#### B. External NFS Share & Kubernetes PVC
Configure an external NFS server (or other shared network filesystem) to store the Restic repositories. You must define a PersistentVolumeClaim (default name: `global-nfs-pvc`) that points to this NFS share.

Example NFS PVC:
```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: global-nfs-pvc
  namespace: backup-system
spec:
  accessModes:
    - ReadWriteMany
  storageClassName: nfs-client # Or your specific NFS storage class
  resources:
    requests:
      storage: 500Gi
```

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

When importing `backup.libsonnet` and calling `backupOrchestrator(config)`, you can override key properties. Below is a list of parameters you might want to customize:

| Parameter | Default Value | Description / Recommended Overrides |
|---|---|---|
| `schedule` | `'0 2 * * *'` | The CronJob schedule. Default runs daily at 2:00 AM. For active environments, consider setting it to `'0 */12 * * *'` (every 12 hours). |
| `maxConcurrentJobs` | `3` | Maximum concurrent backup pipelines. For resource-constrained clusters, set this to `1` or `2` to limit CPU/Memory/NFS-IO stress. |
| `restoreVerificationInterval` | `""` (Disabled) | Enable periodic automated recovery testing. Set to a Go duration string like `'168h'` (weekly validation) or `'24h'` (daily validation) to automatically run recovery validation. |
| `targetNamespace` | `""` | Namespace to scan for annotated PVCs. If left empty, the orchestrator scans all namespaces it has RBAC permissions to access. |
| `clusterName` | `'kubernetes'` | A name used to tag Restic snapshots, helping differentiate backups if multiple clusters backup to the same NFS share. |
| `namespace` | `'backup-system'` | The Kubernetes namespace where the orchestrator controller (CronJob, Secret reference) is deployed. |
| `snapshotClass` | `'rook-ceph-block'` | Default VolumeSnapshotClass used if the target PVC doesn't specify one. |
| `nfsPvcName` | `'global-nfs-pvc'` | The name of the cluster-wide PVC that mounts the target NFS export. |
| `resticSecretName` | `'restic-repository-password'` | Secret name housing the Restic repository encryption password. |

---

## Restore Walkthrough

Restoring data is currently a manual process. I'm still thinking about how I want this to work, but the restic repos are just that, and don't need anything special about this app to be restored.

1. **Create a target PVC**: Provision a temporary or replacement PVC of the same size to receive the restored data
2. **Launch a Restore Job**: Deploy a one-off Kubernetes Job that mounts both your restore PVC (to `/target` in read-write) and the `global-nfs-pvc`.
3. **Execute Restic**: Inject the encryption password secret and execute:
   ```bash
   restic -r /mnt/restic-nfs/repos/<namespace>-<pvc-name> restore latest --target /target
   ```
4. **Deploy Application**: Point your application manifests to mount the newly restored PVC.

Refer to [docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md) for more details.
