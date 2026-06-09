# Rook-Ceph PVC Backups via CSI Snapshot & Restic

This document defines the architectural design of the **restic-k8s-backup** application—a lightweight, highly resilient, and declarative backup orchestrator designed for personal Kubernetes clusters running Rook-Ceph storage.

---

## 1. High-Level Architecture

The backup system utilizes the **Snapshot-and-Clone** pattern to back up live persistent volumes to an external NFS server without disrupting active workloads. The orchestration logic is implemented as a lightweight Go CLI executed via a Kubernetes `CronJob`.

### Architectural Components

```mermaid
flowchart TD
    subgraph K8s [Kubernetes Cluster]
        CronJob[Backup CronJob] -->|Runs| Orchestrator[Go Orchestrator Pod]
        Orchestrator -->|1. Creates| Snapshot[VolumeSnapshot]
        Orchestrator -->|2. Provisions| ClonePVC[Clone PVC]
        Orchestrator -->|3. Launches| Job[Restic Backup Job]
        
        AppPVC[Active App PVC] -->|Point-in-Time Ref| Snapshot
        Snapshot -->|Data Source| ClonePVC
        
        Job -->|Mounts RO| ClonePVC
        Job -->|Mounts RW| GlobalNFS[Global NFS PVC]
    end

    subgraph External [External Storage]
        GlobalNFS -->|NFS Client| NFSServer[NFS Server]
        NFSServer -->|Writes to| ResticRepos[Separate Restic Repos<br>/export/backup/restic/namespace-pvc/]
    end
```

---

## 2. The Backup Lifecycle

The orchestrator executes a strict, multi-phase lifecycle for each targeted Persistent Volume Claim (PVC).

```mermaid
sequenceDiagram
    autonumber
    participant O as Go Orchestrator
    participant API as K8s API Server
    participant CSI as Rook-Ceph CSI
    participant J as Restic Backup Job
    
    O->>API: List PVCs with backup annotations
    API-->>O: Target PVCs (e.g. app-data-pvc)
    
    rect rgb(20, 30, 40)
        note right of O: Phase 1: Snapshot
        O->>API: Create VolumeSnapshot (backup-app-data-pvc-timestamp)
        API->>CSI: Provision Snapshot
        loop Wait until readyToUse == true
            O->>API: Get VolumeSnapshot status
        end
    end

    rect rgb(30, 20, 40)
        note right of O: Phase 2: Clone
        O->>API: Create PVC with VolumeSnapshot dataSource
        API->>CSI: Clone Volume from Snapshot
        loop Wait until PVC status == Bound
            O->>API: Get PVC status
        end
    end

    rect rgb(20, 40, 30)
        note right of O: Phase 3: Backup
        O->>API: Launch Restic Job (with Clone PVC & NFS PVC)
        J->>J: Restic Backup (Read-Only Clone PVC -> NFS Repo)
        J->>J: Restic Forget & Prune (Retention Policy)
        loop Wait until Job Succeeded or Failed
            O->>API: Get Job status
        end
    end

    rect rgb(40, 20, 20)
        note right of O: Phase 4: Cleanup
        O->>API: Delete Restic Backup Job
        O->>API: Delete Clone PVC
        O->>API: Delete VolumeSnapshot
    end
```

### Phase Details

#### Phase 1: Discovery & Trigger
- The Orchestrator queries the Kubernetes API for PVCs matching a specific label or annotation:
  - Label: `backup.restic.io/enabled: "true"`
- Standard configurations (such as retention policy, snapshot class name, etc.) are read from the PVC's annotations:
  - `backup.restic.io/retention-keep-daily: "7"`
  - `backup.restic.io/retention-keep-weekly: "4"`
  - `backup.restic.io/snapshot-class: "rook-ceph-block"`

#### Phase 2: Volume Snapshotting
- A new `VolumeSnapshot` CRD object is created under the same namespace as the target PVC.
- The controller waits for `status.readyToUse == true`. Rook-Ceph handles this in a crash-consistent manner at the block/Ceph layer instantly, minimizing filesystem locks.

#### Phase 3: Volume Cloning
- A temporary `PersistentVolumeClaim` is created.
- The `spec.dataSource` points to the newly created `VolumeSnapshot`.
- The storage class and capacity are derived exactly from the source PVC to ensure structural compatibility.
- By binding a temporary PVC to the snapshot, we create an isolated, read-only accessible replica of the filesystem at that exact point-in-time.

#### Phase 4: Restic Backup Execution
- A Kubernetes `Job` is spun up to run the Restic runner image.
- **Volume Mounts:**
  1. The **Clone PVC** is mounted **Read-Only** (e.g., at `/data`). This protects active backups from any accidental write operations.
  2. The **Global NFS PVC** is mounted **Read-Write** (e.g., at `/mnt/restic-nfs`).
- **Commands Executed:**
  - `restic init` (executed only if the specific subfolder repository does not exist on the NFS mount).
  - `restic backup /data --host <cluster-name> --tag <pvc-name>`
  - `restic forget --keep-daily <keep-daily> --keep-weekly <keep-weekly> --prune`
- The Orchestrator polls the Job status, streaming container logs to its own stdout for centralized cluster logging.

#### Phase 5: Resource Cleanup
- Once the backup Job completes (or fails), the orchestrator triggers an ordered cleanup:
  1. Delete the Restic `Job` (and its associated `Pod` to release resource claims).
  2. Delete the **Clone PVC** (freeing the Ceph RBD/FS cloned image).
  3. Delete the **VolumeSnapshot** (allowing Rook/Ceph to merge delta blocks and reclaim storage space).

---

## 3. Resilience, Resumption, and Failsafe Routines

In production-like homelabs, jobs can be evicted, nodes can crash, and network connections to NFS servers can drop. Rather than acting as a simple fire-and-forget script, the orchestrator is designed as a **reconciler capable of seamless resumption**.

### Metadata Stamping (State Tracking)
Every ephemeral resource provisioned by the orchestrator is stamped with metadata identifying its context and stage:
- Labels:
  - `backup.restic.io/orchestrated-by: <cronjob-name>`
  - `backup.restic.io/source-pvc: <source-pvc-name>`
  - `backup.restic.io/stage: <snapshot | clone | backup>`
- Annotations:
  - `backup.restic.io/timestamp: <unix-timestamp>`

### State Reconstruction on Resumption
If the orchestrator is terminated (e.g. node eviction, OOM kill) mid-run, a restarted instance does not blind-delete resources or start from scratch. Instead, it **reconstructs the state of the pipeline** for each target PVC:

```mermaid
stateDiagram-v2
    [*] --> ScanResources : Orchestrator Starts
    ScanResources --> CheckActiveResources : Query labels matching PVC
    
    state CheckActiveResources {
        [*] --> DetectGaps
        DetectGaps --> State_NoResources : No snapshot, PVC, or Job found
        DetectGaps --> State_SnapshotOnly : Snapshot exists, no Clone PVC
        DetectGaps --> State_CloneOnly : Snapshot & Clone PVC exist, no Job
        DetectGaps --> State_JobActive : Job exists and running
        DetectGaps --> State_JobCompleted : Job exists and finished (Success/Failure)
    }

    State_NoResources --> Phase1_Snapshot : Create Snapshot
    State_SnapshotOnly --> Phase2_Clone : Wait for Snapshot ready -> Create Clone PVC
    State_CloneOnly --> Phase3_Backup : Wait for PVC bound -> Launch Restic Job
    State_JobActive --> Phase4_Wait : Re-attach to Job logs -> Wait for completion
    State_JobCompleted --> Phase5_Cleanup : Reconcile final logs / status
    
    Phase1_Snapshot --> Phase2_Clone
    Phase2_Clone --> Phase3_Backup
    Phase3_Backup --> Phase4_Wait
    Phase4_Wait --> Phase5_Cleanup : Job finishes
    Phase5_Cleanup --> [*] : Purge Snapshot, Clone & Job
```

- **Detecting Completed Jobs**: If a Backup Job exists but is already completed (i.e. Job status contains success/failure condition tags), the resumed orchestrator immediately skips to **Phase 5: Cleanup**, analyzing the execution status logs to report back and freeing up Ceph blocks without redundant waiting or errors.
- **Decoupled Eager Cleanup per PVC**: To maximize cluster resource availability, each targeted PVC's lifecycle is completely independent. The orchestrator does **not** wait for backups across all target PVCs to complete before deleting a specific PVC's volume snapshot. Instead, as soon as a single PVC's Restic Job completes (successfully or unsuccessfully), its corresponding temporary Clone PVC and VolumeSnapshot are deleted instantly. This minimizes the lifetime of Rook-Ceph CSI VolumeSnapshots, preventing storage-space overhead (caused by differential copy-on-write allocation for active apps) from growing unnecessarily.
- **State Preservation After Cleanup (Run Tracking)**: Once a PVC's backup has succeeded and its temporary resources (Snapshot, Clone PVC, Job) have been deleted, the orchestrator stamps a state marker on the **Source PVC** using annotations:
  - `backup.restic.io/last-backup-run: <orchestrator-job-name>` (the parent execution Job ID, e.g., `backup-orchestrator-28634120`)
  - `backup.restic.io/last-backup-timestamp: <rfc3339-timestamp>`
  - `backup.restic.io/last-backup-status: "Succeeded"`
  
  When the orchestrator starts, it extracts its own parent execution Job name (via the Downward API). If it scans a target PVC and finds that the annotations have no active ephemeral resources but `backup.restic.io/last-backup-run` matches its own current Job name, it knows the PVC has already been successfully backed up during this execution run, and it skips it entirely. If a backup fails, the run marker is **not** written, ensuring a restarted orchestrator will retry the failed PVC backup.

### Signal Handling & Graceful Shutdown
If the Go orchestrator receives a termination signal (`SIGINT`, `SIGTERM`), it does not immediately purge resources unless the backup job has not started. If a backup Job is currently running, the orchestrator will:
1. Detach from the log stream safely.
2. Persist the current state in Kubernetes (letting the Job continue running).
3. Exit cleanly.
Upon restart, the orchestrator will automatically re-attach to the still-running Job (or detect it as completed if it finishes before the orchestrator is back online), preventing backup interruption. Once the Job finishes and resources are cleaned up, the run tracker is stamped onto the source PVC.


---

## 4. NFS Storage and Restic Repo Layout

### Global NFS Volume Integration
Rather than defining custom, inline NFS mounts per backup Job (which requires distributing NFS endpoint credentials and cluster configurations across individual Pod manifests), the system relies on a **Global NFS PVC** managed via standard cluster storage.

- The global PVC is defined in Jsonnet once (e.g., `restic-nfs-pvc`).
- The orchestrator takes `--nfs-pvc-name` as a parameter and injects this PVC into the Backup Job manifest dynamically.

### Repository Layout
A separate Restic repository is established for every target PVC to ensure isolation and performance:

```
/mnt/restic-nfs/
└── repos/
    ├── default-postgresql-data-pvc/     # Namespace: default, PVC: postgresql-data-pvc
    │   ├── config
    │   ├── data/
    │   ├── index/
    │   └── keys/
    └── media-nextcloud-pvc/             # Namespace: media, PVC: nextcloud-pvc
        ├── config
        ├── data/
        └── keys/
```

- Deduplication is isolated to individual workloads, keeping backup sizes manageable and index locks local.
- Pruning/forget routines only lock the single repository being processed, preventing lock-contentions.

---

## 5. Security & RBAC Controls

The orchestrator operates within the principle of least privilege, governed by a custom `ClusterRole`:

### Secret Management
- **Restic Repository Encryption**: The encryption key for each PVC repository is stored in a Kubernetes `Secret`. There will be one shared password for all repositories.
- The secret contains a key in the format `password`.
- The password is injected into the Restic Backup Job as an environment variable (`RESTIC_PASSWORD`).

### RBAC Privileges Required
The Go Orchestrator ServiceAccount requires the following permissions:

| API Group | Resources | Verbs | Reason |
| --- | --- | --- | --- |
| `""` (Core) | `persistentvolumeclaims` | `get`, `list`, `create`, `delete` | Provision and clean up temporary clones |
| `""` (Core) | `secrets` | `get` | Fetch Restic repository passwords |
| `""` (Core) | `pods`, `pods/log` | `get`, `list` | Monitor Backup Pod state and fetch logs |
| `batch` | `jobs` | `get`, `list`, `create`, `delete` | Spin up and tear down Restic backup jobs |
| `snapshot.storage.k8s.io` | `volumesnapshots` | `get`, `list`, `create`, `delete` | Provision and clean up CSI Volume Snapshots |

---

## 6. Concurrency and Rate Limiting

To prevent a cluster-wide backup wave from overwhelming Rook-Ceph storage pools or saturating the bandwidth of the external NFS server, the orchestrator implements **strict execution concurrency limiting**.

### Concurrency Architecture
- **Configurable Limit**: Controlled via the `--max-concurrent-jobs` flag.
- **Worker Pool Model**: The orchestrator spawns a thread-safe worker pool governed by a Go channel acting as a semaphore.
- **Dynamic Queueing**: Targeted PVCs are queued. The orchestrator dispatches pipeline executions up to the allowed maximum concurrency. 
- **Non-blocking Re-attachment**: If the orchestrator is resumed and finds multiple running Jobs that exceed the current concurrency limit (for example, if `--max-concurrent-jobs` was lowered in the CronJob config), the orchestrator will attach to and wait for the *already running* Jobs to prevent terminating active backups. However, it will not spin up any *new* jobs until active concurrency falls below the configured threshold.

---

## 7. Restoration and Disaster Recovery

The orchestrator integrates disaster recovery mechanisms and declarative manual restoration to manage volume lifecycle operations natively.

### Safety Lock & Automatic Restoration (Disaster Recovery)
When a Kubernetes cluster is completely recreated, stateful workloads and their PersistentVolumeClaims (PVCs) are provisioned empty and without their historical annotations. If the orchestrator executes blindly, it runs a backup of the empty volume over the existing NFS restic repository, which can eventually prune valid historical snapshots.

To protect data, the orchestrator implements a safety check during the initial backup phase:
1. **Targeting**: The orchestrator detects a PVC that has no backup annotations.
2. **Pre-flight Check**: It creates a VolumeSnapshot and Clone PVC, and launches a Backup Job with the environment variable `CHECK_EMPTY_SAFETY=true`.
3. **Execution**: The runner job performs the check:
   - Checks if a restic repository already exists for this PVC.
   - Checks if the mounted clone volume is empty (ignoring `lost+found`).
   - If the repo exists:
     - **PVC is Empty (Auto-Restore)**: The runner job exits with **exit code 10**. The orchestrator intercepts this code, cleans up the backup resources (snapshot, clone), and spawns a **Restore Job** to automatically recover the `latest` snapshot.
     - **PVC is Not Empty (Safety Block)**: The runner job exits with **exit code 11**. The orchestrator intercepts this, aborts the run, cleans up backup resources, and logs a critical error alerting the user. This prevents overwriting valid history.

### Declarative Manual Restore
Users can manually trigger a restore of a PVC's backup at any time:
1. **Trigger**: Workloads mounting the PVC are scaled down, and the PVC is annotated with `backup.restic.io/restore-trigger: "latest"` or a specific restic snapshot ID (e.g. `3a0c598b`).
2. **Restore Execution**: The orchestrator detects the annotation, bypasses the backup pipeline, and creates a Restore Job that mounts the target PVC (Read-Write) and NFS.
3. **Completion**:
   - The job restores data, tags the snapshot in restic with `restored-at:<timestamp>`, and outputs the resolved snapshot ID.
   - The orchestrator deletes the Restore Job, removes the trigger annotation, and updates the PVC annotations (`last-restore-timestamp`, `last-restore-snapshot`, `last-backup-timestamp`, `last-backup-status`, and `last-backup-run`) to align state.

### Restore-Only Mode
Using the `--restore-only` CLI flag (or `restoreOnly: true` Jsonnet config), you can run the orchestrator in a mode that skips regular backups and only processes pending manual restore triggers or auto-restores. This is particularly useful for cluster bootstrapping or emergency restores.

