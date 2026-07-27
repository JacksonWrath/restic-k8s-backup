# Rook-Ceph PVC Backups via CSI Snapshot & Restic

This document defines the architectural design of the **restic-k8s-backup** application—a lightweight, highly resilient, and declarative backup orchestrator designed for personal Kubernetes clusters running Rook-Ceph storage.

This document describes the approved behavioral contract. [REFACTOR_PLAN.md](REFACTOR_PLAN.md) is authoritative, and [REFACTOR_REMEDIATION_PLAN.md](REFACTOR_REMEDIATION_PLAN.md) records the audit fixes and integrated verification that brought the implementation back into agreement with it.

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
        Job -->|Mounts RW| NamespaceNFS[Managed namespace NFS PVC]
    end

    subgraph External [External Storage]
        NamespaceNFS -->|NFS Client| NFSServer[NFS Server]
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
    participant P as Source PVC
    
    O->>API: List PVCs with backup annotations
    API-->>O: Target PVCs (e.g. app-data-pvc)
    
    rect rgb(20, 30, 40)
        note right of O: Phase 2: Snapshot
        O->>API: Create VolumeSnapshot (backup-app-data-pvc-timestamp)
        API->>CSI: Provision Snapshot
        loop Wait until readyToUse == true
            O->>API: Get VolumeSnapshot status
        end
    end

    rect rgb(30, 20, 40)
        note right of O: Phase 3: Clone
        O->>API: Create PVC with VolumeSnapshot dataSource
        API->>CSI: Clone Volume from Snapshot
        loop Wait until PVC status == Bound
            O->>API: Get PVC status
        end
    end

    rect rgb(20, 40, 30)
        note right of O: Phase 4: Backup
        O->>API: Launch Restic Job (with Clone PVC & NFS PVC)
        J->>J: Restic Backup (Read-Only Clone PVC -> NFS Repo)
        J->>J: Record exact Restic snapshot ID
        J->>J: Restic Forget & Prune (Retention Policy)
        loop Wait until Job Succeeded or Failed
            O->>API: Get Job status
        end
    end

    rect rgb(40, 20, 20)
        note right of O: Phase 5: Finalize, then clean up
        O->>API: Read typed runner outcome
        O->>P: Persist attempt/result metadata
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
- The orchestrator waits for `status.readyToUse == true`. Rook-Ceph handles this in a crash-consistent manner at the block/Ceph layer instantly, minimizing filesystem locks.

#### Phase 3: Volume Cloning
- A temporary `PersistentVolumeClaim` is created.
- The `spec.dataSource` points to the newly created `VolumeSnapshot`.
- The storage class and capacity are derived exactly from the source PVC to ensure structural compatibility.
- By binding a temporary PVC to the snapshot, we create an isolated, read-only accessible replica of the filesystem at that exact point-in-time.

#### Phase 4: Restic Backup Execution
- A Kubernetes `Job` is spun up to run the Restic runner image.
- **Volume Mounts:**
  1. The **Clone PVC** is mounted **Read-Only** (e.g., at `/data`). This protects active backups from any accidental write operations.
  2. The stable managed **namespace NFS PVC** is mounted **Read-Write** (e.g., at `/mnt/restic-nfs`).
- **Commands Executed:**
  - `restic init` (executed only if the specific subfolder repository does not exist on the NFS mount).
  - `restic backup /data --host <cluster-name> --tag <pvc-name>`
  - `restic forget --keep-daily <keep-daily> --keep-weekly <keep-weekly> --prune`
- Successful backup requires both a successful Restic backup and capture of the exact Restic snapshot ID it created. A no-op or restore-only probe is not a successful backup.
- The Orchestrator polls the Job status. Logs are available for operators, but are not the sole durable machine-readable result channel.
- When verification is due, a separate runner restores that exact snapshot ID into a temporary PVC and compares it with the same clone used by the backup.

#### Phase 5: Durable Finalization and Resource Cleanup
- The orchestrator reads the runner outcome, persists attempt and success metadata on the source PVC, and only then begins cleanup.
- If source PVC finalization fails, completed Jobs and other evidence are preserved so a restart can retry finalization without rerunning Restic.
- After durable finalization succeeds, the orchestrator performs ownership-aware cleanup in this order:
  1. Delete the applicable backup, verification, or restore `Job` resources (and their associated Pods to release resource claims).
  2. Delete any verification PVC.
  3. Delete the **Clone PVC** (freeing the Ceph RBD/FS cloned image).
  4. Delete the **VolumeSnapshot** (allowing Rook/Ceph to merge delta blocks and reclaim storage space).
- Cleanup is bounded and fails closed. A failed list, ownership check, or active-mount check is not permission to delete. Stable per-namespace NFS resources are not part of normal pipeline cleanup.

---

## 3. Resilience, Resumption, and Failsafe Routines

In production-like homelabs, jobs can be evicted, nodes can crash, and network connections to NFS servers can drop. Rather than acting as a simple fire-and-forget script, the orchestrator is designed as a **reconciler capable of seamless resumption**.

### Metadata Stamping (State Tracking)
Every ephemeral resource provisioned by the orchestrator is stamped with metadata identifying its context and stage:
- Labels:
  - `backup.restic.io/managed-by: restic-backup-orchestrator`
  - `backup.restic.io/source-pvc: <safe-source-identity>`
  - `backup.restic.io/operation: <backup | restore | bootstrap-restore | bootstrap-probe>`
  - `backup.restic.io/stage: <snapshot | clone | backup | verify-restore | verify | restore | bootstrap-probe | nfs | credentials>`
  - `backup.restic.io/pipeline-id: <safe-pipeline-identity>`
- Annotations:
  - Full human-readable source and pipeline values that cannot safely fit in labels.

`verify` and `verify-restore` are stages of a `backup` operation rather than separate operations. Resource names and metadata alone do not establish ownership. Before adopting, observing as authoritative, mutating, or deleting an existing resource, the orchestrator validates management identity, pipeline identity, and the workflow-relevant immutable configuration.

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
        DetectGaps --> State_JobActive : Exact runner Job is active
        DetectGaps --> State_JobCompleted : Exact runner Job is terminal
        DetectGaps --> State_CleanupOnly : Matching durable finalization exists
        DetectGaps --> State_NeedsAttention : Conflicting/incomplete identity group
    }

    State_NoResources --> Phase1_Snapshot : Create Snapshot
    State_SnapshotOnly --> Phase2_Clone : Wait for Snapshot ready -> Create Clone PVC
    State_CloneOnly --> Phase3_Backup : Wait for PVC bound -> Launch Restic Job
    State_JobActive --> Phase4_Wait : Reattach by Job UID -> observe owned Pod
    State_JobCompleted --> Phase5_Finalize : Read runner outcome
    State_CleanupOnly --> Phase5_Cleanup : Never create another runner
    State_NeedsAttention --> [*] : Report explicit conflict
    
    Phase1_Snapshot --> Phase2_Clone
    Phase2_Clone --> Phase3_Backup
    Phase3_Backup --> Phase4_Wait
    Phase4_Wait --> Phase5_Finalize : Job finishes
    Phase5_Finalize --> Phase5_Cleanup : Persist source PVC result
    Phase5_Finalize --> [*] : Preserve evidence if persistence fails
    Phase5_Cleanup --> [*] : Delete owned ephemeral resources
```

- **Detecting Completed Jobs**: If a runner Job is already complete, the resumed orchestrator reads its exact outcome and retries durable finalization before considering cleanup. Completed evidence is not discarded merely because the Job stopped running.
- **Immutable reconstruction**: A candidate snapshot, derived PVC, or runner Job must prove its source, data source, mounts, selector, credential reference, script contract, operation, stage, source, and pipeline relationships. Metadata-correct but spec-incompatible resources become `NeedsAttention` and remain untouched.
- **UID-bound runner observation**: Pod labels only narrow discovery. Logs, termination results, failure details, and deletion use the single Pod whose controlling owner reference matches the exact Job UID. Missing or ambiguous ownership fails closed; creation time is never a tiebreaker.
- **Runner Job retention**: Runner Jobs do not set an automatic Kubernetes TTL. Successful Jobs are removed only after durable finalization; interrupted or failed evidence remains until resumption or explicit managed-resource cleanup.
- **Independent Finalization per PVC**: Each PVC pipeline is independent. Once one pipeline has a durable result, its owned ephemeral resources can be cleaned up without waiting for other PVCs. A failed finalization preserves that pipeline's evidence.
- **Cleanup-only reconstruction**: If durable source-PVC metadata matches a remaining pipeline's identity, operation, status, and exact result identity, that pipeline is closed and may only resume idempotent cleanup. It cannot transition back to Restic runner creation after partial cleanup.
- **Durable Run Tracking**: Before successful cleanup, the orchestrator stamps a state marker on the **Source PVC** using annotations:
  - `backup.restic.io/last-attempt-timestamp: <rfc3339-timestamp>`
  - `backup.restic.io/last-attempt-status: <Succeeded | Failed | VerificationFailed | BootstrapRequired | SafetyLockRejected | RepositoryMissing>`
  - `backup.restic.io/last-attempt-operation: <backup | restore | bootstrap-restore | bootstrap-probe>`
  - `backup.restic.io/last-attempt-pipeline-id: <pipeline-identity>`
  - `backup.restic.io/last-backup-run: <orchestrator-job-name>` (the parent execution Job ID, e.g., `backup-orchestrator-28634120`)
  - `backup.restic.io/last-backup-timestamp: <rfc3339-timestamp>`
  - `backup.restic.io/last-backup-status: "Succeeded"`
  - `backup.restic.io/last-backup-snapshot: <exact-restic-snapshot-id>`
  - Restore outcomes use separate `last-restore-*` annotations and never imply backup success.
  
  When the orchestrator starts, it combines durable source PVC metadata with explicitly related Kubernetes resources to reconstruct the pipeline. Multiple candidates are not resolved by creation time or a "newest wins" rule; conflicting or incomplete groups produce a `NeedsAttention` outcome.

Resources created by releases before pipeline identities were introduced are an
explicit upgrade boundary. They are reported as `NeedsAttention` and are never
adopted into a new pipeline by name or creation time. Before deploying across
that boundary, remove those legacy ephemeral resources with explicit managed
resource cleanup; compatible resources that already carry a pipeline identity
remain resumable.

### Failed Verification Recovery

A failed verification is durably recorded but is not a successful backup. The
orchestrator retains the full pipeline evidence group and reports the same
failure on restart. Operators inspect the backup/verification Jobs and the two
derived PVCs, correct the cause, and run explicit managed-resource cleanup.
The next normal run then creates a new pipeline. This avoids both silently
accepting an unverified snapshot and accidentally reconstructing an incomplete
pipeline after partial cleanup.

### Signal Handling & Graceful Shutdown
If the Go orchestrator receives a termination signal (`SIGINT`, `SIGTERM`), it stops starting new work and does not terminate an active runner merely because observation was canceled. It detaches from log streams and leaves Kubernetes resources available for reconstruction. Any intentional cancellation cleanup uses an ownership-aware, bounded context derived with `context.WithoutCancel`.
Upon restart, the orchestrator will automatically re-attach to the still-running Job (or detect it as completed if it finishes before the orchestrator is back online), preventing backup interruption. Once the Job finishes, its outcome is stamped onto the source PVC before ephemeral resources are cleaned up.


---

## 4. NFS Storage and Restic Repo Layout

### Stable Per-Namespace NFS Infrastructure
Rather than defining inline NFS mounts in every runner Job, the orchestrator ensures a static, managed NFS `PersistentVolume` and `PersistentVolumeClaim` for each target namespace. Jobs in that namespace mount the stable PVC.

- Normal runs ensure, validate, and reuse the NFS PV/PVC; they do not delete it when a pipeline or orchestrator run finishes.
- Existing resources are reusable only when their management metadata and relevant immutable configuration match the requested server, share, CSI driver, PV/PVC relationship, and namespace.
- A same-named unmanaged resource or incompatible managed resource causes a clear error and remains untouched. Reconciliation reads and validates both sides of the pair before creating a missing resource or changing binding metadata.
- A stale claim UID may be cleared only on a proven-compatible managed PV after the paired PVC has also passed validation; a matching name alone is never sufficient.
- NFS infrastructure is removed only by explicit managed-resource cleanup. That cleanup prevalidates ownership of the full pair and preserves the resources if resource reads, Pod listing, or active-mount inspection fails. A terminating non-terminal Pod is still considered active.
- Explicit NFS cleanup requires the same server, share/subpath, and CSI-driver configuration used to render the expected pair. Missing configuration preserves the pair and returns an actionable error while independently validated pipeline cleanup may continue.

### Repository Layout
A separate Restic repository is established for every target PVC to ensure isolation and performance:

```
/mnt/restic-nfs/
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
- An operator-owned source Secret in the controller namespace contains the configured password key. It is read but never adopted or deleted.
- Before scheduling runners, the orchestrator creates or rotates an owned `backup-restic-credentials` Secret in each target namespace. Same-named unmanaged or incompatible immutable Secrets are rejected and left untouched.
- Backup, verification, and restore Jobs populate `RESTIC_PASSWORD` from that target Secret with `SecretKeyRef`; the literal password is not present in Job specifications.
- Target credential Secrets persist across normal runs and are deleted only by explicit managed-resource cleanup after ownership validation.
- The default Restic runner image is version-pinned. Upgrades require an explicit manifest/default change followed by unit, vet, and minikube smoke verification.

### RBAC Privileges Required
The Go Orchestrator ServiceAccount requires the following permissions:

| API Group | Resources | Verbs | Reason |
| --- | --- | --- | --- |
| `""` (Core) | `persistentvolumeclaims` | `get`, `list`, `create`, `patch`, `update`, `delete` | Finalize source metadata and manage derived and NFS claims |
| `""` (Core) | `persistentvolumes` | `get`, `list`, `create`, `update`, `delete` | Ensure, repair a proven stale claim UID, and explicitly clean up managed NFS volumes |
| `""` (Core) | `namespaces` | `get`, `list` | Discover target namespaces |
| `""` (Core) | `secrets` | `get`, `create`, `update`, `delete` | Read the source password and reconcile owned target-namespace runner credentials |
| `""` (Core) | `pods`, `pods/log` | `get`, `list`, `delete` | Monitor runner Pods, fetch logs, and perform owned cleanup |
| `batch` | `jobs` | `get`, `list`, `create`, `delete` | Manage backup, verification, restore, and bootstrap-probe Jobs |
| `snapshot.storage.k8s.io` | `volumesnapshots` | `get`, `list`, `create`, `delete` | Provision and clean up CSI Volume Snapshots |

---

## 6. Concurrency and Rate Limiting

To prevent a cluster-wide backup wave from overwhelming Rook-Ceph storage pools or saturating the bandwidth of the external NFS server, the orchestrator implements **strict execution concurrency limiting**.

### Concurrency Architecture
- **Configurable Limit**: `--max-concurrent-jobs` limits active Restic runners, not merely newly queued PVC pipelines.
- **Complete accounting**: Before PVC selection or restore-only filtering, the orchestrator inventories every managed active backup, verification, restore, and bootstrap-probe Job in scope. Each consumes one slot, including valid work for a disabled PVC and orphaned work whose source PVC is missing.
- **Dynamic Queueing**: No new runner starts while the active runner count is at or above the configured limit.
- **Non-blocking Re-attachment**: Existing Jobs are reattached and observed rather than terminated if a lower configuration means they already exceed the limit. New runners wait until the active count falls below the limit.
- **Observation uncertainty**: Pending timeouts are `still-active`, not terminal failures. A non-terminal observation exit or API inspection failure keeps capacity reserved and stops remaining queued dispatch for that orchestrator run.
- **Scheduled-run exclusion**: `CronJob.spec.concurrencyPolicy: Forbid` prevents overlapping scheduled orchestrator Jobs. The in-process scheduler separately controls per-PVC Restic runner capacity.

---

## 7. Restoration and Disaster Recovery

The orchestrator integrates disaster recovery mechanisms and declarative manual restoration to manage volume lifecycle operations natively.

### Safety Lock & Automatic Restoration (Disaster Recovery)
When a Kubernetes cluster is completely recreated, stateful workloads and their PersistentVolumeClaims (PVCs) are provisioned empty and without their historical annotations. If the orchestrator executes blindly, it runs a backup of the empty volume over the existing NFS restic repository, which can eventually prune valid historical snapshots.

To protect data, the normal backup workflow implements a safety check during its initial snapshot-and-clone flow:
1. **Targeting**: The orchestrator detects a PVC that has no backup annotations.
2. **Pre-flight Check**: It snapshots and inspects the source without treating the probe as a successful backup.
3. **Execution**: The bootstrap workflow performs the check:
   - Checks if a restic repository already exists for this PVC.
   - Checks if the mounted clone volume is empty (ignoring `lost+found`).
   - If the repo exists:
     - **PVC is Empty (Auto-Restore)**: The orchestrator resolves the intended Restic snapshot, records the resolved ID durably, and runs a distinct restore operation.
     - **PVC is Not Empty (Safety Block)**: The orchestrator aborts and reports an explicit safety-lock failure. This prevents overwriting valid history.

Restore-only mode uses a separate `bootstrap-probe` operation for an untriggered PVC with no durable backup or restore state. The probe mounts the target PVC, consumes runner capacity, and reports a structured result without initializing or backing up a repository. A missing repository records `RepositoryMissing` and skips restore; an existing repository plus an empty PVC starts a new `bootstrap-restore` pipeline; an existing repository plus a non-empty PVC records `SafetyLockRejected` and starts no Restore Job. Explicit validated restore triggers bypass this eligibility probe because they are an intentional restore request.

### Declarative Manual Restore
Users can manually trigger a restore of a PVC's backup at any time:
1. **Trigger**: Workloads mounting the PVC are scaled down, and the PVC is annotated with `backup.restic.io/restore-trigger: "latest"` or a specific restic snapshot ID (e.g. `3a0c598b`). The selector is validated before it is used in metadata, an environment variable, or a Restic command.
2. **Restore Execution**: The orchestrator detects the annotation, bypasses the backup pipeline, and creates a Restore Job that mounts the target PVC (Read-Write) and NFS.
3. **Completion**:
   - The Job resolves the selector, restores `${SNAPSHOT_ID}:/data` to the target PVC root, and returns the resolved exact snapshot ID through the runner result protocol. It does not mutate the snapshot identity by tagging it afterward.
   - The orchestrator persists restore-specific outcome metadata, including the resolved snapshot ID, before removing the Restore Job or trigger. Restore state is not represented by overloading backup-specific fields.

### Restore-Only Mode
Using the `--restore-only` CLI flag (or `restoreOnly: true` Jsonnet config), you can run the orchestrator in a mode that skips regular backups, processes explicit restore triggers, and runs bootstrap eligibility probes for untriggered state-less PVCs. This is particularly useful for cluster bootstrapping or emergency restores.
