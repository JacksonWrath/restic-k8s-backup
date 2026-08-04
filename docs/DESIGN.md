# Kubernetes PVC Backups via CSI Snapshots and Restic

This document defines the architectural design of the **restic-k8s-backup**
application—a lightweight, highly resilient, and declarative backup
orchestrator for personal Kubernetes clusters with CSI snapshot support.

**Pre-cutover notice:** This document describes the implementation being
replaced and is not the approved target contract. Use
[HOMELAB_DESIGN.md](HOMELAB_DESIGN.md) as the approved behavioral contract and
[HOMELAB_SIMPLIFICATION_PLAN.md](HOMELAB_SIMPLIFICATION_PLAN.md) for the
ordered cutover. Task S7 will replace this document with the finalized homelab
design and refresh the implementation and testing guides.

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
        NFSServer -->|Writes to| ResticRepos[Separate Restic Repos<br>/export/backup/restic/restic-k8s-backup/v2/scope/namespace/pvc/]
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
    participant CSI as CSI Storage Driver
    participant J as Restic Backup Job
    participant P as Source PVC
    
    O->>API: List PVCs with backup annotations
    API-->>O: Target PVCs (e.g. app-data-pvc)
    
    rect rgb(20, 30, 40)
        note right of O: Phase 2: Snapshot
        O->>API: Create identity-bound VolumeSnapshot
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
        J->>J: Restic candidate backup (Read-Only Clone PVC -> NFS Repo)
        J->>J: Record exact full Restic snapshot ID
        loop Wait until Job Succeeded or Failed
            O->>API: Get Job status
        end
    end

    rect rgb(40, 20, 20)
        note right of O: Phase 5: Accept, finalize, clean up, retain
        O->>API: Verify exact candidate when due
        O->>API: Atomically commit candidate in repository metadata
        O->>P: Persist matching accepted result metadata
        O->>API: Delete Restic Backup Job
        O->>API: Delete Clone PVC
        O->>API: Delete VolumeSnapshot
        O->>API: Run HEAD-safe retention maintenance
    end
```

### Phase Details

#### Phase 1: Discovery & Trigger
- The Orchestrator queries the Kubernetes API for PVCs matching a specific label:
  - Label: `backup.restic.io/enabled: "true"`
- Standard configurations (such as retention policy, snapshot class name, etc.) are read from the PVC's annotations:
  - `backup.restic.io/retention-keep-daily: "7"`
  - `backup.restic.io/retention-keep-weekly: "4"`
  - `backup.restic.io/snapshot-class: "rook-ceph-block"`

#### Phase 2: Volume Snapshotting
- A new `VolumeSnapshot` CRD object is created under the same namespace as the target PVC.
- The orchestrator waits for `status.readyToUse == true`. The configured CSI
  driver provides the crash-consistent storage snapshot.

#### Phase 3: Volume Cloning
- A temporary `PersistentVolumeClaim` is created.
- The `spec.dataSource` points to the newly created `VolumeSnapshot`.
- The storage class and capacity are derived exactly from the source PVC to ensure structural compatibility.
- Binding a temporary PVC to the snapshot creates an isolated replica of the
  filesystem at that point in time; the backup Job mounts that clone read-only.

#### Phase 4: Restic Backup Execution
- A Kubernetes `Job` is spun up to run the Restic runner image.
- **Volume Mounts:**
  1. The **Clone PVC** is mounted **Read-Only** (e.g., at `/data`). This protects active backups from any accidental write operations.
  2. The stable managed **namespace NFS PVC** is mounted **Read-Write** (e.g., at `/mnt/restic-nfs`).
- **Commands Executed:**
  - Identity-aware repository inspection and initialization through the
    repository-state runner. Initialization is permitted only for a truly
    absent v2 repository with a valid create-only intent.
  - `restic backup /data --host <cluster-name>` with the complete typed tag set
    defined in the repository recovery contract below.
- Successful backup requires both a successful Restic backup and capture of the exact Restic snapshot ID it created. A no-op or restore-only probe is not a successful backup.
- The Orchestrator polls the Job status. Logs are available for operators, but are not the sole durable machine-readable result channel.
- When verification is due, a separate runner restores that exact snapshot ID into a temporary PVC and compares it with the same clone used by the backup.

#### Phase 5: Repository Acceptance, Durable Finalization, Cleanup, and Retention
- The orchestrator reads the runner outcome and verifies the exact candidate
  when verification is due. A repository-state runner then validates the
  candidate and atomically advances repository `HEAD` to an immutable commit.
- The source PVC is finalized only after repository acceptance, and the PVC
  result must name the same pipeline, commit, and full snapshot ID as `HEAD`.
  If repository commit or source PVC finalization fails, completed Jobs and
  other evidence are preserved so a restart can retry without rerunning Restic.
- After durable finalization succeeds, the orchestrator performs ownership-aware cleanup in this order:
  1. Delete the applicable backup, verification, repository-state, or restore `Job` resources (and their associated Pods to release resource claims).
  2. Delete any verification PVC.
  3. Delete the **Clone PVC** so the storage provider can reclaim the derived volume.
  4. Delete the **VolumeSnapshot** so the storage provider can reclaim its snapshot data according to the configured snapshot policy.
- Cleanup is bounded and fails closed. A failed list, ownership check, or active-mount check is not permission to delete. Stable per-namespace NFS resources are not part of normal pipeline cleanup.
- Retention is separate post-acceptance maintenance. It begins only after PVC
  finalization and pipeline cleanup, refuses any plan that removes the exact
  `HEAD` snapshot, and reports failure separately without revoking backup
  acceptance.

---

## 3. Resilience, Resumption, and Failsafe Routines

In production-like homelabs, jobs can be evicted, nodes can crash, and network connections to NFS servers can drop. Rather than acting as a simple fire-and-forget script, the orchestrator is designed as a **reconciler capable of seamless resumption**.

### Separate durability domains

The system has two deliberately separate durable-state authorities:

- Kubernetes resources and source-PVC finalization metadata authorize
  reconstruction, adoption, mutation, and cleanup of in-cluster pipeline
  resources. Repository metadata never grants Kubernetes ownership.
- Repository identity, immutable commits, and `HEAD` select the exact accepted
  Restic snapshot after Kubernetes state loss. They do not replace Kubernetes
  evidence while an in-cluster pipeline is resumable.

When both domains exist, repository scope, source identity, pipeline ID,
commit ID, full snapshot ID, and verification facts must agree before the
orchestrator records success or cleans up evidence. A contradiction fails
closed and preserves the Kubernetes resources.

### Metadata Stamping (State Tracking)
Every ephemeral resource provisioned by the orchestrator is stamped with metadata identifying its context and stage:
- Labels:
  - `backup.restic.io/managed-by: restic-backup-orchestrator`
  - `backup.restic.io/source-pvc: <safe-source-identity>`
  - `backup.restic.io/operation: <backup | restore | bootstrap-restore | bootstrap-probe | retention-maintenance>`
  - `backup.restic.io/stage: <snapshot | clone | backup | verify-restore | verify | restore | bootstrap-probe | repository-inspect | repository-initialize | repository-commit | repository-restore-resolve | repository-restore-validate | retention | nfs | credentials>`
  - `backup.restic.io/pipeline-id: <safe-pipeline-identity>`
- Annotations:
  - Full human-readable source and pipeline values that cannot safely fit in labels.

`verify` and `verify-restore` are stages of a `backup` operation rather than separate operations. Resource names and metadata alone do not establish ownership. Before adopting, observing as authoritative, mutating, or deleting an existing resource, the orchestrator validates management identity, pipeline identity, and the workflow-relevant immutable configuration.

`repository-initialize` and `repository-commit` are stages of a `backup`
operation. Automatic `retention` is a post-acceptance stage of that operation;
an operator-requested later attempt uses the distinct `retention-maintenance`
operation. `repository-inspect` uses the operation whose decision it serves.
`repository-restore-resolve` and `repository-restore-validate` are read-only
stages of `restore` or `bootstrap-restore`.
Every stage has one immutable runner contract used for both creation and
resumption; no stage is inferred from a command string.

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
    State_JobCompleted --> Phase5_Reconcile : Read stage-specific outcome
    State_CleanupOnly --> Phase5_Cleanup : Never create another runner
    State_NeedsAttention --> [*] : Report explicit conflict
    
    Phase1_Snapshot --> Phase2_Clone
    Phase2_Clone --> Phase3_Backup
    Phase3_Backup --> Phase4_Wait
    Phase4_Wait --> Phase5_Reconcile : Job finishes
    Phase5_Reconcile --> Phase5_Runner : Create or resume next required runner
    Phase5_Runner --> Phase4_Wait
    Phase5_Reconcile --> Phase5_Finalize : HEAD accepts exact candidate
    Phase5_Finalize --> Phase5_Cleanup : Persist source PVC result
    Phase5_Finalize --> [*] : Preserve evidence if persistence fails
    Phase5_Cleanup --> [*] : Delete owned ephemeral resources
```

- **Detecting Completed Jobs**: If a runner Job is already complete, the resumed orchestrator reads its exact outcome and retries durable finalization before considering cleanup. Completed evidence is not discarded merely because the Job stopped running.
- **Immutable reconstruction**: A candidate snapshot, derived PVC, or runner Job must prove its source, data source, mounts, selector, credential reference, script contract, operation, stage, source, and pipeline relationships. Metadata-correct but spec-incompatible resources become `NeedsAttention` and remain untouched.
- **UID-bound runner observation**: Pod labels only narrow discovery. Logs, termination results, failure details, and deletion use the single Pod whose controlling owner reference matches the exact Job UID. Missing or ambiguous ownership fails closed; creation time is never a tiebreaker.
- **Runner Job retention**: Runner Jobs do not set an automatic Kubernetes TTL. Successful pipeline Jobs are removed only after matching repository/PVC finalization; retention Jobs are removed only after their maintenance result is projected. Interrupted or failed evidence remains until resumption or explicit managed-resource cleanup.
- **Repository-stage reconstruction**: Inspection, initialization, commit,
  restore-resolution, restore-validation, and retention Jobs are reconstructed
  and observed by the same
  exact Job/Pod UID rules as Restic data Jobs. A terminal commit outcome is
  cross-checked against canonical HEAD and commit bytes before PVC finalization;
  a contradiction becomes `NeedsAttention` and cannot clean up evidence.
- **Independent Finalization per PVC**: Each PVC pipeline is independent. Once one pipeline has a durable result, its owned ephemeral resources can be cleaned up without waiting for other PVCs. A failed finalization preserves that pipeline's evidence.
- **Cleanup-only reconstruction**: If durable source-PVC metadata matches a remaining pipeline's identity, operation, status, and exact result identity, that pipeline is closed and may only resume idempotent cleanup. It cannot transition back to Restic runner creation after partial cleanup.
- **Durable Run Tracking**: Before successful cleanup, the orchestrator stamps a state marker on the **Source PVC** using annotations:
  - `backup.restic.io/last-attempt-timestamp: <rfc3339-timestamp>`
  - `backup.restic.io/last-attempt-status: <Succeeded | Failed | VerificationFailed | BootstrapRequired | SafetyLockRejected | RepositoryMissing | RepositoryStateMissing | NeedsAttention>`
  - `backup.restic.io/last-attempt-operation: <backup | restore | bootstrap-restore | bootstrap-probe>`
  - `backup.restic.io/last-attempt-pipeline-id: <pipeline-identity>`
  - `backup.restic.io/last-backup-run: <orchestrator-job-name>` (the parent execution Job ID, e.g., `backup-orchestrator-28634120`)
  - `backup.restic.io/last-backup-timestamp: <rfc3339-timestamp>`
  - `backup.restic.io/last-backup-status: "Succeeded"`
  - `backup.restic.io/last-backup-repository-scope: <repository-scope>`
  - `backup.restic.io/last-backup-commit: <repository-commit-id>`
  - `backup.restic.io/last-backup-snapshot: <exact-restic-snapshot-id>`
  - `backup.restic.io/last-backup-acceptance-mode: pipeline-policy`
  - `backup.restic.io/last-backup-snapshot-identity-version: typed-v1`
  - `backup.restic.io/last-backup-verification-status: <succeeded | not-required>`
  - `backup.restic.io/last-restore-validation-timestamp: <rfc3339-timestamp>` remains the latest successful verification time and is absent until one exists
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

### Repository identity and layout

Each logical PVC has its own Restic repository. New repositories use this
versioned, collision-free layout:

```text
/mnt/restic-nfs/restic-k8s-backup/v2/<scope>/<namespace>/<pvc>/
├── repository/
└── metadata/
    ├── repository.json
    ├── HEAD.json
    ├── commits/<commit-id>.json
    ├── pending/initialize-<initialization-id>.json
    ├── maintenance/retention/<maintenance-id>/
    │   ├── attempt-1-intent.json
    │   ├── attempt-1-result.json
    │   ├── attempt-2-intent.json
    │   └── attempt-2-result.json
    └── writer.lock/lock.json
```

`repository-scope` is an explicit stable backup-domain identifier supplied by
`--repository-scope` and the matching Jsonnet `repositoryScope` field. An
omitted value defaults to `cluster-name` only when that value is itself a valid
scope. It is never derived from a Kubernetes cluster UID. A replacement
cluster reuses the original scope; simultaneously live clusters sharing one
export use different scopes.

Scope and namespace are lowercase DNS-1123 labels of 1 through 63 bytes. PVC
is a lowercase Kubernetes DNS-1123 subdomain of 1 through 253 bytes. The
pipeline ID is exactly the existing lowercase
`YYYYMMDDtHHMMSS.NNNNNNNNNz-<16 lowercase hex>` form. Full Restic repository
and snapshot IDs are exactly 64 lowercase hexadecimal characters. Commit IDs
are exactly pipeline IDs. These limits apply before a path, tag, Job, or
record is constructed.

One typed resolver owns all repository and metadata paths. Record values never
supply an arbitrary path. The resolver rejects non-absolute or non-canonical
mount roots, traversal, empty components, unsupported layouts, and any
symlink encountered from the mount root through the selected repository or
metadata path. The only supported layout is `v2`. An old flat or otherwise
unexpected repository is not registered or migrated automatically; inspection
fails closed with an actionable unsupported-repository diagnostic.

### Public repository record contract

Repository record version 1 is a public recovery contract.
Files are UTF-8 canonical JSON produced from the concrete schemas below: field
order is the documented order, there is no insignificant whitespace or
trailing newline, strings use Go `encoding/json` escaping, and unknown or
duplicate fields are rejected. Readers parse, validate, re-encode, and require
the bytes to match exactly. Timestamps are canonical UTC RFC3339Nano values
ending in `Z`. SHA-256 values are 64 lowercase hexadecimal characters and are
calculated over the canonical bytes of the referenced record.

`metadata/repository.json` is immutable and create-only:

```json
{"version":1,"repositoryScope":"homelab-primary","namespace":"apps","pvc":"postgres-data","layout":"v2","resticRepositoryId":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","createdAt":"2026-08-02T12:00:00Z"}
```

`createdAt` is the identity-publication time. No filesystem timestamp is
treated as repository creation evidence.

Before initializing a truly absent v2 repository, the runner create-only
publishes an initialization intent with exactly `version`,
`repositoryScope`, `namespace`, `pvc`, `layout`, `initializationId`, and
`createdAt`, in that order. `layout` must be `v2` and `initializationId` is a
pipeline ID. Initialization may resume only when that exact intent is valid
and the observed Restic repository has no snapshots or conflicting identity.
The identity record is published only after the 64-character Restic repository
ID is read back, after which the intent is removed. An existing repository
without a valid identity or initialization intent is unregistered and fails
closed.

An immutable acceptance commit has this exact schema (nullable fields are
present as JSON `null`):

```json
{"version":1,"repositoryScope":"homelab-primary","namespace":"apps","pvc":"postgres-data","commitId":"20260802t120000.000000000z-0123456789abcdef","backupPipelineId":"20260802t120000.000000000z-0123456789abcdef","acceptanceMode":"pipeline-policy","snapshotIdentityVersion":"typed-v1","snapshotId":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","backupCompletedAt":"2026-08-02T12:05:00Z","acceptedAt":"2026-08-02T12:08:00Z","verification":{"status":"succeeded","completedAt":"2026-08-02T12:08:00Z"},"legacyRegistration":null}
```

`acceptanceMode` is `pipeline-policy` and `snapshotIdentityVersion` is
`typed-v1`. Verification is `succeeded` with a non-null completion time or
`not-required` with a null time. The commit uses the pipeline ID as both commit
and backup pipeline ID. The existing `legacyRegistration` field is reserved
and must be JSON `null`; unsupported non-null pre-release shapes are rejected
instead of decoded through a compatibility branch.

`metadata/HEAD.json` is the only replaceable acceptance pointer:

```json
{"version":1,"repositoryScope":"homelab-primary","namespace":"apps","pvc":"postgres-data","generation":17,"commitId":"20260802t120000.000000000z-0123456789abcdef","snapshotId":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","commitSha256":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","latestSuccessfulVerification":{"commitId":"20260726t120000.000000000z-fedcba9876543210","completedAt":"2026-07-26T12:08:00Z"}}
```

Generation starts at 1 and increases by exactly one. The latest successful
verification is null until one exists, points to the current commit when it
was verified, and otherwise carries forward the prior validated value.

The writer-lock record contains exactly `version`, repository source fields,
`operation` (`initialize`, `commit`, or `retention`), `pipelineId`,
`jobNamespace`, `jobName`, `jobUid`, and `acquiredAt`. Kubernetes Job
namespace/name follow Kubernetes name validation and `jobUid` is a UUID.

Retention uses a distinct validated `maintenanceId` with the same lexical form
as a pipeline ID. A maintenance ID identifies one automatic or explicit
action; `attempt` is 1 or 2 within that action. Records are an append-only audit
and reconstruction ledger and never authorize Kubernetes ownership or choose a
recovery snapshot.

An immutable intent has this exact canonical field order:

```json
{"version":1,"repositoryScope":"homelab-primary","namespace":"apps","pvc":"postgres-data","maintenanceId":"20260802t120000.000000000z-0123456789abcdef","attempt":1,"repositoryId":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","headGeneration":17,"commitId":"20260802t120000.000000000z-0123456789abcdef","commitSha256":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","snapshotId":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","policy":{"keepDaily":7,"keepWeekly":4},"snapshotFilter":{"tags":["restic-k8s-backup:v1","scope:homelab-primary","namespace:apps","pvc:postgres-data"]},"consideredSnapshotIds":["0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"],"keptSnapshotIds":["0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"],"removedSnapshotIds":[],"startedAt":"2026-08-02T12:10:00Z"}
```

The tag array is in the shown marker/scope/namespace/PVC order and is passed to
Restic as one conjunctive filter. Every considered snapshot must have those
four typed source tags and exactly one valid typed pipeline tag. The three ID
arrays contain sorted, unique full Restic IDs. Kept and removed are disjoint;
their union is exactly considered. The selected HEAD snapshot is considered
and kept and is never removed. Policy values are non-negative and not both
zero. Canonical intent bytes are the sole authorization for the recorded exact
removal set, and their SHA-256 is the intent identity used by the result.

An immutable terminal result has this exact canonical field order:

```json
{"version":1,"repositoryScope":"homelab-primary","namespace":"apps","pvc":"postgres-data","maintenanceId":"20260802t120000.000000000z-0123456789abcdef","attempt":1,"commitId":"20260802t120000.000000000z-0123456789abcdef","status":"succeeded","intentSha256":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","completedAt":"2026-08-02T12:11:00Z","error":null,"repositoryId":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","postHeadGeneration":17,"postCommitSha256":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","postSnapshotId":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","headSnapshotRediscovered":true}
```

`status` is `succeeded` or `failed`. Success requires null error, exact
post-operation identity equal to the intent proof, and
`headSnapshotRediscovered:true`. Failure requires a trimmed printable error of
1 through 1024 bytes and records the strongest observation available; the four
post-operation proof fields are nullable, including a nullable rediscovery
boolean when observation is uncertain. Completion cannot precede intent start.
If execution cannot publish a canonical result, absence of the result means
the attempt is incomplete; no failure record is fabricated from partial
knowledge.

### Repository publication and storage assumptions

The runner acquires the writer lock with atomic create-only directory
creation. It writes create-only immutable records through a same-directory
temporary file, flushes the file, publishes without replacement, and flushes
the containing directory. To advance `HEAD`, it writes and flushes a
same-directory temporary file, atomically renames it over `HEAD.json`, flushes
the directory, and reads back identity, HEAD, and the selected commit. Before
replacement it proves the previous generation and commit still match what it
read before acquiring the lock. A crash therefore selects the old or new HEAD,
never an orphan commit by filename or time. Stale locks are never broken by
age; repair is explicit and ownership-aware.

Supported NFS storage must provide exclusive create/mkdir, atomic
same-filesystem rename, file and directory flush durability, and close-to-open
read consistency for one mounted export. Repository and metadata paths may not
cross filesystems. If these properties or no-symlink traversal cannot be
established, repository-state mutation and automatic recovery are unsupported
and fail closed.

The records protect against torn writes, accidental edits, misplaced files,
and contradictions. A malicious writer with NFS write access, rollback of the
entire export, and availability attacks are out of scope. Records are not
separately signed: there is no repository-adjacent signing key, and the Restic
password remains only in externally recreated Kubernetes Secret state. Every
commit and restore still validates the encrypted Restic repository ID, exact
snapshot ID, and expected snapshot tags. A future authenticated-record version
would require a new explicit public record version and migration.

### Typed snapshot tags

Every new snapshot carries exactly one of each machine tag:

```text
restic-k8s-backup:v1
scope:<repository-scope>
namespace:<namespace>
pvc:<pvc>
pipeline:<pipeline-id>
```

Tags are built by the repository package, are at most 320 bytes each, and are
validated before Job creation. Duplicate, missing, or contradictory machine
tags fail validation. New candidates write only this typed machine set; no raw
namespace/PVC compatibility tags are added.

### Acceptance, retention, and recovery

The repository-state runner uses the same project-owned, immutable-version
runner image as Restic. The first compatible runner bundles the helper built
from this repository and Restic 0.18.1. Deployments must use an immutable
semantic-version tag or image digest; floating tags are unsupported. All
active backup, verification, repository inspection, initialization, commit,
restore-resolution, restore-validation, retention, restore, and bootstrap-probe Jobs share the existing
`--max-concurrent-jobs` capacity limit.

A candidate becomes accepted only after backup succeeds, its full typed
identity is validated, and any required verification succeeds. Under the
writer lock the runner create-only publishes the immutable commit, advances
HEAD by one generation, and performs exact readback. Only then may the source
PVC be finalized with the same pipeline, commit, snapshot, acceptance mode,
and verification facts. Cleanup still follows PVC finalization.

Retention is post-acceptance maintenance. The automatic action for an accepted
commit uses that commit/pipeline ID as its maintenance ID. An operator-requested
action uses a fresh maintenance ID that differs from the current commit and
every existing ledger ID. The identity rule makes the one automatic action for
current HEAD discoverable without timestamps or directory ordering.

The helper first validates repository identity, HEAD, selected commit,
repository ID, the exact HEAD snapshot, and its typed tags. It resolves the PVC
policy before Job creation, asks Restic for one structured dry-run plan using
the complete conjunctive source-tag filter, strictly normalizes every group and
full snapshot ID, and publishes the exact intent under the writer lock only
after revalidating unchanged HEAD. Malformed, duplicate, partial, mixed-source,
unexpected-group, or unaccounted output authorizes no mutation.

Phase 4 executes the sorted full removal IDs in one `restic forget` invocation
with no policy flags and no combined `--prune`; it never reruns the policy as
the destructive command. An initially empty removal set skips `forget`.
Already absent removal IDs are treated as reconciled, while every still-present
removal candidate must retain the expected typed source identity. Once the set
is reconciled, including an empty set, it runs one separate `restic prune`,
rereads identity/HEAD/commit/repository/snapshot proof, and publishes one
immutable terminal result before releasing the metadata writer lock. No newly
discovered snapshot is added to an existing intent.

PVC annotations separately project `last-retention-maintenance-id`,
`last-retention-commit`, `last-retention-attempt`,
`last-retention-started-at`, `last-retention-completed-at`,
`last-retention-status`, `last-retention-intent-sha256`, and
`last-retention-error`. Status is exactly `succeeded` or `failed`; the error
annotation is absent on success. Projection is one exact compare-and-patch
transaction and contradictory existing values become `NeedsAttention`.
Retention changes neither `last-attempt-*` nor `last-backup-*`. A terminal Job
is deleted only after its exact terminal result is projected and read back.
Replacing an older retention projection is allowed only when it exactly
matches its canonical terminal ledger and the new projection follows the
documented attempt/action ordering; otherwise the patch is contradictory.

An intent without a result resumes the same maintenance ID and attempt and
does not consume a retry. A caught automatic attempt-1 failure makes the run
fail; the next scheduled run dispatches attempt 2 before creating a new backup
for that PVC, but only after the attempt-1 result is projected. A disabled PVC
does not create any automatic maintenance Job, including a replacement for an
intent-only attempt, although an already-created Job is still observed and a
terminal ledger may still be projected. A caught attempt-2 failure exhausts
that maintenance ID. Later scheduled runs may accept a new backup, whose
automatic maintenance ID is its new commit ID.

Attempt 2 runs a new complete dry-run under the same source, accepted HEAD,
policy, and filter and publishes a new immutable intent. Its exact sets may
differ after partial attempt-1 reconciliation, but it cannot change attempt 1,
run after HEAD changes, or derive authorization from a non-failed result.

An operator may request work through
`--run-retention-maintenance=namespace/pvc`; this finite maintenance-only mode
may target a disabled but existing PVC and never creates a backup. It first
resumes exactly one current-HEAD incomplete or failed-attempt-1 action,
regardless of origin. Only when none is actionable may it allocate a new
explicit maintenance ID at attempt 1. Multiple actionable actions, a changed
HEAD, an absent source PVC, or contradictory ledger/PVC/Job identity becomes
`NeedsAttention`; neither scheduled nor explicit execution selects a "latest"
maintenance directory. Retention failure makes the overall run fail but never
revokes or alters accepted backup fields.

An exact intent-only ledger may create a replacement Job with the same action
and attempt after current source/HEAD validation; it never adopts a resource
from repository evidence. An exact terminal ledger may be projected without a
remaining Job after the same validation. Repository records still do not
authorize adopting, mutating, or deleting any pre-existing Kubernetes
resource.

Automatic recovery requires valid matching identity, HEAD, commit, canonical
hash, repository ID, exact snapshot, and source tags. An empty target restores
the full HEAD snapshot ID. A non-empty target is safety-lock rejected. Missing
or contradictory state starts no restore, initialization, retention, or
fallback selection. Declarative `latest` means exact committed HEAD; it never
means Restic raw latest. An operator-supplied hexadecimal selector may restore
a non-HEAD snapshot only after exact repository/source identity validation.

Old flat repositories and obsolete pre-release record shapes are unsupported.
They fail closed and are never registered, migrated, dual-read, or selected by
automatic recovery. Development repositories using those shapes may be
discarded and recreated as typed v2 repositories.

- Deduplication and Restic locking remain isolated to each logical PVC.
- Repository metadata selects recovery data but never authorizes Kubernetes
  ownership, mutation, adoption, or deletion.

---

## 5. Security & RBAC Controls

The orchestrator operates within the principle of least privilege, governed by a custom `ClusterRole`:

### Secret Management
- **Restic Repository Encryption**: The encryption key for each PVC repository is stored in a Kubernetes `Secret`. There will be one shared password for all repositories.
- An operator-owned source Secret in the controller namespace contains the configured password key. It is read but never adopted or deleted.
- Before scheduling runners, the orchestrator creates or rotates an owned `backup-restic-credentials` Secret in each target namespace. Same-named unmanaged or incompatible immutable Secrets are rejected and left untouched.
- Backup, verification, and restore Jobs populate `RESTIC_PASSWORD` from that target Secret with `SecretKeyRef`; the literal password is not present in Job specifications.
- Target credential Secrets persist across normal runs and are deleted only by explicit managed-resource cleanup after ownership validation.
- Job-creating modes require an explicitly configured, immutable combined runner
  image containing both the orchestrator helper and Restic. Upgrades require an
  explicit manifest change followed by unit, vet, and minikube smoke
  verification.

### RBAC Privileges Required
The Go Orchestrator ServiceAccount requires the following permissions:

| API Group | Resources | Verbs | Reason |
| --- | --- | --- | --- |
| `""` (Core) | `persistentvolumeclaims` | `get`, `list`, `create`, `patch`, `update`, `delete` | Finalize source metadata and manage derived and NFS claims |
| `""` (Core) | `persistentvolumes` | `get`, `list`, `create`, `update`, `delete` | Ensure, repair a proven stale claim UID, and explicitly clean up managed NFS volumes |
| `""` (Core) | `namespaces` | `get`, `list` | Discover target namespaces |
| `""` (Core) | `secrets` | `get`, `create`, `update`, `delete` | Read the source password and reconcile owned target-namespace runner credentials |
| `""` (Core) | `pods`, `pods/log` | `get`, `list`, `delete` | Monitor runner Pods, fetch logs, and perform owned cleanup |
| `batch` | `jobs` | `get`, `list`, `create`, `delete` | Manage backup, verification, repository-state, retention, restore, and bootstrap-probe Jobs |
| `snapshot.storage.k8s.io` | `volumesnapshots` | `get`, `list`, `create`, `delete` | Provision and clean up CSI Volume Snapshots |

---

## 6. Concurrency and Rate Limiting

To prevent a cluster-wide backup wave from overwhelming the CSI storage
backend or saturating the bandwidth of the external NFS server, the
orchestrator implements **strict execution concurrency limiting**.

### Concurrency Architecture
- **Configurable Limit**: `--max-concurrent-jobs` limits active Restic runners, not merely newly queued PVC pipelines.
- **Complete accounting**: Before PVC selection or restore-only filtering, the orchestrator inventories every managed active candidate-backup, verification, repository-inspection, initialization, commit, restore-resolution, restore-validation, retention, restore, and bootstrap-probe Job in scope. Each consumes one slot, including valid work for a disabled PVC and orphaned work whose source PVC is missing.
- **Dynamic Queueing**: No new runner starts while the active runner count is at or above the configured limit.
- **Non-blocking Re-attachment**: Existing Jobs are reattached and observed rather than terminated if a lower configuration means they already exceed the limit. New runners wait until the active count falls below the limit.
- **Observation uncertainty**: Pending timeouts are `still-active`, not terminal failures. A non-terminal observation exit or API inspection failure keeps capacity reserved and stops remaining queued dispatch for that orchestrator run.
- **Scheduled-run exclusion**: `CronJob.spec.concurrencyPolicy: Forbid` prevents overlapping scheduled orchestrator Jobs. The in-process scheduler separately controls per-PVC Restic runner capacity.

---

## 7. Restoration and Disaster Recovery

The orchestrator integrates disaster recovery mechanisms and declarative manual restoration to manage volume lifecycle operations natively.

### Safety Lock & Automatic Restoration (Disaster Recovery)
When a Kubernetes cluster is completely recreated, stateful workloads and their PersistentVolumeClaims (PVCs) are provisioned empty and without their historical annotations. If the orchestrator executes blindly, it runs a backup of the empty volume over the existing NFS restic repository, which can eventually prune valid historical snapshots.

To protect data, the normal backup workflow implements a repository-first
safety check before creating a candidate:
1. **Targeting**: The orchestrator detects a PVC that has no backup annotations.
2. **Repository resolution**: A structured repository-state Job resolves the
   typed locator and validates repository identity, canonical HEAD, its exact
   immutable commit, the Restic repository ID, the full snapshot ID, and the
   expected source tags. Raw Restic `latest` is never queried as acceptance
   state.
3. **Pre-flight Check**: When committed recovery data exists, a read-only
   bootstrap-probe Job inspects the live target without treating the probe as a
   successful backup. Repository absence or a valid empty initialized
   repository proceeds directly to the ordinary backup path without a probe.
4. **Execution**: The bootstrap workflow performs the check:
   - Uses the classified repository state from the structured resolver.
   - Checks if the mounted target is empty (ignoring only a root
     `lost+found`).
   - If a valid committed repository exists:
     - **PVC is Empty (Auto-Restore)**: The orchestrator records the resolved
       full HEAD proof in a durable restore request and runs a distinct restore
       operation.
     - **PVC is Not Empty (Safety Block)**: The orchestrator aborts and reports an explicit safety-lock failure. This prevents overwriting valid history.

After any exact resumable Kubernetes pipeline has been reconstructed first,
the complete selection table before new candidate or restore creation is:

| Repository state | Target PVC | Result |
| --- | --- | --- |
| V2 repository and identity are both absent | Empty or non-empty | Normal mode initializes v2 through a valid intent and starts the ordinary backup path; restore-only records `RepositoryMissing` |
| Valid v2 identity, zero Restic snapshots, and no HEAD | Empty or non-empty | Normal mode creates the first candidate; restore-only records `RepositoryMissing` because no accepted recovery snapshot exists |
| Valid committed state and an exact accepted-backup PVC projection that still matches source, scope, HEAD commit, snapshot, and verification facts after repository-ID validation | Empty or non-empty | Permit the ordinary backup path |
| Valid committed state and an exact successful restore baseline that still matches repository ID, HEAD, and the restored snapshot | Empty or non-empty | Skip bootstrap probing and permit the ordinary backup path |
| Valid identity, HEAD, commit, and exact Restic snapshot but no matching accepted-backup or restore baseline | Empty | Restore the full exact HEAD snapshot ID |
| Valid identity, HEAD, commit, and exact Restic snapshot but no matching accepted-backup or restore baseline | Non-empty | Record `SafetyLockRejected`; no restore or backup |
| Repository path/config, initialization residue, or snapshots exist without the complete valid identity/HEAD state required for that state | Any | Record `RepositoryStateMissing`; do not initialize, restore, retain, or create a candidate |
| Identity, HEAD, commit, hash, tags, repository ID, scope, source, or snapshot disagree | Any | Record `NeedsAttention`; preserve all evidence and report all contradictions |
| HEAD snapshot is absent | Any | Record `NeedsAttention`; never choose another snapshot |
| Old flat or otherwise unsupported repository exists | Any | Record `RepositoryStateMissing`; no automatic selection or migration |

Restore-only mode uses separate repository inspection and `bootstrap-probe`
operations for an untriggered PVC with no durable backup or restore state. The
probe mounts the target PVC, consumes runner capacity, and reports a structured
result without initializing or backing up a repository. A missing or valid
initialized-but-uncommitted repository records `RepositoryMissing` and skips
restore; a valid committed repository plus an empty PVC starts a new
`bootstrap-restore` pipeline with the already resolved full HEAD ID; a
non-empty PVC records `SafetyLockRejected` and starts no Restore Job. Explicit
validated restore triggers bypass volume emptiness eligibility because they
are intentional, but they do not bypass repository, snapshot, or exclusive
target-use validation.

### Durable restore request

Before creating any Restore Job, the orchestrator atomically publishes
`backup.restic.io/restore-request` on the source PVC as canonical JSON with
this exact field order:

```json
{"version":1,"requestId":"20260802t130000.000000000z-0123456789abcdef","operation":"bootstrap-restore","selectorKind":"head","requestedSelector":"latest","repositoryScope":"homelab-primary","namespace":"apps","pvc":"postgres-data","repositoryId":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","headGeneration":17,"commitId":"20260802t120000.000000000z-0123456789abcdef","commitSha256":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","headSnapshotId":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","snapshotId":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}
```

It uses the repository-record canonical JSON and timestamp/ID validation rules.
`operation` is `restore` or `bootstrap-restore`; `selectorKind` is `head` or
`explicit-snapshot`. `headSnapshotId` is the exact snapshot selected by the
observed HEAD commit; `snapshotId` is the exact restore selection and may
differ only for `explicit-snapshot`. The restore pipeline ID is exactly
`requestId`. An explicit trigger without a request ID receives a new
pipeline-form request ID in this atomic patch. Job creation and discovery must
match the complete canonical request bytes, combined image, credentials,
mounts, source, and full snapshot ID. A request is never reconstructed from a
Job name, timestamp, or log.

With no pending request, an explicit trigger resolves one new request and uses
the supplied valid request ID or generates one; a request-ID annotation without
either a trigger or a pending request is contradictory. With a pending explicit
request, trigger, request ID, operation, selector, and all proof must match
exactly. A pending bootstrap request has no trigger and resumes only as
`bootstrap-restore`. Changed or partial annotations become `NeedsAttention`,
apart from the narrowly defined replacement of a projected terminal failure
after explicit cleanup.

Selection and post-restore validation use two concrete read-only
repository-state runner stages. `repository-restore-resolve` receives the
validated selector kind and original selector, validates v2 identity and HEAD,
lists the complete typed source snapshot set when resolving a hexadecimal
prefix, and returns source, repository ID, HEAD generation/commit/hash/snapshot,
selection kind, and one full selected ID. After the exact returned proof is
published in the PVC request, its Job may be deleted.
`repository-restore-validate` receives the exact canonical PVC request bytes
and returns the same proof only if repository ID, HEAD, commit, HEAD snapshot,
and selected typed snapshot still match. Both Jobs use read-only NFS access,
explicit no-lock Restic reads, the immutable combined image, strict structured
results, exact Job/Pod UID reconstruction, and shared runner capacity. The
Restore Job starts only after resolve publication and terminal success is
projected only after validate success.

The structured repository status is exactly `restore-resolved` or
`restore-validated` on success. Fail-closed selection statuses are
`restore-snapshot-missing`, `restore-selector-ambiguous`,
`restore-validation-failed`, the existing `repository-missing` or
`repository-state-missing`, and `contradictory`. Missing or ambiguous explicit
selection and any validation mismatch are `NeedsAttention`; repository absence
remains the no-restore `RepositoryMissing` outcome. No status authorizes a
fallback snapshot.

Before publishing the request and again before Job creation, the orchestrator
lists Pods and proves that no other non-terminal Pod mounts the target PVC. A
terminating non-terminal Pod, list failure, ambiguous ownership, or active
mount blocks the restore. The bootstrap Restore Job additionally rechecks that
the target is empty immediately before invoking Restic. An explicit restore
may intentionally target non-empty data but still requires exclusive target
use. These checks reduce the Kubernetes race surface; operators must keep the
workload scaled down until restore finalization completes.

### Declarative Manual Restore
Users can manually trigger a restore of a PVC's backup at any time:
1. **Trigger**: Workloads mounting the PVC are scaled down, and the PVC is annotated with `backup.restic.io/restore-trigger: "latest"` or a specific Restic snapshot ID. `latest` resolves to committed HEAD. For a new attempt the operator may also set `backup.restic.io/restore-request-id` to a fresh pipeline-form ID; when absent, the orchestrator generates and persists one before Job creation. A specific selector is a 1-through-64-character lowercase hexadecimal prefix. The helper lists snapshots through the complete conjunctive typed source filter, validates every candidate's typed identity, matches the prefix itself, and requires exactly one full 64-character ID. It never delegates ambiguity resolution to raw Restic `latest` or prefix selection. A non-HEAD selection is an intentional operator override and does not move HEAD or change tags.
2. **Restore Execution**: The orchestrator detects the annotation, bypasses the backup pipeline, and creates a Restore Job that mounts the target PVC (Read-Write) and NFS.
3. **Completion**:
   - The Job receives only the already resolved full snapshot ID, restores `${SNAPSHOT_ID}:/data` to the target PVC root, and returns that exact ID through the runner result protocol. It does not resolve raw `latest` or mutate snapshot tags.
   - Before reporting success, the helper revalidates repository identity, the
     same observed HEAD proof, and the selected snapshot's typed identity.
   - In one exact compare-and-patch transaction, success records
     `last-restore-request-id`, `last-restore-operation`,
     `last-restore-selection-kind`, `last-restore-repository-scope`,
     `last-restore-repository-id`, `last-restore-head-generation`,
     `last-restore-commit`, `last-restore-commit-sha256`,
     `last-restore-head-snapshot`,
     `last-restore-snapshot`, `last-restore-status`, and
     `last-restore-timestamp`, updates the matching `last-attempt-*` fields,
     removes any prior `last-restore-error`, and removes the pending request,
     request-ID, and trigger annotations. Only after exact readback may the
     successful Job be deleted.
   - A terminal failure records the same request identity and bounded
     printable `last-restore-error` of 1 through 1024 bytes but preserves the
     Job, pending request, and trigger.
     Because the target may be partially mutated, it is never retried or
     cleaned automatically. After inspection and explicit managed cleanup, an
     operator supplies a fresh request ID. The orchestrator may replace the old
     pending request only when its exact terminal failure is projected and all
     resources for the old request are absent; otherwise the new request
     conflicts and no Job starts.
   - Restore state is separate from `last-backup-*`. A successful restore proof
     matching the current repository ID, HEAD, and selected typed snapshot is
     nevertheless a valid source baseline for the next normal backup; it does
     not claim that the restore itself created or accepted a backup. Changed or
     contradictory proof is `NeedsAttention` and starts no backup.

`last-restore-status` and the matching generic attempt status are exactly
`Succeeded` or `Failed`. `last-restore-error` is absent on success and required
on failure. Repository/selection safety outcomes that start no Restore Job use
the existing exact `RepositoryMissing`, `RepositoryStateMissing`,
`SafetyLockRejected`, or `NeedsAttention` attempt status rather than pretending
a restore ran.

### Restore-Only Mode
Using the `--restore-only` CLI flag (or `restoreOnly: true` Jsonnet config), you can run the orchestrator in a mode that skips regular backups, processes explicit restore triggers, and runs bootstrap eligibility probes for untriggered state-less PVCs. This is particularly useful for cluster bootstrapping or emergency restores.
