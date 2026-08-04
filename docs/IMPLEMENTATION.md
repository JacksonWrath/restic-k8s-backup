# Implementation Guide: Restic K8s Backup

This guide details the pre-cutover codebase structure, Go orchestrator CLI
design, Kubernetes manifest setup via Jsonnet, and operation procedures for the
implementation that is being replaced.

**Transition notice:** This file is a non-authoritative map of current code.
Use [HOMELAB_DESIGN.md](HOMELAB_DESIGN.md) as the approved target contract and
[HOMELAB_SIMPLIFICATION_PLAN.md](HOMELAB_SIMPLIFICATION_PLAN.md) as the ordered
runtime workstream. Task S7 will rewrite this guide for the simplified runtime.

Ordered, behavior-preserving simplification work is tracked in
[CLEANUP_IMPLEMENTATION_PLAN.md](CLEANUP_IMPLEMENTATION_PLAN.md). Design ideas
that are not yet approved are kept separately in
[DESIGN_CHANGE_PROPOSALS.md](DESIGN_CHANGE_PROPOSALS.md) and must not be treated
as current behavior.

The approved repository-durable recovery rollout is tracked in
[REPOSITORY_DURABLE_RECOVERY_PLAN.md](REPOSITORY_DURABLE_RECOVERY_PLAN.md).
Its phase table distinguishes the implemented schema, candidate acceptance,
and destructive-retention lifecycle from later exact-recovery changes.
The retention-specific Phase 0-2 remediation is tracked in
[DURABLE_RECOVERY_DESIGN_REMEDIATION_PLAN.md](DURABLE_RECOVERY_DESIGN_REMEDIATION_PLAN.md).
The completed review of the retention, exact-recovery, and integrated-
verification contract is recorded in
[DURABLE_RECOVERY_REMAINING_DESIGN_AUDIT.md](DURABLE_RECOVERY_REMAINING_DESIGN_AUDIT.md).

---

## 1. Directory Structure

The project layout separates the Go implementation from the deployment configurations:

* **[cmd/backup-orchestrator](../cmd/backup-orchestrator)**: Contains the CLI entry point and process wiring: configuration loading, signal handling, client initialization, logging, and exit status ([main.go](../cmd/backup-orchestrator/main.go)).
* **[internal/orchestrator](../internal/orchestrator)**: Owns the finite orchestration workflow:
  - Top-level execution and workflow transitions ([service.go](../internal/orchestrator/service.go))
  - Active-runner inventory before PVC filtering ([inventory.go](../internal/orchestrator/inventory.go))
  - State discovery and reconstruction ([state.go](../internal/orchestrator/state.go))
  - Kubernetes resource orchestration and explicit cleanup planning ([resources.go](../internal/orchestrator/resources.go))
  - Runner Job execution and typed observation handling ([job.go](../internal/orchestrator/job.go))
  - Transactional source-PVC finalization ([finalization.go](../internal/orchestrator/finalization.go))
  - Normal pipeline cleanup ([cleanup.go](../internal/orchestrator/cleanup.go))
  - Automatic and explicit retention execution, projection, and retry ([retention.go](../internal/orchestrator/retention.go))
  - Shared runner-capacity scheduling ([scheduler.go](../internal/orchestrator/scheduler.go))
* **[internal/config](../internal/config)**: Owns isolated CLI/environment loading, defaults, mode-aware validation, restore-selector validation, and test-only fault-injection settings.
* **[internal/pipeline](../internal/pipeline)**: Owns pipeline identities, typed phases and outcomes, one concrete state representation with a copied artifact view, validated resource-graph reconstruction, durable finalization records, cleanup-only state, and in-process advancement after successful API mutations.
* **[internal/kube](../internal/kube)**: Provides the concrete Kubernetes facade, including typed discovery descriptions, immutable create-or-validate checks, exact Job/Pod observation, and ownership-aware cleanup.
* **[internal/restic](../internal/restic)**: Owns embedded runner scripts, one canonical immutable contract per runner stage, typed backup/verification/restore/bootstrap-probe Job builders and their shared renderer, discovery validation against those same contracts, and the stage-aware structured result protocol.
* **[internal/repository](../internal/repository)**: Owns validated scope/source/maintenance identity, the centralized v2 locator and per-attempt maintenance paths, canonical version-1 accepted-backup and retention intent/result records, stable hashes, typed snapshot tags and retention filters, and path/symlink rejection.
* **[internal/repositorystate](../internal/repositorystate)**: Owns the structured repository helper command: canonical requests and results, typed Restic JSON parsing, exact identity checks, create-only immutable publication, atomic `HEAD.json` replacement and readback, initialization intents, writer locks, retention planning and exact-ID execution, and deterministic maintenance-ledger discovery/reconstruction/publication.
* **[jsonnet](../jsonnet)**: Defines the `CronJob`, RBAC, and deployment defaults.
* **[jsonnet/environments/minikube](../jsonnet/environments/minikube)**: Contains the Tanka environment, fixtures, and integrated E2E harness.

Tests follow the same ownership boundaries. Orchestrator tests are grouped by
run/discovery, backup, restore, runner observation, infrastructure, scheduling,
state reconstruction, and explicit cleanup. Kubernetes facade tests sit beside
their corresponding jobs, discovery, volumes, credentials, builders, metadata,
and infrastructure concerns.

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
- `--restic-image`: Required combined project runner image used for backup,
  verification, restore, bootstrap-probe, and repository-state Jobs. Normal
  runner-creating modes require an immutable semantic-version tag or digest;
  `homelab/backup-orchestrator:local` is reserved for the minikube harness.
- `--cluster-name`: Host/cluster identifier tagged on snapshots.
- `--repository-scope`: Stable lowercase DNS-1123 backup-domain identifier for
  repository recovery. It defaults to `cluster-name` only when that value is a
  valid scope. Repository-state helpers use the value in their canonical
  identity. Candidate backup, verification, bootstrap-probe, and restore
  runners use that scope and the v2 repository path.
- `--default-keep-daily` and `--default-keep-weekly`: Retention settings for forgotten snapshots.
- `--max-concurrent-jobs`: Maximum active backup, verification, restore,
  bootstrap-probe, repository inspection, initialization, commit,
  restore-resolution, restore-validation, and retention Jobs. Jobs discovered
  before PVC filtering during restart count toward the same capacity.
- `--dry-run`: Enables dry-run mode where tasks are logged but no changes are made to the cluster.
- `--restore-only`: Skips regular backups, processes explicit restore triggers, and runs non-backup bootstrap eligibility probes for untriggered state-less PVCs.
- `--cleanup-managed-resources`: Runs explicit cleanup in the configured namespace scope and exits. It inventories and preflights the full scope, then deletes owned runners/Pods, derived PVCs, VolumeSnapshots, non-NFS PVs, and target-namespace runner credential Secrets in dependency order. Stable managed NFS infrastructure is last and is removed only after validating both sides of the PV/PVC pair and proving that no active Pod may still mount the claim. Inspection failures, active mounts, and same-named unmanaged resources are left untouched. The operator-owned source password Secret is never removed.
- `--run-retention-maintenance=namespace/pvc`: Runs one finite retention-only action for the exact target and exits. It may target a disabled PVC, resumes exactly one actionable immutable ledger before allocating a fresh action, and never chooses an action by time or directory order. It cannot be combined with restore-only or explicit cleanup mode.
- `--cleanup-timeout`: Positive Go duration bounding the entire explicit managed-resource cleanup command (default `10m`). A deadline or cancellation stops later dependent phases, preserves resources whose safe deletion cannot be proven, and returns an actionable error; cleanup never force-deletes finalizers or unrelated Pods.
- `--log-level`: Logs filtering (e.g. `debug`, `info`, `warn`, `error`).

Configuration is validated before Kubernetes clients are created. Global and per-PVC retention values must be non-negative, and the resolved daily/weekly policy cannot be all zero because the pinned Restic command requires at least one retention policy. `--max-concurrent-jobs` must be at least one, duration and log-level values must be valid, and settings used only to create runner Jobs, including the combined image, are not required by dry-run or explicit cleanup mode. Floating, malformed, or missing runner images fail before any Kubernetes client or namespace prerequisite is created. Invalid PVC annotations are rejected before a new snapshot or other pipeline resource is created.

Repository scope validation is unconditional because it is part of the public
repository identity contract. Scope and namespace use lowercase DNS-1123
labels (maximum 63 bytes), PVC uses a lowercase DNS-1123 subdomain (maximum
253 bytes), and exact repository/snapshot identities use full 64-character
lowercase Restic IDs. The Jsonnet `repositoryScope` field renders the matching
CLI flag and follows the same cluster-name default.

### Repository acceptance rollout boundary

The repository-state helper and its Kubernetes Job contracts are implemented,
and the normal backup lifecycle now sequences inspection, initialization,
candidate creation, optional verification, and repository commit through them. The
`repository-state` subcommand accepts one canonical JSON request from a fixed
environment variable, resolves the repository only through
`internal/repository`, invokes Restic directly from Go, and writes a strict
structured termination result. Supported operations are inspection, v2
initialization, accepted-snapshot commit, retention discovery, and retention execution. Candidate
backup Jobs use the collision-free v2 path and typed snapshot tags, return a
full exact snapshot ID plus typed source identity, and never initialize,
forget, or prune. Retention planning runs Restic's structured dry-run with
one conjunctive typed source filter, normalizes and validates the complete
keep/remove sets, and create-only publishes an immutable per-attempt intent.
While holding the repository metadata writer lock, execution reconciles and
identity-checks every intended removal, invokes one sorted policy-free exact-ID
forget when IDs remain, always invokes prune separately, verifies the exact
current HEAD snapshot, and publishes an immutable terminal result before
releasing the lock. The orchestrator projects only the dedicated
`last-retention-*` PVC fields with exact compare-and-patch semantics and deletes
a terminal retention Job only after exact projection.

Automatic retention uses the accepted commit ID as its deterministic
maintenance ID. Intent-only attempts resume unchanged; a projected failed
attempt 1 authorizes one attempt 2 bound to the first result hash; success or a
failed attempt 2 exhausts that action without blocking later backups. Disabled
PVCs receive no new automatic action, but already-created active or terminal
retention Jobs remain observable and finalizable. Explicit retention uses
deterministic ledger discovery, rejects multiple actionable ledgers or changed
HEAD, and allocates a fresh collision-checked action only when none is
actionable.

Mutating helper operations use an atomic create-only writer-lock directory.
Immutable initialization/retention intents, identity, commit, and retention
result records are published with
same-directory temporary files, flushes, and create-only links. `HEAD.json` is
replaced by same-directory atomic rename, flushed, and read back with the exact
identity, canonical commit hash, full Restic repository ID, full snapshot ID,
and typed tags. An unresolved or unreadable lock fails closed and is never
broken by age. A restart can observe old or new HEAD; orphan commits remain
audit evidence and are never selected by filename or time.

Inspection mounts repository storage read-only. Its Restic config and snapshot
queries therefore use explicit `--no-lock` reads; initialization and commit
remain read-write operations governed by the repository metadata writer lock.
Retention takes the same writer lock before destructive reconciliation and
holds it through immutable terminal-result publication.

The centralized locator calculates only
`restic-k8s-backup/v2/<scope>/<namespace>/<pvc>` and never accepts a path from a
record. It derives retention ledger paths from a validated maintenance ID and
attempt, and checks existing path components for symlinks before filesystem
access. Old flat and obsolete pre-release repositories are unsupported and
fail closed; there is no registration or migration path. Candidate backup,
verification, bootstrap probing, and restore runners use the v2 locator.

Phase 5 introduces distinct read-only `repository-restore-resolve` and
`repository-restore-validate` stages around the Restore Job. They use strict
structured helper requests/results, exact UID-bound reconstruction, and shared
runner capacity. Resolve converts `latest` or a typed hexadecimal selector into
one full ID and a canonical source-PVC restore request before a target-mounted
Restore Job is created; validate repeats that proof before success projection.
The restore runner receives only that full ID and never resolves raw Restic
`latest` or a prefix itself.

Phase 5 remains in progress. The helper schemas, exact-ID runner cutover,
canonical request publication, target-use checks, post-restore validation,
failure preservation, and successful restore projection are implemented. The
complete normal/restore-only repository-and-target classification, durable
later revalidation of a non-HEAD successful-restore baseline, and default
integrated recovery scenarios remain open acceptance work. Until those close,
this is not a complete cluster-loss recovery implementation.

### Retention remediation boundary

The current retention request is version 2 and carries the maintenance ID,
attempt, start time, exact Restic repository ID, exact HEAD generation/commit/
hash/snapshot proof, resolved daily/weekly policy, and the canonical SHA-256 of
the failed prior result required for attempt 2. Job creation and discovery use
the same canonical bytes, so changed policy, identity, attempt, proof, image,
command, mount, or credentials rejects reattachment.

The repository package stores an append-only ledger under
`metadata/maintenance/retention/<maintenance-id>/`. Intent validation requires
sorted full considered/kept/removed IDs, an exact disjoint union, complete typed
source identity, and HEAD in keep but not remove. Results are immutable
`succeeded`/`failed` records bound to the canonical intent hash. The helper
classifies absent, intent-only, terminal-succeeded, terminal-failed, and
contradictory states; attempt 2 requires an exact failed attempt-1 result. Fault
injection covers the boundaries before/after intent and result publication and
canonical readback, plus before/after exact forget and prune. Production
retention runs no policy flags after authorization and skips only an empty
forget while still running prune.

### Pipeline Vocabulary

The metadata and state packages use exact typed values:

- Operations: `backup`, `restore`, `bootstrap-restore`, `bootstrap-probe`, and `retention-maintenance`.
- Stages: `snapshot`, `clone`, `backup`, `verify-restore`, `verify`, `restore`,
  `bootstrap-probe`, `repository-inspect`, `repository-initialize`,
  `repository-commit`, `repository-restore-resolve`,
  `repository-restore-validate`, `retention`, `nfs`, and `credentials`.
- Runner observations: `terminal-succeeded`, `terminal-failed`, `still-active`, and `observation-failed`.

Verification stages belong to a `backup` operation. A matching durable finalization record closes remaining resources into `cleanup-only`; that state can delete validated evidence but cannot create another runner.

Pipeline reconstruction validates the complete observed resource graph before
constructing the concrete state directly. Orchestration advances its local
state only after the corresponding Kubernetes mutation succeeds; a restart
always reconstructs the authoritative phase from durable resources and source
PVC metadata.

The pipeline package has one concrete `State` value rather than parallel
phase-specific state types. Its private fields carry the phase, outcome,
identity, finalization status, reasons, and one `Artifacts` value containing
exact resource and Restic result identities. Accessors return copied views,
and validated reconstruction constructors are the only path from observed
Kubernetes resources to authoritative state. In-process transition methods
return an updated value after a successful Kubernetes mutation; they do not
replace durable reconstruction on restart.

Runner creation and resumption share one stage contract in `internal/restic`.
For each supported stage, that contract defines the container and script,
command, restart and retry policy, PVC roles and mounts, read-only settings,
credential reference, and selector/result requirements. Typed Job builders
render from it, while discovery validates an existing Job against the same
contract before reattachment. Repository-state discovery additionally
requires the exact immutable image, canonical request annotation/environment,
fixed command and mount, Job-name input, Job-controller UID downward-API
field, and credential reference. Data-path discovery does not compare an
existing runner's image with the newly configured image during resumption; the
candidate script, v2 locator, typed identity inputs, and exact selector remain
the immutable stage contract.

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

### Run and prerequisite ordering

A normal run lists its namespace scope, inventories active runners, discovers
enabled PVCs, and reconstructs actionable pipeline work before reconciling
runner prerequisites. Only namespaces containing work that can still create a
runner cause the source password to be read or namespace credentials and NFS
storage to be ensured. Idle scopes, cleanup-only pipelines, needs-attention
states, and restore-only filtered backup work do not reconcile those
prerequisites. Scheduling begins only after prerequisite reconciliation for
the actionable namespace set succeeds.

---

## 3. Deployment Manifests (Jsonnet)

Manifest creation is handled declaratively using Jsonnet. The library in [jsonnet/backup.libsonnet](../jsonnet/backup.libsonnet) exposes a function `backupOrchestrator` which accepts a single configuration object (containing fields such as `namespace`, `targetNamespace`, `snapshotClass`, etc., merged with default values) and generates:
- The **ServiceAccount** and associated **ClusterRole** / **ClusterRoleBinding** detailing least-privilege API permissions required (PVCs, Secrets, Pod logs, Jobs, VolumeSnapshots).
- The **CronJob** resource that executes the orchestrator container on the specified schedule, feeding in the customized flags and tracking execution runs via the Downward API `JOB_NAME` environment variable.

The CronJob keeps `spec.concurrencyPolicy: Forbid` so scheduled orchestrator runs do not overlap. Within a run, active-runner inventory precedes PVC selection and restore-only filtering. The scheduler counts every active data-path and repository-state Job, including work for a disabled or missing source PVC. Existing Jobs are observed rather than terminated if they already exceed a reduced limit, and no new runner starts until capacity is available. A Pending timeout or failed API observation is non-terminal: capacity remains reserved and queued dispatch stops for that run.

### Stable NFS Infrastructure

For every target namespace, normal execution ensures or validates a managed static NFS PV/PVC pair and reuses it across runs. These resources are not ephemeral pipeline artifacts and are not deleted at the end of a normal run. Reconciliation preflights both names before creating either missing resource or repairing a stale binding UID. A resource is reusable only when its ownership metadata and relevant immutable configuration match; same-named unmanaged or incompatible resources cause an actionable error and remain untouched. A stale claim UID is cleared only on a proven-compatible managed PV after the paired PVC has also passed validation. Removal happens only through `--cleanup-managed-resources`. NFS deletion requires enough server, share/subpath, and CSI-driver configuration to render and validate the expected immutable pair; otherwise the pair is preserved and the command reports the missing validation inputs. Ownership, resource-read, Pod-list, or active-mount uncertainty also fails closed.

NFS compatibility uses explicit normalized comparisons rather than whole Kubernetes specs. PV validation covers the supported CSI or test `hostPath` source, storage class, access modes, storage capacity, filesystem-defaulted volume mode, reclaim policy, and claim namespace/name. PVC validation covers storage class, access modes, requested storage, filesystem-defaulted volume mode, and exact PV name. API-owned claim UID/resource-version fields and unrelated/defaulted fields outside that contract do not prevent reuse; ownership and pair-label checks remain separate and mandatory.

### Reconstruction and Job/Pod Identity

Discovery returns typed, workflow-relevant descriptions instead of exposing raw Kubernetes objects to orchestration. Reconstruction validates VolumeSnapshot sources, PVC data sources, stage-specific mounts, exact snapshot-selector environment values, embedded script contracts, and owned credential `SecretKeyRef` relationships. It does not compare mutable defaults such as the current runner image when reattaching compatible work from an older deployment.

Every runner observation first resolves the exact Job and UID. Pod labels narrow the list, but only the single Pod controlled by that Job UID may supply logs, termination results, or failure details. Cleanup preflights the full Pod list and owner references before mutation and uses UID preconditions for explicit Pod and Job deletion. A list failure, owner mismatch, or multiple plausible controlled Pods leaves the Job and Pods untouched.

Normal pipeline cleanup and explicit managed-resource cleanup both use the
same Kubernetes runner-deletion operation. It preflights Job ownership and the
complete controlled-Pod set before any mutation, deletes the exact Pod and Job
with UID preconditions, and bounds the wait for Pod disappearance with the
caller's context. The orchestration layers add stage-specific ownership and
phase reporting, but do not implement separate deletion semantics.

---

## 4. Restic Repository Operations

### Password Secret
Restic requires an encryption password to access repositories. You must provision an Opaque source `Secret` containing the repository password in the orchestrator namespace prior to deployment. Before creating Jobs, the orchestrator ensures an owned `backup-restic-credentials` Secret in every target namespace and updates its `password` key when the source value changes. A same-named unmanaged Secret or an incompatible immutable managed Secret is left untouched and fails the run. Runner Jobs populate `RESTIC_PASSWORD` with `SecretKeyRef`, so the password is absent from the Job specification. Normal workflow cleanup retains the target Secret; only `--cleanup-managed-resources` may delete it after ownership validation, and it never deletes the source Secret.

### Combined runner image upgrades

There is no Restic-only default. Every deployment that can create Jobs must
provide the project-owned combined image through `resticImage`/
`--restic-image`; the same exact value is passed to data and repository-state
runners. The image built by `Dockerfile` contains both
`/usr/local/bin/backup-orchestrator` and Restic 0.18.1. It must use an immutable
semantic-version tag or digest. The sole `:local` exception is
`homelab/backup-orchestrator:local` in the minikube development harness.

To upgrade, review the bundled Restic release's compatibility, publish a new
combined image, set its immutable tag or digest in the environment, render and
review the manifests, and run the Go checks plus minikube E2E suite. Floating
tags such as `latest` are rejected before Kubernetes clients are created.

### Automatic Initialization
Before creating a snapshot or candidate Job, a read-only repository-inspection
Job classifies the exact v2 locator. A truly absent v2 repository is initialized
only by a repository-initialize Job using the create-only initialization-intent
protocol. Candidate Jobs refuse to initialize repositories themselves.

### Periodic Restore Verification
When `RESTORE_VERIFICATION_INTERVAL` is configured and a PVC's `backup.restic.io/last-restore-validation-timestamp` annotation is missing or older than the configured interval, the orchestrator extends the normal backup flow:
1. Keep the snapshot and clone PVC alive after the backup job succeeds.
2. Create a second temporary PVC with the same shape as the source PVC.
3. Capture the exact Restic snapshot ID from the backup result, then launch a verification Job that restores that ID into the temporary PVC and runs `diff -qr` against the snapshot clone.
4. After comparison succeeds, create a repository-commit Job whose canonical
   request names the candidate, verification facts, and exact prior HEAD.
5. After the helper atomically advances and reads back HEAD, persist the same
   scope, pipeline, commit, snapshot, acceptance mode, identity version, and
   verification status on the source PVC.
6. Only after durable finalization succeeds, delete repository-state and data
   Jobs, the clone and verification PVCs, and the VolumeSnapshot.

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

During the in-progress exact-HEAD recovery phase, a committed v2 repository
with no exactly matching source-PVC accepted history or successful-restore
baseline starts the bootstrap safety path instead of a candidate backup. The
current boundary is:
1. A bootstrap outcome is never a successful backup; bootstrap restore and
   normal backup remain distinct operations with distinct durable outcomes.
2. Normal mode permits a candidate only when the committed repository proof
   matches either the complete accepted-backup projection or a successful
   restore baseline. A recreated PVC with no durable finalization enters the
   bootstrap probe path. Contradictory existing durable history records
   `NeedsAttention`, preserves prior `last-backup-*` fields and evidence, and
   creates no data-path or commit resource.
3. In `--restore-only` mode, an untriggered state-less PVC still runs a
   `bootstrap-probe` Job against the live target. This probe consumes
   capacity but never initializes or backs up a repository:
   - Missing repository: record `RepositoryMissing`, clean the probe, and skip without backup success.
   - Existing repository and empty PVC: record bootstrap eligibility, clean the probe, and start a new `bootstrap-restore` pipeline.
   - Existing repository and non-empty PVC: record `SafetyLockRejected`, clean the probe, and start no Restore Job.
   - Probe failure: durably record failure and do not restore.
4. A validated explicit restore trigger is intentional and starts a `restore` operation directly in either normal or restore-only mode.

The restore runner no longer resolves `latest` or a hexadecimal prefix inside
its shell process. A source-PVC canonical restore request contains the exact
full snapshot and repository/HEAD proof; Restore Job creation rechecks
exclusive target use, bootstrap execution rechecks emptiness, post-restore
validation repeats the repository proof, and failed or possibly partial
evidence is preserved until explicit cleanup and a fresh request ID authorize
another attempt. The remaining classification and integrated-test gaps above
still prevent Phase 5 from being marked complete.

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
   - `RESTIC_REPOSITORY` pointing to the exact v2 Restic repository path (for example, `/mnt/restic-nfs/restic-k8s-backup/v2/<repository-scope>/<namespace>/<pvc>/repository`).
   - `RESTIC_PASSWORD` sourced from the namespace-local `backup-restic-credentials` Secret (or another explicitly provisioned Secret for a fully manual workflow).
   - A full 64-character snapshot ID obtained by validating
     `metadata/repository.json`, `metadata/HEAD.json`, its named canonical
     commit and hash, the Restic repository ID, and the snapshot's typed source
     tags. Do not substitute raw Restic `latest`.
   - A shell command that runs `restic restore <full-snapshot-id>:/data --target /target` to restore the backed-up `/data` subtree directly onto the PVC root.
3. **Verify and Update Apps**:
   - Check the Job logs to verify restic completed successfully.
   - Delete the temporary Restore Job.
   - Configure application workloads to mount the newly restored PVC.

This fallback bypasses orchestrator finalization and must not be treated as a
durable source baseline. The declarative Phase 5 path is required before a
subsequent automatic backup can rely on restore proof.
