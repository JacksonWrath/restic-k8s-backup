# Go Orchestrator Refactoring Plan

## Purpose

This is the durable implementation plan for reorganizing the Go orchestrator,
removing duplication, and correcting the lifecycle ambiguities found during the
July 2026 structure review.

Future work should be requested by phase, for example:

> Implement Phase 2 from `docs/REFACTOR_PLAN.md`. Stay within that phase, run
> its verification, and update the plan status when complete.

The plan deliberately separates structural work into small increments so each
change can be reviewed and functionality can be maintained. Broad test coverage
work is not part of this plan; only focused change detectors are expected in
each phase.

The July 25, 2026 implementation audit and its dependency-ordered follow-up
work are recorded in [REFACTOR_REMEDIATION_PLAN.md](REFACTOR_REMEDIATION_PLAN.md).
Reopened phase statuses below remain pending until the corresponding
remediation tasks satisfy their acceptance criteria.

## Status

| Phase | Description | Status |
|---|---|---|
| 0 | Record and maintain the behavioral contract | Complete |
| 1 | Extract configuration and process wiring | Complete |
| 2 | Centralize metadata, identity, time, and runner protocols | Complete |
| 3 | Deduplicate resource and Job builders | Complete |
| 4 | Introduce the Kubernetes facade | Complete |
| 5 | Replace resource guessing with explicit state reconstruction | Complete |
| 6 | Separate workflows and transactional finalization | Complete |
| 7 | Replace the concurrency scheduler | Complete |
| 8 | Make NFS infrastructure behavior explicit | Complete |
| 9 | Credential and operational hardening | Complete |

Allowed status values are `Pending`, `In progress`, `Blocked`, and `Complete`.
An agent should change a phase to `In progress` only while implementing it and
to `Complete` only after its acceptance criteria are satisfied. If work stops
partway through, record the remaining work beneath that phase rather than
claiming completion.

## Architectural direction

The existing product shape is appropriate and should remain:

- A scheduled, finite command-line application run by a Kubernetes CronJob.
- Kubernetes resources and metadata as the durable source of pipeline state.
- Independent per-PVC pipelines.
- Snapshot-and-clone backup semantics.
- Resumption by inspecting existing Kubernetes resources.
- A bounded number of active Restic workloads.
- Cleanup only after results have been durably recorded.

The current maintainability problem is not the CronJob design. It is that
configuration, scheduling, workflow state, Kubernetes operations, Restic
protocols, and cleanup are coupled through one mutable `Orchestrator` type in a
single `main` package.

## Behavioral invariants

These rules are the intended behavior. Refactors must preserve them, and known
implementation mismatches should be corrected only in the phase that owns the
relevant behavior.

### Pipeline and state

1. There is at most one unambiguous active pipeline for a source PVC.
2. A restart reconstructs work from Kubernetes resources and durable metadata;
   it does not depend on process memory or local files.
3. Related snapshot, clone, and Job resources must share an explicit pipeline
   identity. A source PVC name alone is not enough to prove that resources
   belong together.
4. Conflicting or incomplete resource groups produce an explicit
   `NeedsAttention` outcome. Do not silently select the newest resource.
5. A successfully completed runner result remains discoverable until source
   PVC finalization succeeds.

### Backup and verification

1. A backup reads from the clone of the point-in-time VolumeSnapshot, never
   directly from the live source PVC.
2. Successful backup means Restic created a snapshot and the exact Restic
   snapshot ID was captured.
3. When verification is due, verification restores that exact Restic snapshot,
   not whichever snapshot happens to be `latest` later.
4. Successful verification means the restored data matches the same clone that
   was backed up.
5. A no-op or restore-only probe is never recorded as a successful backup.

### Restore

1. Explicit restore, bootstrap/auto-restore, and normal backup are separate
   operations with separate outcomes.
2. A restore selector is validated before it reaches a label, environment
   variable, Restic command, or shell script.
3. The resolved Restic snapshot ID is recorded durably before the restore Job
   is removed.
4. Restore behavior must not be inferred by overloading backup-specific state
   fields.

### Finalization and cleanup

1. Runner outcome is read first, source PVC attempt/success metadata is
   persisted second, and ephemeral resources are cleaned up last.
2. If durable finalization fails, preserve completed evidence so a restart can
   retry finalization without rerunning Restic.
3. Cleanup validates management and pipeline ownership before deletion.
4. Cleanup is ordered and bounded. Intentional post-cancellation cleanup uses a
   bounded context derived with `context.WithoutCancel`, not an unbounded
   `context.Background()` escape.
5. A failed list, ownership check, or active-mount check must fail closed; it
   must not be interpreted as permission to delete.

### Concurrency

1. Every active Restic backup, verification, and restore Job consumes one
   concurrency slot, including Jobs discovered during restart.
2. Existing work is reattached and observed rather than terminated merely
   because the configured limit was reduced.
3. No new runner starts while the number of active runners is at or above the
   configured limit.
4. `CronJob.spec.concurrencyPolicy: Forbid` remains in place. It prevents
   overlapping scheduled orchestrator Jobs; the in-process scheduler controls
   per-PVC runner concurrency.

### NFS infrastructure

1. Per-namespace NFS PV/PVC resources are stable managed infrastructure, not
   per-run ephemeral resources.
2. Normal runs ensure and validate them but do not delete them at the end.
3. They are removed only by explicit managed-resource cleanup.
4. Same-named unmanaged resources or managed resources with incompatible
   immutable configuration cause a clear error. They are never adopted or
   modified implicitly.

## Target package structure

The end-state is expected to resemble:

```text
cmd/backup-orchestrator/
  main.go                  # process wiring and exit code only

internal/config/
  config.go                # flags/env loading, defaults, validation

internal/orchestrator/
  service.go               # top-level run
  scheduler.go             # concurrency and work dispatch
  backup.go                # backup/verification workflow
  restore.go               # explicit/bootstrap restore workflow
  state.go                 # domain state and transitions
  model.go                 # target, resources, outcomes

internal/kube/
  client.go                # concrete Kubernetes facade
  discovery.go
  snapshots.go
  volumes.go
  jobs.go
  metadata.go
  cleanup.go

internal/restic/
  protocol.go              # exit codes and structured result
  job.go                   # stage-aware Job builder
  repository.go
  scripts/
    backup.sh
    verify.sh
    restore.sh
```

This is a direction rather than a demand to create every file immediately.
Packages and files should appear when their owning phase extracts a real
boundary. Do not create empty scaffolding or move the existing god object
unchanged into `internal/orchestrator`.

Keep the dynamic/unstructured VolumeSnapshot implementation unless a future
requirement justifies another dependency. Confine it to `internal/kube` so the
rest of the application does not manipulate unstructured objects.

## Review findings that motivate the work

### State ambiguity

`PipelineState` is a mutable bag of optional resource names. `BackupJobName`
also stores restore jobs, and `SnapshotName` can mean either a Kubernetes
VolumeSnapshot or a Restic snapshot selector. Invalid field combinations are
representable, so workflow meaning must be inferred from a separate state
string.

State discovery separately lists restore Jobs, verification Jobs, verification
PVCs, backup Jobs, clones, and snapshots. Each branch repeats filtering,
deletion checks, sorting, and newest-resource selection. It does not validate
that the selected resources belong to the same pipeline attempt.

The one-hour runner Job TTL can also remove completed evidence before the
orchestrator records the result, causing reconstruction to fall back to an
earlier stage.

### Concurrency mismatch

Discovered active Jobs are reconciled outside the current semaphore. Queued
pipelines then receive all configured slots independently. Active work therefore
does not consume capacity even though the design documentation says it does.

### NFS lifecycle and ownership

Normal execution creates or reuses per-namespace NFS resources but never calls
the normal NFS cleanup helper. Documentation describes those resources as
temporary, so behavior and documentation disagree.

Existing same-named PVs and PVCs are accepted without complete ownership and
immutable-configuration validation. The current code may reset a PV claim
reference based on its name and expected claim name rather than a proven
management identity.

### Workflow coupling

Restore-only behavior is implemented by creating a backup Job and changing its
shell behavior through environment variables. When no repository exists, that
Job can exit successfully without performing a backup, after which the Go
workflow can record backup success.

Verification restores `latest` instead of the exact snapshot created by the
current pipeline. This works only while repository ordering remains unchanged.

### Repeated implementations

The three runner Job constructors repeat metadata, labels, Job policy, Pod
policy, container setup, Restic environment, NFS mounts, creation, and
AlreadyExists handling.

Other repeated areas include:

- Clone and verification PVC construction.
- State resource selection.
- Pod selection and sorting.
- PVC annotation merge patches.
- Job deletion and delete-and-wait cleanup.
- Active and queued reconciliation worker bodies.

### Go/shell protocol

Scripts are assembled line by line and communicate through exit codes and log
text. Restore selectors are interpolated into shell source and also used as
label values without a reliable, shared validation boundary. The attempted
restore label truncation is currently unused.

### Finalization

Some source PVC patch failures are logged as warnings while cleanup continues.
That removes completed evidence without a durable success marker and can cause
the same backup to be run again.

## Incremental phases

### Phase 0: Record and maintain the behavioral contract

The initial version of this document completes the recording portion of Phase
0. Before marking the phase complete, reconcile `README.md`, `docs/DESIGN.md`,
and `docs/IMPLEMENTATION.md` with the invariants here, especially NFS lifecycle
and concurrency semantics.

Deliverables:

- Behavioral invariants are documented and approved.
- Existing design documentation stops promising behavior that conflicts with
  the approved invariants.
- Any changed decision is added to the decision log below.

Acceptance criteria:

- A new agent can identify success, ownership, resumption, cleanup, and
  concurrency rules without reading the implementation.
- No production Go behavior changes in this phase.

### Phase 1: Extract configuration and process wiring

Move flag and environment parsing into `internal/config`.

Expected shape:

```go
func Load(args []string, lookupEnv func(string) (string, bool)) (Config, error)
func (Config) Validate() error
```

Requirements:

- Keep `os.Exit` in `main` only.
- Normalize Go initialism naming such as `NFS`.
- Validate retention values, concurrency, durations, selectors, and
  mode-specific required settings.
- Preserve current public flag and environment names unless a compatibility
  migration is explicitly approved.
- Do not load the Restic password during a dry run when no Job will be created.
- Isolate test-only fault injection from normal configuration as clearly as
  practical without disrupting the existing E2E scenario.

Acceptance criteria:

- `main.go` performs wiring, signal setup, execution, logging, and exit status.
- Configuration can be loaded without mutating global flags or exiting the
  process.
- Existing deployment arguments remain compatible.

### Phase 2: Centralize metadata, identity, time, and runner protocols

Introduce typed stages, operations, outcomes, resource identities, a metadata
builder, and an injectable clock/ID source.

Requirements:

- Use a safe source/pipeline identity in labels. Store full human-readable
  values in annotations where label constraints are unsuitable.
- Do not use second-resolution time as the sole uniqueness mechanism.
- Define named exit codes and structured runner result types in one location.
- Remove unused constants and state fields only after verifying they are not a
  compatibility surface.

Acceptance criteria:

- All managed ephemeral resources receive consistent ownership, source,
  operation, stage, and pipeline metadata.
- Arbitrary annotations cannot become invalid labels.
- Resource naming is deterministic enough to inspect and unique enough to
  avoid same-second collisions.

### Phase 3: Deduplicate resource and Job builders

Extract pure builders for VolumeSnapshots, derived PVCs, runner Jobs, common
Restic environment, common NFS volumes, and source PVC patches.

Requirements:

- Use a typed, stage-aware runner specification.
- Each workflow supplies only stage-specific script/protocol, mounts,
  environment, and result expectations.
- Move shell into static embedded scripts.
- Pass dynamic values through validated environment variables.
- Do not replace concrete duplication with callback soup, reflection, or
  `map[string]any` configuration.

Acceptance criteria:

- The common Job/Pod policy exists in one builder.
- Clone and verification PVCs share one derived-PVC builder with explicit
  differences.
- No user-controlled value is interpolated into generated shell source.
- Rendered Kubernetes resource behavior remains compatible except for approved
  validation and safety fixes.

### Phase 4: Introduce the Kubernetes facade

Move Kubernetes API interaction behind a concrete `internal/kube.Client`.

Responsibilities include:

- Discovery and resource inspection.
- Create-or-validate operations.
- Waiting for snapshots, PVCs, Jobs, and deletion.
- Consistent pod selection.
- Typed Job results and failure details.
- Ordered, ownership-aware cleanup.

Requirements:

- `AlreadyExists` is successful only after ownership and relevant spec
  validation.
- List and ownership errors fail closed.
- Do not create interfaces mirroring every client-go method.
- Add narrow consumer-owned interfaces only when an orchestrator boundary
  demonstrably needs one.

Acceptance criteria:

- Orchestration files do not contain raw client-go CRUD sequences.
- Dynamic VolumeSnapshot operations are confined to `internal/kube`.
- All delete paths apply the same ownership and error rules.

### Phase 5: Replace resource guessing with explicit state reconstruction

Replace the optional-field state bag and newest-resource selection with typed
operations, phases, resource groups, and outcomes.

Requirements:

- Group managed resources by source identity and pipeline identity.
- Validate relationships between the snapshot, clone, Jobs, and verification
  PVC.
- Represent conflicts explicitly as `NeedsAttention`.
- Preserve completed Job evidence until durable finalization.
- Provide a backward-compatible discovery path for resources created before
  the new pipeline identity, or document and implement an explicit migration
  boundary.

Acceptance criteria:

- Invalid state combinations cannot be constructed accidentally.
- Multiple candidate pipelines are never resolved solely by creation time.
- Restart from each valid phase has one explicit next transition.

### Phase 6: Separate workflows and transactional finalization

Implement separate backup, verification, explicit restore, and bootstrap
restore workflows.

Requirements:

- Capture the exact Restic snapshot ID created by backup.
- Verify that exact ID.
- Distinguish no-op, successful backup, successful restore, and failed attempt.
- Persist attempt and success metadata before cleanup.
- Preserve completed evidence when finalization fails.
- Stop overloading backup-specific fields for restore state.
- Give failed verification an explicit, documented recovery path.

Acceptance criteria:

- Restore-only with no repository cannot stamp backup success.
- A successful verified backup proves restoration of the snapshot produced by
  that pipeline.
- A PVC patch failure can be retried without rerunning Restic.

### Phase 7: Replace the concurrency scheduler

Create one scheduler for discovered active work and queued work.

Requirements:

- Count active backup, verification, and restore runners.
- Reattach to existing work without terminating it when the limit is lower.
- Start new runners only when capacity is available.
- Use one result path for statistics and joined errors.
- Report queued cancellation rather than silently omitting it.

Acceptance criteria:

- Total active runners never increases above the configured limit due to this
  orchestrator.
- If discovered active runners already exceed the limit, no additional runner
  starts until active count falls below the limit.

### Phase 8: Make NFS infrastructure behavior explicit

Implement stable, validated per-namespace NFS infrastructure.

Requirements:

- Ensure or validate the managed PV/PVC on normal runs.
- Reject unmanaged name collisions.
- Reject incompatible managed configuration with actionable errors.
- Never delete when pod listing or active-mount inspection failed.
- Delete NFS infrastructure only through explicit managed cleanup.
- Update documentation and cleanup command descriptions accordingly.

Acceptance criteria:

- Normal successful runs retain the NFS PV/PVC.
- Reruns validate and reuse compatible managed resources.
- Unmanaged or incompatible resources are untouched.

### Phase 9: Credential and operational hardening

Address security and deployment drift after the structural boundaries are in
place.

Preferred credential design:

- Create or update an owned Secret in each target namespace.
- Reference it from runner Jobs with `SecretKeyRef` instead of embedding the
  password in the Job spec.
- Validate ownership and clean these Secrets only through explicit managed
  cleanup.

Also:

- Pin the default Restic image to a tested version instead of `latest`.
- Document the upgrade process for that pin.
- Revisit runner TTL only after results and finalization are durable.

If the credential design is intentionally rejected for the homelab threat
model, record that decision explicitly rather than leaving the exposure
accidental.

Acceptance criteria:

- Restic passwords are not present as literal values in runner Job specs, or an
  explicit approved decision documents why they remain there.
- Default runner behavior is not changed by an upstream `latest` image without
  a repository change.

## Designs to avoid

Do not implement this plan using:

- A big-bang rewrite.
- A renamed or relocated god object with the same responsibilities.
- A long-running controller, controller-runtime conversion, or new CRD.
- A generic workflow engine.
- One interface per Kubernetes kind or client-go method.
- Untyped resource repositories based on `any`, reflection, or arbitrary maps.
- Creation time or "newest wins" as conflict resolution.
- `latest` when an exact Restic snapshot ID is available.
- Logs as the only machine-readable Job result channel.
- Shell interpolation of annotations or other user-controlled data.
- Blind success on `AlreadyExists`.
- Mutation or deletion based only on a matching resource name.
- Deletion after a failed list, ownership, or active-mount check.
- Cleanup before durable finalization.
- Unbounded `context.Background()` cleanup.
- A broad test-coverage campaign folded into a refactoring phase.

## Verification policy

Each phase should add only the focused change detectors needed for the behavior
it moves or corrects. This is not the separate test-coverage improvement pass.

Minimum local checks:

```sh
go test ./...
go vet ./...
```

When a phase changes rendered resource specifications or end-to-end workflow
behavior, run the relevant minikube smoke scenario if the environment is
available. If it is unavailable, report that clearly; do not claim E2E
verification.

## Decision log

### 2026-07-26: Refactor remediation and integrated verification are complete

All tasks in `REFACTOR_REMEDIATION_PLAN.md` are complete, closing the audited
acceptance-criteria gaps in original Phases 0, 1, and 4 through 8. The public
documentation now matches the implemented restore layout and exact-ID
protocol, restore-only bootstrap probe, immutable reconstruction,
cleanup-only finalization, UID-bound Job/Pod handling, complete active-runner
accounting, non-terminal capacity preservation, configuration-aware NFS
cleanup, and bounded explicit cleanup behavior. The final closeout passed `go
test ./...`, `go vet ./...`, `go test -race ./...`, shell syntax validation,
Tanka rendering and inspection, and the full minikube smoke suite. The smoke
suite also proved that a durably recorded backup ID remains discoverable and
that failed verification preserves both runner Jobs and all supporting volume
evidence.

### 2026-07-26: Explicit managed cleanup uses a single bounded phase plan

Explicit managed-resource cleanup now has a configurable positive overall
deadline, defaulting to 10 minutes. It inventories and preflights the cleanup
scope before mutation, deletes resources in dependency phases, joins
independent errors within a phase, and does not advance to later dependent
phases after uncertainty or timeout. Runner Pods are removed and observed
before their Jobs so stuck termination preserves durable Job evidence. The
command honors cancellation without an unbounded background escape and never
uses timeout as permission for force deletion.

### 2026-07-26: Explicit NFS cleanup requires the expected configuration

Managed NFS cleanup now derives the expected immutable PV/PVC pair from the
same typed builder and NFS configuration used by normal reconciliation. Both
members must match ownership, relationship metadata, binding, storage, volume
source, driver, server, and share expectations before either is mutated.
Compatible legacy pairs without pair labels remain eligible when their
immutable specifications prove the relationship. When cleanup configuration
is insufficient, independently validated pipeline resources may still be
cleaned, but the NFS pair is preserved and the command returns an actionable
error.

### 2026-07-26: Scheduler capacity requires a terminal runner observation

Phase 7 remediation is complete. Active runner inventory now precedes PVC
selection, and runner waits distinguish terminal success, terminal failure,
still-active Pending timeouts, and observation failures. Only a confirmed
terminal state can release a runner's capacity after reconciliation and durable
finalization; a non-terminal observation exit stops remaining queued dispatch
for that orchestrator run while preserving the Kubernetes Job and its evidence.
The focused scheduler tests, race detector, and minikube Pending-runner scenario
passed.

### 2026-07-25: Reopen audited gaps through the remediation plan

The July 25 implementation audit found unresolved acceptance-criteria gaps in
Phases 0, 1, and 4 through 8, so those phases are reopened as `Pending`.
[REFACTOR_REMEDIATION_PLAN.md](REFACTOR_REMEDIATION_PLAN.md) is the durable,
dependency-ordered implementation handoff for closing those gaps. Phases 2, 3,
and 9 remain complete based on the same audit.

### 2026-07-21: Keep the finite CronJob architecture

The orchestrator remains a single-shot CLI invoked by a CronJob. Its scale and
purpose do not justify a controller-runtime operator or CRD.

### 2026-07-21: Kubernetes remains the state store

Pipeline recovery continues to use owned Kubernetes resources and source PVC
metadata. No database or local state file will be introduced.

### 2026-07-21: NFS resources are stable managed infrastructure

Per-namespace NFS PV/PVC resources are retained across normal runs and removed
only through explicit managed cleanup. This avoids per-run PV finalizer and
rebinding races.

### 2026-07-21: Active Restic runners share one concurrency budget

Backup, verification, and restore Jobs all consume the same configured runner
capacity, including Jobs discovered after restart. Existing Jobs are reattached
when the configured limit is reduced, but no new runner starts until capacity
is available.

### 2026-07-21: Durable, identity-based results precede cleanup

Backup and restore results include the exact Restic snapshot identity. Runner
outcomes are durably recorded on the source PVC before their supporting
ephemeral resources are deleted; failed finalization preserves that evidence
for retry.

### 2026-07-21: Test coverage is a separate pass

Refactoring phases include narrow behavior-preservation checks only. Broad unit
and integration coverage improvements will be planned separately.

### 2026-07-22: Pipeline identity is explicit and label-safe

New ephemeral resources share a typed operation, stage, and pipeline identity.
Full human-readable source and relationship values are stored in annotations;
label values are validated and deterministically shortened when necessary.
Pipeline IDs combine injectable time with a random component, and resource
names derive from that identity so same-second pipelines cannot collide. Restic
runner exit codes and structured outcomes are defined in one protocol package.

### 2026-07-22: Resource construction uses typed builders and embedded scripts

VolumeSnapshots, derived PVCs, source PVC annotation patches, and Restic runner
Jobs are rendered by pure typed builders. Runner stages declare their expected
result protocol, while shared Job/Pod policy, Restic environment, and NFS volume
construction remain centralized. Backup, verification, and restore shell logic
is embedded from static scripts; validated dynamic values reach those scripts
only through environment variables.

### 2026-07-22: Kubernetes access uses one concrete facade

The orchestrator now consumes a concrete `internal/kube.Client` for discovery,
create-or-validate operations, waits, typed Job status and failure inspection,
pod selection and logs, source PVC patches, and cleanup. The facade owns both
typed client-go access and dynamic VolumeSnapshot access. Existing resources
are reused only after management identity and relevant specification checks;
all deletion paths validate ownership, and failed discovery checks prevent the
associated cleanup.

### 2026-07-25: State reconstruction is identity-bound and legacy adoption stops

Pipeline state is now an opaque set of typed phases, outcomes, and validated
resource relationships. Discovery groups every owned artifact for a source PVC
by pipeline identity and reports multiple, incomplete, or conflicting groups as
`NeedsAttention`; creation time is not a selection mechanism. Resources created
before pipeline IDs were introduced form an explicit migration boundary: they
must be removed through explicit managed-resource cleanup and are never adopted
by name or inferred recency.

### 2026-07-25: Runner results and workflow finalization are transactional

Backup, verification, explicit restore, and bootstrap restore now have distinct
typed operations and durable outcomes. Successful runners write a versioned
JSON result to the Kubernetes container termination message, including the
exact Restic snapshot ID; logs are informational rather than the result
channel. Verification resources persist and restore that exact ID. Every
completed attempt is patched onto the source PVC before cleanup, and restore
success never stamps backup success. Failed verification preserves the full
pipeline evidence group until explicit managed-resource cleanup, after which a
normal run starts a fresh pipeline.

### 2026-07-25: Reconstructed and queued runners share one scheduler

The scheduler reattaches every reconstructed active backup, verification, and
restore runner, even when those runners already exceed a reduced concurrency
limit. Their observations consume the same capacity budget reserved before a
queued pipeline may reconcile and create another runner. Capacity is released
only when that pipeline's reconciliation returns, so transitions to a follow-up
verification or bootstrap-restore runner remain within the same slot. Queued
PVCs left undispatched by cancellation produce explicit failed results and are
included in the run summary and joined error.

### 2026-07-25: NFS infrastructure reconciliation preflights the full pair

Stable per-namespace NFS PV/PVC resources are rendered by one typed builder and
carry explicit pair metadata. Reconciliation reads and validates both names and
their immutable configuration before creating a missing resource or clearing a
stale claim UID; unmanaged and incompatible collisions remain untouched.
Explicit managed-resource cleanup prevalidates ownership of both resources and
preserves the pair when resource reads or Pod listing fail, or while any
non-terminal Pod may still mount the claim. Normal workflow cleanup never
removes this infrastructure.

### 2026-07-25: Runner credentials are namespace-local owned infrastructure

The operator-provisioned password Secret remains a read-only source in the
controller namespace. Normal runs create or rotate a separately named, owned
Secret in every target namespace, and runner Jobs reference its password key
through `SecretKeyRef` so literal credentials are absent from Job specs.
Same-named unmanaged and incompatible immutable Secrets are never adopted or
rewritten. Target copies persist through normal workflow cleanup and are
removed only by explicit managed-resource cleanup after ownership validation.
The default runner image is pinned to `restic/restic:0.18.1`; future upgrades
require an explicit version change and the documented verification workflow.
Runner Jobs no longer set `ttlSecondsAfterFinished`: ownership-aware workflow
cleanup removes them after durable finalization, so Kubernetes cannot expire
the only completed evidence while finalization still needs to be retried.
