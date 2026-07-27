# Refactor Plan Remediation Handoff

## Purpose

This document converts the July 25, 2026 audit of `docs/REFACTOR_PLAN.md`
and the current implementation into small, dependency-ordered remediation
tasks suitable for separate AI threads.

The original refactor established useful package boundaries, typed pipeline
state, a Kubernetes facade, durable runner results, a shared scheduler, stable
NFS infrastructure, and namespace-local credentials. The audit nevertheless
found correctness and lifecycle gaps that mean several phases in the original
plan cannot yet be treated as complete.

This is a remediation plan, not permission for a big-bang rewrite. Every task
below must preserve the product shape and behavioral invariants in
`docs/REFACTOR_PLAN.md`.

## How to use this plan

Give a new AI thread exactly one task by identifier. A suitable handoff is:

> Implement Task R3 from `docs/REFACTOR_REMEDIATION_PLAN.md`. Read
> `docs/REFACTOR_PLAN.md` and this remediation plan in full first. Stay within
> R3, preserve all behavioral invariants, run the required verification, and
> update the remediation status and decision log when complete.

For every implementation task:

1. Read `AGENTS.md`, `docs/REFACTOR_PLAN.md`, and this file in full.
2. Confirm that all prerequisite remediation tasks are complete.
3. Implement only the named task.
4. Add focused change detectors for the behavior being corrected.
5. Run `go test ./...` and `go vet ./...` at minimum.
6. Run the relevant minikube smoke scenario when Kubernetes specifications or
   end-to-end behavior change and the environment is available and authorized.
7. Update the status table and remediation decision log in this file.
8. Update the original plan only when its phase status or an approved design
   decision changes.

Do not combine unrelated tasks merely because they touch the same file.

## Non-negotiable constraints

- Keep the finite CronJob-driven CLI architecture.
- Keep Kubernetes resources and source-PVC metadata as durable state.
- Do not add a CRD, database, local state file, long-running controller, or
  generic workflow engine.
- Never adopt, mutate, observe as authoritative, or delete a resource solely
  because its name or a non-unique label matches.
- Validate ownership and relevant immutable configuration before reuse.
- Do not rerun Restic after the same pipeline has been durably finalized.
- Do not start a new runner while active runner capacity is exhausted.
- Keep restore selectors and other dynamic values out of shell source.
- Do not use creation time or newest-wins selection when an owner UID or exact
  resource identity is available.
- Preserve completed evidence until durable finalization succeeds.
- Keep cleanup ordered, fail-closed, ownership-aware, and bounded.
- Keep stable NFS infrastructure out of normal pipeline cleanup.
- Do not broaden a focused remediation into a general test-coverage campaign.

## Status

| Task | Description | Prerequisites | Status |
|---|---|---|---|
| R0 | Reconcile the original plan's status claims | None | Complete |
| R1 | Correct restore layout and preserve the recorded Restic identity | R0 | Complete |
| R2 | Restore the safety lock in restore-only mode | R0, R1 | Complete |
| R3 | Validate immutable specifications during reconstruction | R0 | Complete |
| R4 | Reconstruct durably finalized pipelines as cleanup-only work | R3 | Complete |
| R5 | Make Job/Pod observation and deletion UID-bound and fail-closed | R0 | Complete |
| R6 | Inventory all active runners before scheduling PVC work | R2, R3, R5 | Complete |
| R7 | Preserve capacity after non-terminal runner observation exits | R6 | Complete |
| R8 | Make explicit NFS cleanup configuration-aware | R0 | Complete |
| R9 | Validate per-PVC retention overrides | R0 | Complete |
| R10 | Bound explicit managed-resource cleanup | R5, R8 | Complete |
| R11 | Reconcile documentation and run final integrated verification | R1-R10 | Complete |

Allowed status values are `Pending`, `In progress`, `Blocked`, and `Complete`.
Set a task to `In progress` only while implementing it and to `Complete` only
after all acceptance criteria and required checks pass. If a task stops
partway, record the remaining work under that task rather than claiming
completion.

## Dependency graph

```text
R0 ── R1 ── R2
├──── R3 ── R4
├──── R5
├──── R8
└──── R9

(R2, R3, R5) ── R6 ── R7
(R5, R8) ────── R10
(R1 through R10) ───── R11
```

R1, R3, R5, R8, and R9 can proceed independently after R0. R6 depends on the
restore-only probe from R2, the typed validated discovery work in R3, and the
exact Job/Pod identity work in R5. R11 is the integration and documentation
closeout and must remain last.

## Audit baseline

The July 25 audit found the following original phase assessment:

| Original phase | Audit assessment |
|---|---|
| 0 | Partial: contract documentation overstates some implemented behavior |
| 1 | Partial: configuration extraction is sound, but PVC retention overrides are not fully validated |
| 2 | Meets the principal requirements |
| 3 | Meets the structural requirements |
| 4 | Incomplete: restart adoption and Pod cleanup bypass facade safety rules |
| 5 | Incomplete: reconstruction ignores immutable specs and durable finalization metadata |
| 6 | Incomplete: restore layout, restore-only safety, and snapshot identity are incorrect |
| 7 | Incomplete: active inventory and non-terminal observation can violate capacity |
| 8 | Incomplete: explicit cleanup can delete incompatible NFS resources |
| 9 | Meets the principal credential, image pinning, and Job retention requirements |

Baseline verification at commit `8696357`:

- `go test ./...`: passed.
- `go vet ./...`: passed.
- `go test -race ./...`: passed.
- Tanka rendering: passed and retained `concurrencyPolicy: Forbid` plus the
  pinned `restic/restic:0.18.1` runner image.
- Package statement coverage was 34.8% for the command package, 42.1% for the
  Kubernetes facade, 75.7% for pipeline state, 65.5% for Restic, and 92.9% for
  configuration. Coverage percentages are context, not a remediation target.
- The `restic-e2e-test` minikube profile was running, but the destructive smoke
  script was not executed during the read-only audit.

## Task R0: Reconcile the original plan's status claims

### Objective

Make the durable planning documents honest before behavioral fixes begin.

### Scope

- Update the status table in `docs/REFACTOR_PLAN.md` so Phases 0, 1, and 4-8
  are no longer marked `Complete` while their audited gaps remain.
- Use `Pending` for reopened work unless a phase is actively being implemented
  in the same thread.
- Add a short decision-log entry linking this remediation plan and recording
  that the July 25 audit reopened the affected phases.
- Add a reciprocal link from the original plan to this document.
- Do not change production Go, shell, or Jsonnet behavior.

### Acceptance criteria

- The two plan documents do not make contradictory completion claims.
- Phases 2, 3, and 9 remain complete unless new evidence shows otherwise.
- A future thread can determine the remaining work without reading chat
  history.
- `go test ./...` and `go vet ./...` still pass.

### Copy-ready handoff

> Implement Task R0 from `docs/REFACTOR_REMEDIATION_PLAN.md`. Change planning
> documentation only, reconcile the original status table and decision log,
> run the minimum Go checks, and do not modify production behavior.

## Task R1: Correct restore layout and preserve the recorded Restic identity

### Problem

Backups archive the absolute `/data` path. The restore runner mounts the target
PVC at `/target` and restores the whole snapshot there, which recreates a
`/target/data` directory instead of placing the application files at the PVC
root. Bootstrap and explicit restores can therefore report success while the
application cannot find its data.

The restore script also tags the restored snapshot before writing its result.
Restic changes a snapshot ID when tags change, so the durable result contains
the pre-tag identity rather than a still-discoverable repository identity.

### Scope

- Restore the backed-up `/data` subtree into the root of the target PVC. With
  the pinned Restic version, prefer the snapshot-subfolder form
  `${SNAPSHOT_ID}:/data` with `--target /target` unless testing proves a safer
  equivalent.
- Keep verification behavior coherent. Verification may continue restoring the
  whole snapshot into an isolated verification target if it deliberately
  compares `/restore-target/data` with the clone root.
- Remove the post-restore tag mutation unless an explicit product requirement
  justifies it. If tagging is retained, capture and durably return the new exact
  Restic snapshot ID and document why it is the correct result identity.
- Keep the restore selector in a validated environment variable; do not
  interpolate it into generated shell source.
- Do not add destructive `--delete` semantics to an in-place restore in this
  task. That requires a separate approved product decision.
- Correct the manual restore examples so they restore the PVC root correctly.

### Focused tests

- Static script test proves restore uses the `/data` snapshot subtree and does
  not contain a result-invalidating tag operation.
- Runner builder test still proves the selector is passed by environment.
- Bootstrap restore smoke check proves a source sentinel appears at
  `/data/configs/...` when the restored PVC is mounted at `/data`, not at
  `/data/data/configs/...`.
- Manual-trigger restore smoke check proves the same root layout.
- If practical, assert that the recorded restore ID remains present in
  `restic snapshots --json` after the runner succeeds.

### Acceptance criteria

- Bootstrap and explicit restores reproduce application data at the PVC root.
- A successful restore returns an exact Restic ID that remains discoverable.
- Verification still compares the restored contents of the same exact backup
  with the clone that was backed up.
- No unvalidated value enters shell source.
- `go test ./...`, `go vet ./...`, and the authorized restore smoke scenarios
  pass.

### Copy-ready handoff

> Implement Task R1 from `docs/REFACTOR_REMEDIATION_PLAN.md`. Fix explicit and
> bootstrap restore layout plus Restic result identity only. Preserve the
> exact-ID protocol, add focused tests, and run the restore smoke scenarios if
> authorized.

## Task R2: Restore the safety lock in restore-only mode

### Problem

In restore-only mode, an enabled PVC with no trigger and no durable backup or
restore state is sent directly to a bootstrap restore of `latest`. The
orchestrator does not prove that the PVC is empty first. This bypasses the
safety lock intended to protect non-empty, unannotated PVCs.

The existing backup script is not a safe restore-only probe because a missing
repository causes it to initialize the repository and perform a backup.

### Scope

- Preserve explicit restore triggers: a validated explicit trigger remains an
  intentional restore request.
- For an untriggered, state-less PVC in restore-only mode, perform a distinct,
  non-backup bootstrap eligibility probe that can report at least:
  - repository missing: no-op/skip, with no repository initialization;
  - repository exists and PVC empty: eligible for bootstrap restore;
  - repository exists and PVC non-empty: safety-lock rejection;
  - probe failure: failed/needs-attention without restore.
- Give the probe a typed stage and structured result. Do not disguise it as a
  successful backup or overload restore fields.
- Ensure the probe consumes scheduler capacity while its Restic Job is active.
- Make probe resources resumable and ownership-validated like other pipeline
  resources.
- Do not write backup-success annotations for any probe result.
- Update restore-only filtering so existing active work is discovered before a
  PVC is skipped.

### Focused tests

- Restore-only plus untriggered non-empty PVC and existing repository does not
  create a Restore Job and records/reports the safety lock.
- Restore-only plus untriggered empty PVC and existing repository starts a
  bootstrap Restore Job.
- Restore-only plus missing repository performs no backup, creates no
  repository, and does not stamp backup success.
- Explicit validated restore trigger still starts a Restore Job.
- Restart from an active or completed probe has one deterministic transition.

### Acceptance criteria

- Restore-only mode cannot bypass the empty-PVC safety requirement.
- A missing repository cannot be initialized or backed up by restore-only
  discovery.
- Probe, backup, and restore outcomes remain distinct and durable.
- Active probes participate in concurrency accounting.
- `go test ./...`, `go vet ./...`, and the authorized restore-only smoke
  scenarios pass.

### Copy-ready handoff

> Implement Task R2 from `docs/REFACTOR_REMEDIATION_PLAN.md`. Add a distinct,
> non-backup bootstrap eligibility probe for restore-only mode, preserve the
> safety lock, keep outcomes typed, and stay out of unrelated scheduler work.

## Task R3: Validate immutable specifications during reconstruction

### Problem

Restart discovery currently converts Kubernetes objects into metadata-only
observations. An object with plausible labels and annotations can be treated as
authoritative without proving its actual VolumeSnapshot source, PVC data
source, Job mounts, environment, credential source, or stage behavior.

`CreateOrValidate*` protects creation races but does not protect ordinary
restart adoption because reconstructed phases skip creation.

### Scope

- Extend the concrete Kubernetes facade with typed discovery descriptions that
  expose only the immutable, workflow-relevant facts needed by reconstruction.
- Validate at least:
  - VolumeSnapshot source PVC name and expected snapshot relationship;
  - clone PVC `dataSource` kind, API group, and exact snapshot name;
  - verification target PVC has no unexpected snapshot data source;
  - backup Job mounts the exact clone read-only and the managed NFS claim;
  - verification Job mounts the exact clone, verification PVC, and NFS claim,
    and receives the exact Restic snapshot ID;
  - restore Job mounts the exact source PVC and NFS claim and receives the
    validated selector through environment;
  - runner credentials use the owned Secret through `SecretKeyRef`;
  - operation, stage, source, pipeline, and relationship metadata agree.
- Treat missing, conflicting, or incompatible facts as `NeedsAttention`.
- Do not compare an active Job blindly with current mutable defaults in a way
  that prevents safe reattachment after an image or retention configuration
  change. Validate the workflow contract actually rendered into that Job.
- Prefer a small typed descriptor or contract version over exposing raw
  client-go objects to orchestration.
- Do not add interfaces mirroring client-go or a generic untyped resource
  repository.

### Focused tests

- Metadata-correct snapshot with the wrong source PVC becomes
  `NeedsAttention`.
- Metadata-correct clone with the wrong `dataSource` becomes
  `NeedsAttention`.
- Metadata-correct backup Job mounting the live source instead of the clone is
  rejected.
- Verification Job with a mismatched snapshot ID or PVC relationship is
  rejected.
- Restore Job targeting another PVC is rejected.
- A compatible pre-existing active or completed resource group remains
  resumable.

### Acceptance criteria

- Restart never adopts a resource group based only on name or metadata.
- Every resumed stage has proven immutable relationships sufficient to preserve
  the backup, verification, and restore invariants.
- Incompatible groups are untouched and reported explicitly.
- Raw dynamic VolumeSnapshot details remain confined to `internal/kube`.
- `go test ./...`, `go vet ./...`, and the authorized reconstruction smoke
  scenario pass.

### Copy-ready handoff

> Implement Task R3 from `docs/REFACTOR_REMEDIATION_PLAN.md`. Add typed,
> immutable-spec validation to restart discovery without mirroring client-go or
> broadening into scheduler/finalization changes.

## Task R4: Reconstruct durably finalized pipelines as cleanup-only work

### Problem

The source PVC records `last-attempt-pipeline-id`, operation, status, and exact
snapshot results, but reconstruction ignores that record. Cleanup deletes Jobs
before PVCs and VolumeSnapshots. If a later deletion fails, restart sees an
earlier valid resource phase and can rerun Restic for a pipeline already
durably finalized.

### Scope

- Introduce a typed durable finalization record derived from source-PVC
  annotations.
- Feed that record into reconstruction alongside the validated resource group.
- Represent a matching durably finalized pipeline as an explicit cleanup-only
  state. It must never transition back to runner creation.
- Define status handling explicitly:
  - successful backup or restore: clean remaining owned ephemeral evidence;
  - durably recorded ordinary backup/restore failure or safety rejection:
    clean the remainder according to the existing recovery policy;
  - `VerificationFailed`: continue preserving the complete evidence group
    until explicit managed cleanup;
  - mismatched pipeline ID, operation, result identity, or incomplete durable
    record: `NeedsAttention`.
- Keep cleanup idempotent when any subset of resources has already disappeared.
- Preserve the current rule that a pipeline with no resources after successful
  cleanup does not block a later scheduled backup.

### Focused tests

- Inject failure after deleting each successive resource in normal cleanup;
  restart performs cleanup only and never creates another runner.
- A matching successful verification record cleans remaining verification
  resources without reading a deleted Job result again.
- `VerificationFailed` continues to preserve all evidence.
- A durable record for another pipeline ID does not authorize cleanup or
  adoption.
- A partial or contradictory durable record becomes `NeedsAttention`.

### Acceptance criteria

- No Restic backup, verification, or restore reruns after the same pipeline was
  durably finalized.
- Partial cleanup is safely resumable from source-PVC metadata and remaining
  resources.
- Cleanup-only transitions are closed and cannot accidentally create a runner.
- `go test ./...`, `go vet ./...`, and the authorized restart/cleanup smoke
  scenario pass.

### Copy-ready handoff

> Implement Task R4 from `docs/REFACTOR_REMEDIATION_PLAN.md`. Combine validated
> resources with durable source-PVC finalization metadata and add an explicit
> cleanup-only state. Do not change scheduler inventory in this task.

## Task R5: Make Job/Pod observation and deletion UID-bound and fail-closed

### Problem

Job Pod selection currently lists by `job-name` and chooses the newest
non-deleting Pod by creation time. Cleanup deletes the Job before listing Pods,
then deletes every same-labeled Pod without proving controller ownership. A
list failure therefore occurs after mutation, and an unrelated Pod can be read
or deleted by name-derived association.

### Scope

- Resolve the exact Job object and UID before selecting or deleting Pods.
- Validate a Pod's controlling owner reference against the Job UID. Labels may
  narrow a list but may not prove ownership.
- Preflight the complete Pod list and ownership checks before deleting the Job
  or any Pod.
- If Pod listing or ownership validation fails, leave the Job and all Pods
  untouched.
- Eliminate creation-time newest-wins selection. With `backoffLimit: 0`, one
  owned Pod is expected; zero owned Pods is not yet observable, and multiple
  plausible owned Pods must have an explicit deterministic policy or error.
- Ensure logs, termination results, failure descriptions, and deletion all use
  the same exact owned Pod.
- Keep ordinary Job deletion ownership-aware even when Kubernetes garbage
  collection removes Pods without manual deletion.

### Focused tests

- A same-labeled Pod without the Job UID is never selected or deleted.
- Pod-list failure causes no Job or Pod deletion.
- Owner-reference mismatch fails closed.
- Multiple plausible owned Pods do not use creation time as conflict
  resolution.
- Log/result/failure inspection consistently uses the validated Pod.

### Acceptance criteria

- No Job or Pod path relies on name or creation time as proof of relationship.
- Cleanup completes all relevant list and ownership checks before mutation.
- A failed check leaves the resource group intact for retry or inspection.
- `go test ./...` and `go vet ./...` pass.

### Copy-ready handoff

> Implement Task R5 from `docs/REFACTOR_REMEDIATION_PLAN.md`. Make all Job/Pod
> observation and deletion owner-UID-bound, remove newest-wins selection, and
> ensure cleanup preflights before mutation.

## Task R6: Inventory all active runners before scheduling PVC work

### Problem

The scheduler receives work only for PVCs currently labeled backup-enabled.
The run exits early when no such PVC exists, and restore-only filtering can
skip a PVC before its resources are discovered. Active backup, verification,
or restore Jobs for disabled, deleted, or filtered PVCs therefore consume no
capacity.

### Scope

- Inventory every owned active runner Job in the configured namespace scope
  before deciding there is no work and before applying restore-only filters.
- Include backup, verification, restore, and the restore-only bootstrap probe
  introduced by R2.
- Validate Job ownership and immutable workflow identity using R3 and R5.
- Avoid double-counting a Job that is also attached to a reconstructed PVC
  pipeline.
- Reattach valid existing work even when its source PVC is no longer
  backup-enabled. Existing pipelines may finalize or clean up, but disabling a
  label must not erase their capacity cost.
- If the source PVC is missing, retain the active Job as an observed capacity
  reservation and report an actionable orphan/needs-attention result; do not
  start new work above the limit.
- Treat discovery/list failures as inability to prove capacity. Fail closed
  rather than assuming zero active runners.
- Keep namespace scoping consistent with `--namespace`.

### Focused tests

- An active Job for a disabled PVC consumes a slot.
- An active Job whose source PVC was deleted consumes a slot and is reported.
- Restore-only mode still counts an active backup Job for a PVC it otherwise
  skips.
- Zero currently enabled PVCs does not bypass active runner discovery.
- Active Jobs above a reduced limit are all reattached and no queued runner
  starts.
- A list failure prevents new runner dispatch.

### Acceptance criteria

- Every valid active Restic runner in scope consumes exactly one slot.
- No early return or mode filter bypasses active inventory.
- Existing work is observed rather than terminated solely because the limit
  was reduced.
- `go test ./...`, `go vet ./...`, and the authorized scheduler restart smoke
  scenario pass.

### Copy-ready handoff

> Implement Task R6 from `docs/REFACTOR_REMEDIATION_PLAN.md`. Build a validated
> active-runner inventory before PVC filtering and scheduling, including
> disabled or missing sources, without changing pending-timeout semantics yet.

## Task R7: Preserve capacity after non-terminal runner observation exits

### Problem

The Job waiter treats a long Pending period as a completed observation even
though the Job remains active. Result reading then fails, reconciliation
returns, and the scheduler releases the slot and dispatches queued work. The
same risk exists when observation of an existing active Job exits on a
transient API error.

### Scope

- Replace the ambiguous boolean Job result with a typed observation such as:
  terminal success, terminal failure, still active, or observation failed.
- A Pending timeout is `still active`, not terminal failure.
- Do not delete or mark an existing runner terminal merely because observation
  timed out or the orchestrator lost its watch/poll context.
- When an active runner cannot be observed through a terminal state, stop
  dispatching queued work for that run. Report queued cancellation/failure
  explicitly and preserve the runner's capacity reservation until the
  orchestrator exits.
- Release capacity for a runner only after confirmed terminal status and the
  pipeline's reconciliation/finalization path completes.
- Keep signal cancellation behavior: detach, preserve Kubernetes evidence, and
  report queued cancellation without spawning new work.

### Focused tests

- A Pending timeout with limit one never allows a queued runner to start.
- A transient inspection error for an active Job prevents later queue
  dispatch.
- Confirmed terminal success releases capacity after reconciliation.
- Confirmed terminal failure follows durable finalization and then releases
  capacity.
- Context cancellation reports all queued PVCs and leaves active Jobs intact.

### Acceptance criteria

- The scheduler never increases total active runners above the configured
  limit after a non-terminal observation exit.
- Pending and observation failures are distinguishable from terminal runner
  failure.
- Existing Jobs remain reconstructable after the orchestrator exits.
- `go test ./...`, `go vet ./...`, and the authorized Pending-runner smoke
  scenario pass.

### Copy-ready handoff

> Implement Task R7 from `docs/REFACTOR_REMEDIATION_PLAN.md`. Introduce typed
> runner observations and ensure Pending timeouts or observation errors stop
> queued dispatch without terminating or forgetting the active Job.

## Task R8: Make explicit NFS cleanup configuration-aware

### Problem

Normal NFS reconciliation validates immutable configuration, but explicit NFS
cleanup checks only `managed-by` and `stage` before deleting deterministic
names. A same-named managed PV/PVC with another server, share, driver, binding,
or immutable PVC configuration can therefore be deleted despite the contract
that incompatible resources remain untouched.

### Scope

- Render or otherwise derive the expected NFS PV/PVC pair for explicit cleanup
  using the same typed builder and configured server/share/driver inputs as
  normal reconciliation.
- Prevalidate both resources for:
  - management and NFS-stage ownership;
  - expected pair names and cross-references;
  - compatible immutable PV and PVC specifications;
  - configured CSI driver, server, share, volume handle, claim binding, storage
    class, access modes, and volume mode.
- Complete both object reads and all validation before deleting either member
  of the pair.
- Continue to list Pods and fail closed when active-mount status cannot be
  proven.
- Decide configuration behavior explicitly:
  - preferred: require enough NFS configuration to validate NFS deletion;
  - if cleanup lacks that configuration, preserve the NFS pair and return an
    actionable error while allowing independently validated pipeline cleanup.
- Preserve compatible Phase 8 resources that predate pair labels when their
  ownership and immutable specs still prove the relationship.

### Focused tests

- Managed PV with the wrong server/share remains untouched.
- Managed PV with the wrong driver or volume handle remains untouched.
- Managed PVC with the wrong `volumeName`, storage class, access mode, or size
  remains untouched.
- Pair-label mismatch with otherwise ambiguous resources fails closed.
- Missing cleanup configuration preserves the pair and reports the reason.
- Compatible owned pair with no active mounts is deleted.

### Acceptance criteria

- Explicit cleanup cannot delete an unmanaged or incompatible NFS resource.
- Both sides of the pair are validated before either is mutated.
- Pod-list or active-mount uncertainty preserves the full pair.
- `go test ./...`, `go vet ./...`, and the authorized NFS cleanup smoke
  scenario pass.

### Copy-ready handoff

> Implement Task R8 from `docs/REFACTOR_REMEDIATION_PLAN.md`. Make explicit NFS
> cleanup validate the full expected immutable pair before deletion and preserve
> resources when configuration or inspection is insufficient.

## Task R9: Validate per-PVC retention overrides

### Problem

Global retention defaults reject negative values, but
`backup.restic.io/retention-keep-daily` and
`backup.restic.io/retention-keep-weekly` are only parsed as integers. Negative
values can reach a runner after `restic backup` has already created a snapshot,
causing an avoidable post-backup retention failure.

### Scope

- Reject negative daily and weekly annotation values before rendering or
  creating any resource for that PVC's new pipeline.
- Preserve zero if zero remains an approved retention value. Add a focused
  test proving the pinned Restic command accepts the chosen zero semantics, or
  reject the all-zero policy with a clear validation error if Restic does not.
- Keep existing public annotation keys and CLI flag names.
- Return errors that name the PVC and offending annotation.

### Focused tests

- Negative daily override is rejected.
- Negative weekly override is rejected.
- Non-integer values remain rejected.
- Valid PVC overrides take precedence over valid defaults.
- The approved zero-value policy has a change detector.

### Acceptance criteria

- Invalid retention never reaches a runner environment.
- Validation occurs before snapshot creation for a new pipeline.
- `go test ./...` and `go vet ./...` pass.

### Copy-ready handoff

> Implement Task R9 from `docs/REFACTOR_REMEDIATION_PLAN.md`. Add focused
> validation for PVC retention annotations, resolve and test zero-value
> semantics, and do not broaden configuration changes.

## Task R10: Bound explicit managed-resource cleanup

### Problem

Normal pipeline cleanup is bounded, but `--cleanup-managed-resources` passes the
top-level process context into Job/Pod deletion. A stuck terminating Pod can
leave the maintenance command polling forever.

### Scope

- Give explicit managed cleanup a documented overall deadline or bounded
  per-resource deadlines with a bounded total policy.
- Use `context.WithoutCancel` only when intentional cleanup should continue
  briefly after process cancellation, and always wrap it in `WithTimeout`.
- Preserve fail-closed behavior from R5 and R8 when a deadline expires.
- Return joined, actionable errors identifying resources that remain.
- Do not turn a timeout into permission to force-delete finalizers or unrelated
  Pods.
- Keep cleanup ordering explicit: preflight first, then runners/Pods, derived
  PVCs, snapshots, credentials, and finally validated inactive NFS
  infrastructure.

### Focused tests

- A Pod that never disappears causes a bounded timeout and remains
  reconstructable/inspectable.
- Timeout prevents later dependent deletion when safety cannot be proven.
- Errors from multiple independent resources are joined and reported.
- Cancellation cleanup does not use an unbounded background context.

### Acceptance criteria

- Every cleanup entry point is bounded.
- Deadline or cancellation uncertainty leaves unproven resources untouched.
- The command terminates with actionable errors instead of hanging forever.
- `go test ./...` and `go vet ./...` pass.

### Copy-ready handoff

> Implement Task R10 from `docs/REFACTOR_REMEDIATION_PLAN.md`. Add bounded,
> ordered explicit cleanup on top of the UID-bound and NFS-safe cleanup from R5
> and R8. Do not add force deletion.

## Task R11: Reconcile documentation and run final integrated verification

### Objective

Close the remediation only after the implementation, deployment manifests,
tests, and durable documentation describe the same behavior.

### Scope

- Re-read every acceptance criterion in `docs/REFACTOR_PLAN.md` and this plan
  against the final code.
- Reconcile `README.md`, `docs/DESIGN.md`, `docs/IMPLEMENTATION.md`, and
  `docs/TESTING.md` with implemented behavior, including:
  - restore root layout and exact-ID handling;
  - restore-only bootstrap safety behavior;
  - spec-validated reconstruction and cleanup-only finalization;
  - complete active-runner inventory and non-terminal observation behavior;
  - UID-bound Pod ownership;
  - NFS cleanup configuration requirements;
  - bounded cleanup behavior;
  - correct current minikube paths under `jsonnet/environments/minikube`;
  - actual operation and stage names.
- Render and inspect the Jsonnet output for CronJob exclusion, RBAC, pinned
  Restic image, flags, and environment variables.
- Run the full local and authorized end-to-end verification suite.
- Update both plan status tables and add final decision-log entries. Do not mark
  a reopened original phase complete unless every corresponding remediation
  acceptance criterion passes.

### Required verification

```sh
go test ./...
go vet ./...
go test -race ./...
```

Also render the Tanka environment and, when available and authorized, run:

```sh
./jsonnet/environments/minikube/run-e2e.sh
```

The smoke suite must cover successful backup, exact-ID verification, bootstrap
restore, explicit restore, restore-only safety rejection, failed verification
evidence preservation, active runner capacity, restart finalization, and NFS
cleanup collision safety.

### Acceptance criteria

- All R1-R10 tasks are complete.
- Documentation makes no claim contradicted by code or tests.
- Original phases are marked complete only where their full acceptance
  criteria now pass.
- Go tests, vet, race detection, Tanka rendering, and the authorized minikube
  suite pass.
- If end-to-end verification cannot run, affected tasks remain incomplete or
  explicitly record the outstanding verification; absence of a run is not
  reported as success.

### Copy-ready handoff

> Implement Task R11 from `docs/REFACTOR_REMEDIATION_PLAN.md`. Perform final
> documentation reconciliation and integrated verification only after R1-R10
> are complete. Do not mask failing acceptance criteria by changing tests or
> marking phases complete without evidence.

## Remediation decision log

### 2026-07-26: Documentation and integrated remediation verification close out R11

Task R11 reconciles `README.md`, `docs/DESIGN.md`,
`docs/IMPLEMENTATION.md`, and `docs/TESTING.md` with the final implementation.
The documents now use the exact operation, stage, phase, and runner-observation
names; describe root-layout restores and exact Restic identity preservation;
separate restore-only bootstrap probes from backup; explain immutable
reconstruction, cleanup-only finalization, UID-bound Pod ownership, complete
runner inventory, non-terminal capacity preservation, NFS cleanup
configuration, and the bounded cleanup deadline; and point to the current
`jsonnet/environments/minikube` assets.

The Tanka render retained `CronJob.spec.concurrencyPolicy: Forbid`, the expected
RBAC verbs, the pinned `restic/restic:0.18.1` runner image, and the configured
flags and environment variables. The smoke harness now additionally asserts
that the exact backup snapshot ID recorded on the PVC remains discoverable and
that failed verification retains its supporting backup Job as well as the
verification Job and volume evidence. `go test ./...`, `go vet ./...`, `go
test -race ./...`, shell syntax validation, Tanka rendering, and the full
minikube suite passed. The original plan's reopened Phases 0, 1, and 4 through
8 are therefore complete.

### 2026-07-26: Explicit managed cleanup has one ordered overall deadline

Task R10 adds a positive `--cleanup-timeout` with a 10-minute default and
derives one context deadline for the complete explicit managed-resource
cleanup command. Cleanup inventories and preflights the full target scope
before mutation, then processes runner Jobs and their UID-bound Pods, derived
PVCs, VolumeSnapshots, non-NFS PVs, runner credential Secrets, and validated
inactive NFS infrastructure in dependency order. Errors from independent
resources in one phase are joined, while any failed or timed-out phase
preserves all later dependent phases. Runner Pods are deleted and observed
before their Jobs so a Pod that remains terminating leaves its Job evidence
inspectable. Cancellation is honored directly; explicit cleanup does not use
an unbounded background context or force deletion.

Focused tests cover failed inventory with no mutation, a stuck Pod deadline,
dependent-resource preservation, joined runner errors, and cancellation. `go
test ./...`, `go vet ./...`, `go test -race ./...`, and the full minikube smoke
suite passed, including the compatible and incompatible explicit NFS cleanup
scenarios.

### 2026-07-26: Retention overrides are validated before pipeline creation

Task R9 now rejects negative daily and weekly retention annotations while
naming the affected namespace/PVC and annotation key. Individual zero values
remain valid when the other retention dimension is positive, but an all-zero
daily/weekly policy is rejected for both global defaults and resolved PVC
settings because the pinned Restic 0.18.1 command treats it as no retention
policy and exits unsuccessfully. Valid PVC annotations continue to override
the validated global defaults. Focused tests cover negative and non-integer
values, override precedence, the all-zero policy, and prove that invalid
retention creates no Kubernetes resource. `go test ./...` and `go vet ./...`
passed.

### 2026-07-26: Explicit NFS cleanup validates the configured immutable pair

Task R8 now renders the expected per-namespace NFS PV/PVC pair from the same
typed builder and configured server, share, subpath, and driver inputs used by
normal reconciliation. The concrete Kubernetes facade reads and validates both
members before mutation, including ownership, pair labels, claim binding,
storage class, capacity, access and volume modes, CSI driver, volume handle,
server, and share. A compatible legacy pair with no pair labels remains
eligible when its ownership and immutable specifications prove the
relationship; partial, conflicting, or mixed-generation pair labels fail
closed.

Cleanup mode continues independently validated pipeline cleanup when NFS
configuration is missing, but preserves the NFS pair and returns an actionable
error instead of deleting by deterministic name. Pod-list failures and active
mounts continue to preserve both resources. Focused tests cover incompatible
PV and PVC fields, pair-label ambiguity, legacy compatibility, missing
configuration, active mounts, and Pod-list failure. `go test ./...`, `go vet
./...`, shell syntax validation, and the full minikube suite passed; the
minikube scenario deleted a compatible pair and preserved an incompatibly
configured same-named pair.

### 2026-07-26: Non-terminal runner observations retain capacity

Task R7 replaces the ambiguous Job completion boolean with typed terminal
success, terminal failure, still-active, and observation-failed states. A Pod
Pending timeout now reports that its Job is still active, and API or context
errors report an observation failure; neither path marks the runner complete,
reads a termination result, or deletes its evidence. Reconciliation returns a
typed capacity-preservation error that stops all remaining queued dispatch for
the run while confirmed terminal success and failure continue through durable
finalization before releasing capacity. Signal cancellation continues to
detach from active Jobs and explicitly reports undispatched PVCs.

Focused tests cover Pending timeouts, transient inspection failures, terminal
success and failure, queued cancellation, and preservation of the active Job.
The minikube harness uses an isolated test-only Pending timeout override and
proves that the active Job remains while a queued PVC creates no Job, derived
PVC, or VolumeSnapshot. `go test ./...`, `go vet ./...`, `go test -race ./...`,
shell syntax validation, and the full minikube suite passed.

### 2026-07-26: Active runner inventory precedes PVC selection and filtering

Task R6 now lists every non-terminal managed Job in each configured namespace
before selecting enabled PVCs or taking the no-work early return. Candidate
Jobs must have an exact Kubernetes UID and pass the existing immutable runner
contract before they can be attached. A compatible pipeline is reconstructed
and observed even when its source PVC is disabled or would otherwise be
filtered in restore-only mode. Jobs with missing sources, incompatible
contracts, or ambiguous reconstruction remain untouched, are reported as
needs-attention work, and retain one fixed capacity reservation each for the
entire run. Attached Jobs are not also reserved, so every active runner is
counted exactly once. Job-list and credential-inspection failures stop dispatch
instead of assuming that capacity is empty. Pending-timeout and observation
exit behavior remains assigned to R7.

Focused tests cover disabled and restore-only-filtered sources, missing source
PVCs, zero enabled PVCs, list failure before PVC selection, exact single
counting, UID validation, and fixed orphan reservations. `go test ./...`,
`go vet ./...`, shell syntax validation, and the full minikube suite passed.
The new minikube restart scenario preserved a Pending restore Job for a disabled
PVC, reattached it under a one-runner limit, and proved that a queued PVC
created no Job, derived PVC, or VolumeSnapshot while that slot was occupied.

### 2026-07-26: Job and Pod operations are bound to controller UIDs

Task R5 resolves the exact Job object and UID before listing candidate Pods,
then accepts only the single Pod whose controlling owner reference names that
Job and carries the same UID. Missing or mismatched ownership, an ambiguous
set of controlled Pods, and list failures now stop observation or deletion
instead of falling back to labels or creation time. Job waits pin the original
UID so a same-named replacement cannot be observed as the prior runner. Log,
termination-result, and failure-detail paths share the same validated Pod
selection. Both Job deletion entry points preflight the full candidate list
before mutation; manual Job and Pod deletes carry UID preconditions, and
ordinary background-propagation Job deletion uses the same ownership
preflight. Focused tests cover label-only impostors, controller mismatches,
multiple candidates, list failures with no mutation, consistent result
inspection, and exact delete preconditions. `go test ./...` and `go vet ./...`
passed.

### 2026-07-26: Matching durable results close pipelines into cleanup-only work

Task R4 derives a typed finalization record from the source PVC's attempt and
operation-specific result annotations, then validates it against the remaining
identity-bound resource group. A matching finalized pipeline reconstructs as a
closed `cleanup-only` phase that can only resume idempotent deletion; it cannot
create another Restic runner. Terminating resources remain part of matching
cleanup-only work instead of being mistaken for an empty pipeline. Successful
records require their exact durable Restic snapshot identity, contradictory
matching records become
`NeedsAttention`, and a complete record for an older pipeline remains history
rather than authorizing cleanup of newer work. `VerificationFailed` requires
the complete failed verification evidence group and preserves it until
explicit managed cleanup. Focused tests injected a failure at every successive
normal cleanup deletion and proved each restart remained cleanup-only. Go
tests, `go vet ./...`, and the full minikube suite passed; the minikube restart
scenario reconstructed a remaining finalized VolumeSnapshot as cleanup-only,
deleted it, and created no derived PVC or Restic Job.

### 2026-07-26: Restart adoption validates immutable workflow contracts

Task R3 adds a concrete-facade discovery description that retains only the
workflow-relevant immutable facts needed for reconstruction. Snapshot sources,
PVC data sources, runner scripts, stage-specific mounts, exact selector
environment values, Pod-template metadata, and the owned credential Secret
reference are validated before a resource group can be resumed. Mutable
defaults such as the current runner image and retention settings are not used
as adoption criteria. Incompatible groups become `NeedsAttention` and remain
untouched. Focused Go tests, `go vet ./...`, and the bounded minikube
reconstruction smoke passed; the smoke resumed a compatible pre-existing
snapshot and rejected a metadata-correct snapshot whose spec named another
source PVC without creating downstream resources.

### 2026-07-25: Restore-only bootstrap uses a distinct eligibility probe

Task R2 introduces a `bootstrap-probe` operation and runner stage before an
untriggered restore-only bootstrap. Its static script never initializes or
backs up a repository and durably reports one of four structured outcomes:
repository missing, eligible empty PVC, safety-lock rejection for a non-empty
PVC, or probe failure. Only the eligible outcome starts a separate
`bootstrap-restore` pipeline; explicit validated restore triggers continue to
start an explicit restore directly. Probe Jobs are identity-bound, resumable,
ownership-validated during cleanup, and count as active scheduler work. Go
tests, `go vet ./...`, and the full minikube smoke suite passed, including new
checks that a missing repository remains uninitialized and a non-empty PVC is
not restored or stamped with backup success.

### 2026-07-25: Restore the archived data subtree without mutating its snapshot

Task R1 restores `${SNAPSHOT_ID}:/data` into the target PVC root and no longer
tags the Restic snapshot after resolving its exact ID. Bootstrap, explicit, and
manual CLI restores therefore reproduce the application layout without an
extra `data` directory, while verification deliberately continues restoring
the whole exact snapshot into its isolated comparison target. Focused Go tests,
`go vet ./...`, and the minikube restore suite passed, including checks that
bootstrap and explicit restore results remain discoverable in the repository.

### 2026-07-25: Planning status reflects the implementation audit

Task R0 reopened original Phases 0, 1, and 4 through 8 as `Pending`, retained
Phases 2, 3, and 9 as `Complete`, and linked the original plan to this durable
remediation handoff. This documentation-only reconciliation passed
`go test ./...` and `go vet ./...`; behavioral remediation begins with R1, R3,
R5, R8, or R9 according to the dependency graph.

### 2026-07-25: Reopen incomplete refactor phases through bounded remediation

The source audit found that the refactor's structural direction is sound but
that several lifecycle guarantees are not yet implemented end to end. The
remediation remains incremental and keeps the finite CronJob architecture,
Kubernetes-backed state, typed builders, concrete Kubernetes facade, and
structured Restic result protocol.

### 2026-07-25: Restore correctness precedes broader lifecycle work

Restore data currently lands below an extra `data` directory, and restore-only
mode can bypass the emptiness safety lock. These are ordered first because they
directly affect disaster recovery correctness and data safety.

### 2026-07-25: Resource metadata is necessary but not sufficient for adoption

Labels and annotations identify candidate pipeline resources, but restart
adoption must also validate workflow-relevant immutable specifications and
exact Job/Pod ownership. Creation-time ordering and name-derived Pod ownership
remain prohibited.

### 2026-07-25: Durable finalization must suppress runner recreation

Source-PVC attempt metadata and remaining Kubernetes resources must be
reconstructed together. A matching finalized pipeline becomes cleanup-only
work; it must never return to a runner-creation phase after partial cleanup.

### 2026-07-25: Capacity uncertainty fails closed

Runner inventory precedes PVC filtering. A Pending timeout, active-runner
inspection failure, or orphaned active Job prevents new dispatch until capacity
can be proven available; it is not treated as terminal runner completion.
