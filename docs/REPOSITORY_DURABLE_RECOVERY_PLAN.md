# Repository-Durable Recovery Implementation Plan

## Purpose and approval status

This document turns the approved repository-durable recovery contract in
[DESIGN.md](DESIGN.md) into an ordered implementation and verification plan.
The objective is to make complete-cluster recovery select one exact accepted
Restic snapshot from durable v2 repository metadata rather than source-PVC
annotations, time, filenames, logs, or raw Restic `latest`.

The direction was approved on 2026-08-02. The project is pre-release and has no
repository-format backward-compatibility requirement. Old flat repositories,
obsolete maintenance records, registration modes, migration, dual reads,
downgrade gates, and compatibility-retirement phases are not part of this
plan. An unexpected old repository fails closed and may be discarded and
recreated during development.

Phases 3 and 4 are complete. The retention portions of the original Phases 0
through 2 were reopened and corrected by
[DURABLE_RECOVERY_DESIGN_REMEDIATION_PLAN.md](DURABLE_RECOVERY_DESIGN_REMEDIATION_PLAN.md).
That remediation and its repository-wide checks are complete. Phase 4 now
executes exact intent-authorized retention and projects its terminal result;
Phase 5 is the next implementation boundary. [IMPLEMENTATION.md](IMPLEMENTATION.md)
identifies the current code boundary. The Phase 4-6 decision audit is recorded in
[DURABLE_RECOVERY_REMAINING_DESIGN_AUDIT.md](DURABLE_RECOVERY_REMAINING_DESIGN_AUDIT.md).

## Overall status

| Phase | Description | Status |
| --- | --- | --- |
| 0 | Finalize the behavioral contract and decision gates | Complete |
| 1 | Introduce v2 repository identity and canonical schemas | Complete |
| 2 | Add structured repository-state runner support | Complete |
| 3 | Separate candidate backup, verification, and repository commit | Complete |
| 4 | Execute safe post-acceptance retention | Complete |
| 5 | Restore exact committed snapshots after cluster-state loss | In progress |
| 6 | Complete integrated fault testing and operational documentation | Not started |

Allowed tracking values are `Not started`, `In progress`, `Blocked`, and
`Complete`. A phase is complete only after its acceptance criteria pass.

## Durable-state boundaries

The finished design has two separate durable authorities.

Kubernetes resources and source-PVC metadata authorize in-cluster pipeline
reconstruction, adoption, mutation, finalization, and cleanup. Repository
metadata never grants Kubernetes ownership.

Repository identity, immutable commits, atomic `HEAD`, and immutable retention
ledger records identify recovery data and reconstruct repository maintenance.
They never authorize Kubernetes deletion. When both domains exist, source,
pipeline or maintenance identity, commit, full snapshot ID, and verification
facts must agree. Contradictions fail closed and preserve evidence.

## V2 repository layout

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

Scope is a stable DNS-1123 backup-domain identity. Namespace and PVC remain
separate validated components, so formerly ambiguous sources such as `a-b/c`
and `a/b-c` resolve to distinct paths. One typed resolver constructs every
path and rejects traversal, noncanonical roots, unsupported layouts, and
symlinks. Only layout `v2` is supported.

## Canonical repository records

Repository records are UTF-8 canonical JSON with concrete field order, no
insignificant whitespace or trailing newline, canonical UTC RFC3339Nano
timestamps, and full 64-character lowercase Restic IDs. Readers reject unknown
or duplicate fields, validate, re-encode, and require byte equality.

Implemented accepted-backup records are:

- immutable create-only `repository.json` identity;
- create-only initialization intent;
- immutable create-only typed acceptance commits;
- atomically replaceable, monotonically generated `HEAD.json`; and
- create-only writer locks and ownership-aware explicit lock repair.

The accepted commit schema remains the Phase 3 typed-v2 schema. Its
`acceptanceMode` is `pipeline-policy`, its `snapshotIdentityVersion` is
`typed-v1`, its backup pipeline ID equals its commit ID, and verification is
`succeeded` or `not-required`. The existing reserved
`legacyRegistration:null` field remains null in canonical accepted commits; no
non-null legacy variant is supported.

## Immutable retention ledger

`maintenanceId` is a distinct validated type using the pipeline-ID lexical
form. One automatic or operator-requested action has one maintenance ID. Each
allowed attempt has one immutable intent and, after a caught terminal outcome,
one immutable result. No ledger file is replaced.

An intent contains:

- record and source identity;
- maintenance ID and attempt;
- exact Restic repository ID;
- exact HEAD generation, commit ID, commit hash, and snapshot ID;
- resolved `keepDaily` and `keepWeekly` policy;
- the complete ordered conjunctive typed source-tag filter;
- sorted full considered, kept, and removed snapshot-ID sets; and
- canonical start time.

Validation proves the sets are unique and complete, kept and removed are
disjoint, every considered snapshot has the expected typed source identity,
and exact HEAD is considered and kept but never removed. The SHA-256 of the
canonical intent bytes identifies the exact destructive authorization.

A result contains the same source/action/commit identity, attempt,
`succeeded` or `failed`, exact intent SHA-256, completion time, bounded error,
Restic repository ID, nullable post-operation HEAD proof, and nullable exact
HEAD rediscovery observation. Success requires complete proof equal to the
intent and successful rediscovery. Failure records the strongest observation
available. Missing result means incomplete execution; it is never converted
to a fabricated failure.

## Retention execution and recovery contract

Phase 4 must execute one attempt in this order:

1. Validate repository identity, current HEAD, selected commit, Restic
   repository ID, exact HEAD snapshot, and typed tags.
2. Resolve and validate policy before Job creation.
3. Run structured Restic `forget --dry-run --json` with grouping disabled and
   one conjunctive marker/scope/namespace/PVC tag filter.
4. Normalize one complete group; reject partial or duplicate IDs, mixed
   identity, unexpected groups, unaccounted snapshots, or HEAD removal.
5. Acquire the writer lock, revalidate unchanged exact HEAD, and create-only
   publish the immutable intent with canonical readback.
6. Pass the sorted full IDs to one `restic forget` invocation without policy
   flags or combined prune. Skip this invocation when the set is empty. Never
   rerun the policy as the destructive command.
7. Treat an already absent removal ID as reconciled; validate the typed source
   identity of every still-present removal ID before deleting it.
8. Run one separate prune after the exact forget set is reconciled, including
   when the set was initially empty.
9. Re-read identity, HEAD, commit, repository ID, and exact HEAD snapshot.
10. Create-only publish and read back one terminal result, release the writer
    lock, project it to the source PVC, and only then delete the terminal Job.

An intent without a result resumes the same maintenance ID and attempt. It
never expands its removal set. A result closes that attempt permanently.
Attempt 2 requires the canonical SHA-256 of a failed attempt-1 result and must
retain the same source, accepted HEAD, policy, and filter. It performs a new
complete dry-run and publishes its own exact sets, which may differ after
partial attempt-1 reconciliation. Success, incompleteness, a changed HEAD, or
a missing result cannot authorize attempt 2.

The source PVC projects maintenance ID, commit ID, attempt, start/completion,
status, intent hash, and bounded failure text separately from `last-backup-*`.
It also leaves `last-attempt-*` unchanged. The automatic maintenance ID is the
accepted commit/pipeline ID. A failed automatic attempt 1 makes the run fail
and is retried before another scheduled backup for that enabled PVC. A failed
attempt 2 ends retries for that maintenance ID. Later schedules may accept new
backups and use the new commit as the new automatic maintenance ID.
`--run-retention-maintenance=namespace/pvc` is the Phase 4 explicit
maintenance-only entry point: it creates no backup, may target a disabled but
existing PVC, resumes exactly one current-HEAD actionable action first, and
otherwise creates a fresh non-colliding maintenance ID at attempt 1. Multiple
actionable ledgers or any identity/projection contradiction fail closed; no
path chooses a latest directory.

An exact ledger can drive a replacement Job or terminal projection after
source/HEAD validation, but it never authorizes adoption or deletion of an
existing Kubernetes resource. Disabled PVCs observe existing Jobs and project
terminal results but create no automatic maintenance Job.

## Cross-cutting invariants

- The application remains a finite CronJob-driven CLI.
- New repositories and snapshots use only typed v2 identity.
- Exact full Restic IDs flow through candidate, verification, commit,
  finalization, retention, and restore outcomes.
- Required verification gates HEAD advancement.
- Source-PVC finalization precedes Kubernetes evidence cleanup.
- Every active data or repository runner consumes shared capacity.
- Resource adoption, mutation, and deletion validate ownership and immutable
  configuration, never names alone.
- Unknown records, unexpected files, symlinks, partial writes, mixed identity,
  ambiguous output, and observation failures fail closed.
- Dynamic values are validated environment values or canonical structured
  data, never interpolated shell source.
- Raw Restic `latest`, timestamps, filenames, resource creation order, and logs
  never select accepted recovery data.

## Phase 0: Finalize the contract

### Scope

- Finalize the two durability domains, v2 identity, canonical records, and
  atomic publication assumptions.
- Finalize immutable retention intent/result schemas and paths.
- Finalize exact filter, normalization, retry, projection, scheduled-backup,
  and explicit-action behavior.
- State the pre-release v2-only policy and fail-closed old-repository boundary.
- Keep Restic 0.18.1 in the project-owned immutable combined runner image and
  count every repository helper against shared runner capacity.

### Acceptance criteria

- No record is both immutable and state-transitioning.
- No open decision can alter destructive scope, retry ordering, or schema.
- Unsupported storage and repository formats fail closed explicitly.

## Phase 1: V2 identity and schemas

### Scope

- Implement typed source, scope, pipeline, commit, and maintenance identities.
- Implement the centralized v2 resolver and per-attempt ledger paths.
- Implement strict identity, initialization, commit, HEAD, lock, intent, and
  result records with canonical hashing and parsing.
- Implement typed snapshot tags and exact source-filter validation.
- Remove obsolete fixed maintenance records and schema-only legacy modes.

### Focused tests

- Canonical round trips and unknown/missing/noncanonical rejection.
- Stable hashes and one-byte mutation detection.
- Distinct source, maintenance, and attempt paths.
- Partial/duplicate/overlapping/incomplete retention-set rejection.
- HEAD-in-remove and changed-filter rejection.
- Traversal and symlink rejection.

### Acceptance criteria

- One package owns every repository path and durable record.
- The schema proves one exact destructive boundary.
- No legacy fallback remains reachable.

## Phase 2: Structured repository-state runner

### Scope

- Support strict inspect, initialize, commit, and retention requests/results.
- Carry exact accepted repository/HEAD proof, maintenance identity, attempt,
  policy, and prior-attempt result hash in retention requests.
- Generate and parse only the non-destructive structured dry-run plan.
- Create-only publish and classify intent/result ledgers.
- Enforce attempt ordering and immutable readback.
- Preserve one immutable Kubernetes Job contract for creation and resumption.

### Focused tests

- Strict request/result parsing and obsolete-result rejection.
- Job discovery rejection for any changed request, image, command, mount,
  credentials, policy, proof, maintenance ID, or attempt.
- Fault injection before/after intent and result publication and readback.
- Idempotent identical publication and contradictory-byte rejection.
- Deterministic absent, incomplete, terminal-success, terminal-failure, and
  contradictory reconstruction.
- Malformed, mixed-source, duplicate, grouped, and HEAD-removing dry-run plans
  publish no intent.

### Acceptance criteria

- The helper can safely authorize or resume one exact attempt.
- No success can omit intent identity and post-operation proof.
- No helper accepts arbitrary repository or metadata paths.

## Phase 3: Candidate, verification, and commit sequencing

**Status: Complete.** Review remediation is recorded in
[PHASE_3_REVIEW_REMEDIATION_PLAN.md](PHASE_3_REVIEW_REMEDIATION_PLAN.md).

- Candidate backup writes typed identity, captures an exact full snapshot ID,
  and performs no initialization, forget, or prune.
- Required verification restores and compares that exact candidate.
- Repository commit advances HEAD only for an accepted candidate.
- Source-PVC finalization cross-checks the same source, pipeline, commit,
  snapshot, and verification proof before cleanup.
- Restarts reconstruct repository stages without duplicating the candidate.

## Phase 4: Safe post-acceptance retention

### Scope

- Sequence automatic retention after successful PVC finalization and pipeline
  cleanup.
- Use the accepted commit as the deterministic automatic maintenance ID.
- Execute the sorted exact intent removal IDs in one policy-free forget
  invocation, then run prune separately even for a reconciled empty set.
- Publish success/failure results and project them separately to the PVC.
- Resume incomplete attempts; schedule attempt 2 only after a projected failed
  attempt 1.
- Replan attempt 2 under the unchanged action proof without changing attempt
  1, and reject changed HEAD.
- Implement retry exhaustion, disabled-source behavior, later
  scheduled-backup availability, deterministic action selection, and the
  explicit maintenance-only CLI contract.

### Focused tests

- Minimal daily/weekly policies cannot remove HEAD.
- Restarts before/after each forget, prune, result, projection, and cleanup
  boundary remain deterministic.
- Failure never revokes backup acceptance or reruns that accepted backup.
- Attempt 2 and explicit new action ordering are enforced.
- Empty removal, multiple actionable ledger, disabled PVC, changed HEAD, and
  terminal projection-conflict cases fail or complete exactly as specified.
- Terminal Job cleanup requires exact PVC projection.

### Acceptance criteria

- Every destructive command is authorized by one canonical immutable intent.
- HEAD remains exactly discoverable after reported success.
- Maintenance failure is visible without misreporting backup acceptance.

## Phase 5: Exact committed recovery

### Scope

- Replace raw-latest bootstrap and declarative selection with structured
  identity, HEAD, commit, repository-ID, snapshot, and tag validation.
- Implement the complete absent/initialized/committed/incomplete repository
  state matrix for empty and non-empty targets in normal and restore-only mode.
- Resolve declarative `latest` to exact HEAD before Restore Job creation.
- Resolve a hexadecimal selector by listing the exact typed source set and
  requiring one full matching ID; allow typed non-HEAD selection only as an
  explicit operator override.
- Add concrete read-only `repository-restore-resolve` and
  `repository-restore-validate` helper stages with strict source/repository/
  HEAD-snapshot/selected-snapshot proofs and shared-capacity reconstruction.
- Implement the exact resolve/validate success and fail-closed repository
  statuses; no error status may select a fallback snapshot.
- Atomically persist the canonical versioned restore request, request ID,
  repository/HEAD proof, selection kind, and full snapshot ID before Job
  creation; discovery must match the same bytes.
- Enforce the trigger/request-ID/pending-request matrix and reject partial,
  changed, replayed, or cross-operation requests.
- Reject any other non-terminal Pod mounting the target. Recheck target
  emptiness inside bootstrap restore immediately before mutation.
- Pass only a resolved full snapshot ID to restore runners and revalidate the
  original repository/HEAD/selected-snapshot proof in the validation stage
  before terminal success projection.
- Project an exact successful restore baseline separately from backup
  acceptance so the next backup can proceed only while that proof still
  matches current repository state.
- Preserve failed/possibly partial restore Jobs, requests, and triggers; require
  a fresh request ID for an operator-authorized retry.
- Fail old flat, missing, malformed, contradictory, or incomplete repository
  state without initialization or fallback selection.

### Acceptance criteria

- No automatic restore contains or resolves raw Restic `latest`.
- Cluster-loss recovery succeeds without source-PVC history when v2 records
  and external prerequisites are valid.
- Every ambiguity produces a specific no-mutation result.
- A successful bootstrap restore does not claim a new backup but supplies the
  exact source baseline required for the first post-recovery backup.
- Neither an old trigger nor failed partial restore can replay automatically.

## Phase 6: Integrated verification and documentation

Run the local Go test, vet, race, and diff gates. Extend minikube coverage for
fresh initialization, candidate-before-commit cluster loss, post-HEAD
pre-finalization restart, verification failure, retention interruption and
failure, separated formerly colliding sources, separated scopes, corrupt
records, unsupported old repositories, the complete repository/target
selection matrix, restore-request crash and replay boundaries, active-target
mount rejection, post-bootstrap backup authorization, and exact-ID recovery.
Inspect canonical files and exact Restic IDs rather than log text.

Update `DESIGN.md`, `IMPLEMENTATION.md`, `TESTING.md`, the AI-authored README
portion, and a recovery runbook without editing human-comment sections.

## Implementation checklist

### Contract and schemas

- [x] Dual durability domains and v2 identity finalized.
- [x] Immutable retention intent/result direction approved.
- [x] Exact filter, plan validation, retries, scheduled availability, and
  explicit action decided.
- [x] Pre-release v2-only policy approved.

### Core implementation

- [x] Central v2 locator and strict accepted-backup records implemented.
- [x] Candidate/verification/commit/PVC finalization sequencing implemented.
- [x] Per-attempt ledger paths, records, hashing, and validation implemented.
- [x] Exact retention request/result contract implemented.
- [x] Non-destructive dry-run normalization and ledger reconstruction
  primitives implemented.
- [x] Destructive retention and PVC projection implemented.
- [ ] Bootstrap and declarative latest restore exact HEAD.

### Verification and closeout

- [x] Phase 3 focused unit and reconstruction tests pass.
- [x] Design remediation repository-wide gates pass.
- [x] Expanded Phase 4 minikube retention suite passes.
- [ ] Exact-HEAD recovery drill passes.

## Progress log

| Date | Phase | Update | Evidence |
| --- | --- | --- | --- |
| 2026-08-02 | Planning | Repository-durable recovery direction approved | This document |
| 2026-08-02 | 0-2 | Initial identity, records, helper, and atomic commit foundation implemented; retention portions later reopened | `internal/repository`, `internal/repositorystate`, `internal/restic` |
| 2026-08-02 | 3 | Typed candidate, verification gate, atomic commit/HEAD, exact PVC finalization, and reconstruction completed | Phase 3 remediation plan and full Go/minikube evidence |
| 2026-08-02 | Design remediation | Reopened retention decisions, blocked Phase 4, selected immutable per-attempt intent/result ledger, and removed unreleased compatibility work | [DURABLE_RECOVERY_DESIGN_REMEDIATION_PLAN.md](DURABLE_RECOVERY_DESIGN_REMEDIATION_PLAN.md) |
| 2026-08-02 | 0-2 | Retention remediation completed; exact immutable planning and recovery contracts are implemented and Phase 4 is unblocked | Full Go, vet, race, diff, and minikube smoke evidence recorded in [DURABLE_RECOVERY_DESIGN_REMEDIATION_PLAN.md](DURABLE_RECOVERY_DESIGN_REMEDIATION_PLAN.md) |
| 2026-08-02 | 4-6 design audit | Closed deterministic maintenance identity/selection, exact destructive command, recovery-state matrix, durable restore request/replay, target-use safety, and post-bootstrap source-baseline decisions | [DURABLE_RECOVERY_REMAINING_DESIGN_AUDIT.md](DURABLE_RECOVERY_REMAINING_DESIGN_AUDIT.md) |
| 2026-08-02 | 4 | Exact intent-authorized forget/prune, immutable terminal results, deterministic automatic/explicit action selection, two-attempt recovery, exact PVC projection, disabled-PVC observation, and terminal cleanup completed | Full Go test/vet/race, ShellCheck, diff, and default minikube E2E suite |
