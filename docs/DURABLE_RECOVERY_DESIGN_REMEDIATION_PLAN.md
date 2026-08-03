# Durable Recovery Design Remediation Plan

## Purpose and status

This plan repairs an incomplete Phase 0 decision in the repository-durable
recovery design before Phase 4 implements destructive retention. It also
removes backward-compatibility work that is unnecessary while the project is
pre-release and has no consumers or repositories whose current recovery
schemas must be preserved.

**Status: Complete.** The corrected contract, immutable ledger schemas,
repository-state helper boundary, compatibility removal, and closeout evidence
are complete. Phase 4 is unblocked but remains separate implementation work.

The approved behavioral contract remains [DESIGN.md](DESIGN.md). The rollout
plan remains
[REPOSITORY_DURABLE_RECOVERY_PLAN.md](REPOSITORY_DURABLE_RECOVERY_PLAN.md).
Those documents must be corrected by this remediation before implementation
resumes; the contradictory retention text in the current design is not an
implementation specification.

## Why remediation is required

The original durable recovery plan deliberately assigned the exact retention
status, retry, and PVC projection decisions to Phase 0. Commit `11f8519`
marked Phase 0 complete while introducing all of the following at once:

- one fixed `metadata/maintenance/retention-<commit-id>.json` path;
- a record whose status can be `planned`, `succeeded`, or `failed`;
- retry attempts limited to 1 or 2; and
- a blanket rule that maintenance records are immutable and create-only.

Those rules cannot represent either `planned -> terminal` or attempt 1 followed
by attempt 2. Phase 2 then implemented only idempotent create-only publication
of the `planned` record and tested only repetition of the same attempt. It did
not implement or test a terminal transition, retry transition, destructive
plan identity, or later explicit maintenance action.

The current schema is also insufficient even if made mutable. It does not name
the retention policy, expected HEAD generation and hash, normalized dry-run
plan, exact snapshot removal set, or post-maintenance HEAD proof. Therefore it
cannot prove which destructive action was approved or safely reconstruct that
action after interruption.

This is a Phase 0 design-finalization defect, not a defect in Phase 3 backup
acceptance. Repository identity, immutable commits, atomic HEAD replacement,
candidate verification, and source-PVC finalization remain valid.

## Pre-release compatibility policy

There is no backward-compatibility requirement for this remediation or for the
repository-durable recovery rollout as a whole.

- No released consumer depends on the current repository record, helper
  request/result, path, or annotation contracts.
- No migration, dual-read, dual-write, downgrade, or deprecation window is
  required for incomplete pre-release retention formats.
- Existing schema-only types and planning-only helper behavior may be deleted
  or replaced directly.
- Tests and local development artifacts are not compatibility commitments.
- If a local repository contains an obsolete maintenance record, it may be
  discarded together with that development repository rather than migrated.
- Unrelated accepted-backup identity, commit, and HEAD records should remain
  unchanged unless this remediation finds a separate correctness defect.
- Active Phase 3 Kubernetes evidence must remain safely reconstructable while
  code is edited; this is an implementation-safety requirement, not a public
  compatibility promise.

The same policy removes the need for legacy flat-repository registration,
compatibility acceptance modes, downgrade gates, and a later compatibility
retirement phase. Workstream 1 must simplify the original durable recovery
plan and approved design accordingly before more legacy support is built.

## Scope boundaries

### In scope

- Reopen the retention-specific portions of Phases 0 through 2.
- Replace the fixed mutable-state-shaped maintenance record with immutable
  intent and result records.
- Separate accepted backup commit identity, retention maintenance identity,
  and retry attempt identity.
- Finalize exact retention policy, plan, execution, interruption, retry, and
  explicit-action semantics.
- Replace the planning-only repository-state request/result contract.
- Add canonical schemas, validation, paths, and crash-boundary tests needed by
  Phase 4.
- Remove unneeded legacy compatibility and migration requirements from the
  durable recovery design and plan.
- Remove already implemented schema-only compatibility code when it has no
  current non-legacy consumer.
- Keep Phase 4 blocked until every remediation gate passes.

### Out of scope

- Enabling destructive `forget` or `prune` execution.
- Sequencing retention after normal pipeline cleanup.
- Implementing PVC retention-result projection and scheduled retry dispatch.
- Implementing exact-HEAD restore from Phase 6.
- Changing the accepted-backup commit or HEAD semantics without a newly found
  correctness reason.
- Preserving obsolete local repositories or helper Jobs through migration.
- Editing any documentation section labeled as a human comment.

The first three excluded retention items remain Phase 4 work. This remediation
must leave them with a complete, implementable contract and tested foundation.

## Approved retention record direction

Use an append-only maintenance ledger. Every automatic or explicit retention
action has one generated `maintenanceId`. Each allowed automatic attempt has
one immutable intent and, when the attempt reaches a caught terminal outcome,
one immutable result.

```text
metadata/maintenance/retention/<maintenance-id>/
├── attempt-1-intent.json
├── attempt-1-result.json
├── attempt-2-intent.json
└── attempt-2-result.json
```

The absence of an intent means the attempt never crossed the destructive
authorization boundary. An intent without a result means the attempt is
incomplete. A result is terminal for that attempt. No maintenance record is
ever replaced.

### Identity rules

- `commitId` identifies the exact accepted backup selected by HEAD when the
  maintenance action is authorized.
- `maintenanceId` identifies one automatic or operator-requested maintenance
  action and uses the existing pipeline-ID lexical format while remaining a
  distinct type.
- `attempt` is 1 or 2 within one automatic maintenance action.
- An incomplete attempt resumes with the same maintenance ID and attempt.
- A caught first-attempt failure may create attempt 2 on the next scheduled
  run only after the first result is projected to the PVC.
- A second failure ends automatic retries for that maintenance action.
- A later explicit maintenance request gets a new maintenance ID and begins at
  attempt 1. It never overwrites or resets the failed automatic action.

### Immutable intent

Phase 0 must finalize a canonical concrete intent containing at least:

- record version;
- repository scope, namespace, and PVC;
- maintenance ID and attempt;
- exact HEAD generation, commit ID, canonical commit hash, and full snapshot
  ID;
- resolved `keepDaily` and `keepWeekly` policy;
- the exact complete typed snapshot filter;
- sorted full IDs of every snapshot considered by the plan;
- sorted full IDs selected to keep;
- sorted full IDs selected to remove; and
- canonical start timestamp.

Validation must prove:

- all IDs are full 64-character lowercase Restic IDs;
- considered, kept, and removed sets contain no duplicates;
- kept and removed sets are disjoint and their union equals the considered set;
- the exact HEAD snapshot is considered and kept;
- the exact HEAD snapshot is absent from the removal set;
- every considered snapshot has exactly the expected typed source tags;
- the policy has non-negative values and is not all zero; and
- source, commit, HEAD proof, maintenance ID, and attempt agree with the
  structured helper request.

The raw Restic JSON is input evidence, not a durable public record. The helper
must parse it into this normalized plan before publishing the intent. Canonical
intent bytes are the durable authorization for the exact removal set.

### Immutable result

Phase 0 must finalize a canonical concrete result containing at least:

- the same record and source identity;
- maintenance ID, commit ID, and attempt;
- `succeeded` or `failed` status;
- the matching intent SHA-256;
- canonical completion timestamp;
- bounded printable error text, null on success;
- Restic repository ID; and
- post-operation HEAD generation, commit hash, snapshot ID, and whether the
  exact HEAD snapshot was successfully rediscovered.

A successful result requires exact post-operation identity and discoverability
proof. A failed result records the strongest proof obtained and may report that
post-operation discovery was uncertain. An uncertain observation is never
reported as success.

If the helper process is killed or loses the ability to publish a canonical
result, the missing result represents incompleteness. It must not fabricate a
failed terminal record from partial knowledge.

## Approved execution and recovery semantics for Phase 4

The corrected design must require Phase 4 to follow this order:

1. Read and validate repository identity, HEAD, selected commit, repository ID,
   exact HEAD snapshot, and its typed tags.
2. Resolve and validate the PVC retention policy before creating a maintenance
   Job.
3. Request Restic's structured dry-run plan with one conjunctive filter that
   requires the complete typed source identity.
4. Strictly parse and normalize the plan. Reject malformed output, duplicate or
   partial IDs, unexpected groups, mixed identity, or any unaccounted snapshot.
5. Prove the removal set excludes HEAD and the keep set includes HEAD.
6. Under the repository writer lock, revalidate the same exact HEAD and publish
   the immutable intent.
7. Forget only the full snapshot IDs named by that intent. Do not rerun the
   retention policy as the destructive command.
8. Run prune only after the exact forget set is reconciled.
9. Re-read repository identity, HEAD, commit, repository ID, and the exact HEAD
   snapshot.
10. Publish the immutable result, release the writer lock, project the terminal
    outcome to the source PVC, and only then delete the terminal Job.

On resumption of an intent without a result:

- revalidate the intent and exact current HEAD;
- treat an intended removal ID that is already absent as already forgotten;
- require every still-present intended removal snapshot to retain the exact
  expected typed identity before removing it;
- never add a newly discovered snapshot to the stored removal set;
- reconcile the stored removal set, rerun prune, and revalidate HEAD; and
- publish one terminal result if execution reaches a caught terminal outcome.

An unresolved writer lock continues to fail closed and requires the separately
defined ownership-aware repair operation. Repair never authorizes a different
plan or a new removal set.

## PVC projection and retry decisions Phase 4 must implement

The source PVC projects the latest attempted maintenance action separately from
accepted backup fields. Final names may be adjusted during the contract edit,
but the projection must include:

- last retention maintenance ID;
- last retention commit ID;
- last retention attempt number;
- last retention start/completion timestamp;
- last retention status;
- last retention intent hash; and
- last retention error when failed.

Rules:

- Retention never changes or removes `last-backup-*` acceptance fields.
- A first terminal failure makes the run fail and causes the next scheduled run
  to dispatch attempt 2 before creating another backup for that PVC.
- An incomplete attempt resumes the same attempt and never consumes the retry.
- A second terminal failure stops automatic retries for that maintenance ID,
  remains visibly failed, and does not revoke the accepted backup.
- Scheduled backup availability after a second failure and the operator entry
  point for a later explicit maintenance action must be decided explicitly in
  `DESIGN.md`; Phase 4 may not infer either behavior while coding.
- A terminal Job is deleted only after its exact result is projected.
- A PVC/repository/job contradiction becomes `NeedsAttention` and performs no
  retention mutation.

The scheduled-backup and explicit-action decision is intentionally a remaining
Phase 0 remediation gate. It must be closed before Workstream 1 completes.

## Workstream tracking

Use only `Not started`, `In progress`, `Blocked`, and `Complete`.

| Workstream | Description | Dependencies | Status | Evidence |
| --- | --- | --- | --- | --- |
| 0 | Reopen the affected phases and capture the baseline | None | Complete | Baseline commands all passed; inventory recorded below |
| 1 | Correct and simplify the approved design and rollout plan | 0 | Complete | `DESIGN.md`; `REPOSITORY_DURABLE_RECOVERY_PLAN.md` |
| 2 | Replace maintenance paths and canonical schemas | 1 | Complete | `internal/repository`; canonical/hash/path tests |
| 3 | Replace repository-state retention request/result contracts | 2 | Complete | `internal/repositorystate`; `internal/restic`; strict request/result and discovery tests |
| 4 | Add ledger publication and reconstruction primitives | 2, 3 | Complete | Ledger classification, attempt ordering, publication/readback fault tests |
| 5 | Remove obsolete compatibility scaffolding | 1 | Complete | V2-only locator; legacy modes/statuses/collision inventory and raw compatibility tags removed |
| 6 | Focused verification and documentation closeout | 3, 4, 5 | Complete | Focused and repository-wide Go gates, race detector, diff check, and full minikube smoke suite pass |

### Recorded baseline and removal inventory

Before production edits, the following baseline passed on 2026-08-02:

- `go test ./internal/repository ./internal/repositorystate ./internal/restic`
- `go test ./internal/pipeline ./internal/orchestrator`
- `go test ./...`
- `go vet ./...`
- `go test -race ./...`
- `git diff --check`

The removal inventory covered the fixed maintenance path and
`RetentionMaintenance`/`StatusRetentionPlanned` implementation in
`internal/repository`, `internal/repositorystate`, and `internal/restic`; the
registered-legacy layout, collision inventory, acceptance/identity/
verification variants, and inspection status in those packages; raw
namespace/PVC compatibility tags in the candidate script; and migration,
registration, compatibility-release, downgrade, and retirement requirements
in `DESIGN.md`, `IMPLEMENTATION.md`, `TESTING.md`, and the original rollout
plan. Kubernetes resource upgrade boundaries and NFS pair compatibility are
unrelated ownership safeguards and remain intact.

## Workstream 0: Reopen and baseline

### Changes

1. Mark Phases 0 through 2 as reopened for retention remediation.
2. Mark Phase 4 blocked on this plan.
3. Preserve Phase 3 as complete unless an independent acceptance defect is
   found.
4. Record the baseline results of:

   ```sh
   go test ./internal/repository ./internal/repositorystate ./internal/restic
   go test ./internal/pipeline ./internal/orchestrator
   go test ./...
   go vet ./...
   go test -race ./...
   git diff --check
   ```

5. Inventory all code and documentation that mentions fixed-path retention
   records, `StatusRetentionPlanned`, legacy layouts, legacy registration,
   compatibility releases, migrations, or downgrade gates.

### Acceptance criteria

- The rollout cannot report the defective retention contract as finalized.
- Phase 4 cannot begin accidentally while remediation is incomplete.
- The baseline and complete removal inventory are recorded before code changes.

## Workstream 1: Correct the behavioral contract

Update `DESIGN.md` and `REPOSITORY_DURABLE_RECOVERY_PLAN.md` before production
code.

1. Replace the fixed retention record with the immutable ledger described
   above.
2. Define the exact intent/result schemas and canonical field order.
3. Define maintenance ID generation, Job naming, attempt sequencing, incomplete
   resumption, first-failure retry, second-failure behavior, and explicit later
   maintenance behavior.
4. Define the exact Restic dry-run filter and normalized-plan validation.
5. Define exact-ID destructive execution and post-prune HEAD proof.
6. State that maintenance records are audit and reconstruction evidence, not
   Kubernetes ownership authority or recovery-selection authority.
7. Remove legacy registration, legacy acceptance modes, dual-layout migration,
   rollback windows, downgrade gates, and compatibility/retirement phases that
   exist only for hypothetical consumers.
8. Simplify later phases so new v2 typed repositories are the only automatic
   repository format supported by the unfinished product.
9. Preserve a clear failure for any unexpected old or flat repository rather
   than implementing registration or migration.

### Acceptance criteria

- No record is described as both immutable and state-transitioning.
- Every destructive command is authorized by one immutable exact plan.
- Every crash point has one unambiguous old, incomplete, or terminal state.
- Automatic retry and explicit later maintenance are both representable.
- The design and rollout plan contain no backward-compatibility work for
  unreleased formats.
- Phase 4 has no open decision that can change record compatibility, lifecycle
  ordering, or destructive scope.

## Workstream 2: Replace paths and schemas

### Production changes

1. Replace the fixed maintenance filepath with typed ledger path constructors.
2. Add a distinct validated maintenance ID type.
3. Replace `RetentionMaintenance` with concrete immutable intent and result
   records matching the approved schemas.
4. Add canonical plan-set validation and stable intent hashing.
5. Delete obsolete planned/succeeded/failed single-record parsing.
6. Do not add compatibility readers or migration code.

### Focused tests

- Canonical round trips for intent and success/failure result records.
- Rejection of unknown, duplicate, missing, noncanonical, and unsupported
  fields.
- Rejection of partial IDs, duplicate IDs, overlapping keep/remove sets,
  incomplete unions, and HEAD in the removal set.
- Stable intent hashes and one-byte mutation detection.
- Distinct paths for maintenance IDs and attempts.
- Path traversal and symlink rejection for every ledger path.
- Direct rejection of the obsolete fixed record shape.

### Acceptance criteria

- One package owns every maintenance path and canonical record.
- Every published record is immutable and create-only.
- The schema itself proves the exact destructive boundary.

## Workstream 3: Replace helper contracts

### Production changes

1. Replace the current retention input with the exact accepted commit/HEAD
   proof, maintenance identity, attempt, policy, and expected ledger state.
2. Replace `retention-planned` with structured outcomes that distinguish at
   least plan rejection, incomplete resumption, terminal success, terminal
   failure, and contradiction.
3. Carry the exact intent hash and post-operation HEAD proof in terminal
   results.
4. Keep repository-state inputs canonical and fixed-path; never accept an
   arbitrary repository or ledger path.
5. Update the canonical Job/discovery contract so creation and resumption use
   the same request definition.
6. Replace request/result versions directly where clearer; no compatibility
   decoder is required.

### Focused tests

- Strict canonical parsing for every retention request/result outcome.
- Discovery rejects changed policy, HEAD proof, maintenance ID, attempt,
  image, command, mount, credential reference, or request bytes.
- Non-retention helper stages remain internally consistent after any direct
  request-version replacement.
- Obsolete planning-only results are rejected.

### Acceptance criteria

- A helper Job has every input needed to authorize or resume one exact attempt.
- No helper result can report success without the exact durable intent and
  post-operation proof.
- No compatibility branch obscures the active contract.

## Workstream 4: Ledger publication and reconstruction primitives

This workstream builds the non-destructive repository-state foundation used by
Phase 4. It does not run Restic forget or prune.

### Production changes

1. Publish an intent create-only and require exact canonical readback.
2. Publish one terminal result create-only and require it to hash the exact
   intent.
3. Classify a maintenance directory as absent, intent-only/incomplete,
   terminal-succeeded, terminal-failed, or contradictory.
4. Enforce attempt ordering: attempt 2 requires a valid failed attempt-1 result;
   terminal attempts cannot be reopened.
5. Reject unexpected files, multiple results, skipped attempts, changed source,
   changed commit, changed policy, or changed maintenance identity.
6. Add fault injection before and after each publication and readback boundary.

### Focused tests

- Repeated identical intent/result publication is idempotent.
- Contradictory bytes never replace an existing record.
- A crash before intent leaves no authorized mutation.
- A crash after intent is classified incomplete.
- A crash after result publication is classified terminal after readback.
- Attempt 2 cannot start after success, incompleteness, or a missing attempt-1
  result.
- An explicit new maintenance ID does not alter prior audit records.

### Acceptance criteria

- Crash state is represented by file presence, never inferred by timestamp.
- No normal transition overwrites repository metadata.
- Phase 4 can resume an incomplete exact plan without inventing new removals.

## Workstream 5: Remove obsolete compatibility scaffolding

After Workstream 1 identifies the exact removal set:

1. Remove unused legacy layout and registration record variants.
2. Remove legacy acceptance and snapshot-identity modes that exist only for the
   unimplemented migration path.
3. Remove collision inventory, registration CLI plans, downgrade gates, and
   compatibility-only tests when they have no remaining non-legacy caller.
4. Remove gated legacy raw-`latest` recovery fixtures when Phase 6 replaces
   recovery selection; do not enable them in the interim.
5. Keep fail-closed diagnostics for unexpected repository state concise and
   actionable.

### Acceptance criteria

- The code and docs describe one unfinished-product repository contract, not a
  compatibility matrix.
- No deleted compatibility type remains reachable through a generic fallback.
- Phase 3 typed-v2 backup acceptance remains unchanged and fully tested.

## Workstream 6: Verification and closeout

### Required verification

Run narrow checks first, followed by all repository gates:

```sh
gofmt -w <changed-go-files>
go test ./internal/repository ./internal/repositorystate ./internal/restic
go test ./internal/pipeline ./internal/orchestrator
go test ./...
go vet ./...
go test -race ./...
git diff --check
```

Run the relevant minikube smoke scenario only if the remediation changes live
Kubernetes Job specifications or reconstruction behavior. Follow the explicit
profile/context and first-failure preservation rules in `AGENTS.md`.

### Documentation closeout

- Update `DESIGN.md` with the corrected approved contract.
- Update `IMPLEMENTATION.md` with the exact implemented remediation boundary.
- Update `TESTING.md` with ledger and helper-contract change detectors.
- Update the original durable recovery plan topology, checklist, and progress
  log.
- Do not mark Phase 4 unblocked until all focused and repository-wide checks
  pass.

### Completion gate

This remediation is complete only when:

- all remaining Phase 0 retention decisions are explicit;
- fixed-path mutable-state-shaped maintenance records are gone;
- immutable intent/result schemas and paths are implemented and fault-tested;
- the repository-state retention contract can carry one exact safe plan;
- incomplete and terminal attempt states reconstruct deterministically;
- obsolete compatibility requirements and scaffolding are removed;
- Phase 3 accepted backup behavior remains unchanged; and
- all required verification passes.

## Suggested reviewable commit sequence

1. **Contract correction:** approved design, rollout-plan simplification, and
   removal inventory.
2. **Immutable ledger schemas:** paths, IDs, intent/result records, validation,
   hashing, and focused tests.
3. **Helper contract replacement:** requests, results, Job discovery, and
   protocol tests.
4. **Ledger state mechanics:** create-only publication, reconstruction,
   attempt ordering, and fault injection.
5. **Compatibility removal:** delete unused legacy schema and planning surface.
6. **Closeout:** documentation, full verification, and Phase 4 unblock.

## Progress log

| Date | Workstream | Status | Update | Evidence / handoff |
| --- | --- | --- | --- | --- |
| 2026-08-02 | Planning | Complete | Traced the retention contradiction to the combined Phase 0/1 completion, selected immutable per-attempt intent/result records, and removed backward compatibility as a project requirement | This document; commits `08a28c5`, `11f8519`, `e57bf4b`, and `2ff45fe` |
| 2026-08-02 | 0-6 | Complete | Corrected the approved contract; implemented canonical per-attempt intent/result schemas, exact dry-run requests, ledger reconstruction and publication, and removed obsolete compatibility scaffolding | Focused package tests, `go test ./...`, `go vet ./...`, `go test -race ./...`, and `git diff --check` passed |
| 2026-08-02 | Closeout | Complete | Verified Phase 3 behavior and live reconstruction remained intact; Phase 4 is unblocked without implementing destructive retention | Full `make e2e` run against `restic-e2e-test` completed successfully |
