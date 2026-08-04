# Homelab S5 Runtime Completion Plan

**Status:** Approved execution supplement for completing S5 after the
interrupted runtime cutover.

## 1. Authority and scope

This document is incorporated by section 9 of
`docs/HOMELAB_SIMPLIFICATION_PLAN.md`. It replaces only the monolithic S5
ownership and execution sequence. The 17 S5 tasks in that plan remain the
acceptance criteria, and `docs/HOMELAB_DESIGN.md` remains the approved
behavioral contract.

This supplement does not reopen the frozen product contract, authorize E2E
work, or change the S6 through S8 sequence. A conflict with the homelab design
is a design issue and must be returned to the user rather than resolved by a
task agent.

## 2. Starting point and preserved draft

Continue on `design-simplification` from the committed S5 checkpoint
`8d54ee3`. Do not reset to an earlier S5 commit or to the S4R checkpoint
`09aaee2`.

There is no acceptable intermediate S5 commit to use as a partial baseline.
The first S5 commit performs the cutover and deletion, while each later commit
contains necessary corrections mixed with incomplete behavior. Resetting to
S4R would repeat the large deletion cutover and would require either a
temporary second runtime or another deliberately incomplete big-bang change.
The current checkpoint is buildable, already uses the final packages, and is
the better base for a controlled completion.

The exact interrupted worktree is preserved separately:

```text
branch: codex/s5-draft-backup-20260804
commit: 59b636c (wip: preserve interrupted S5 draft)
```

That commit contains:

- 588 lines of additional orchestrator tests and fixtures.
- A required VolumeSnapshot label representation correction.
- A package-global mutable polling interval intended to shorten tests.

Agents may inspect that commit with `git show` and port individual changes.
They must not cherry-pick it wholesale. In particular, the mutable package
global is not accepted, and the tests must be reorganized and balanced with
restore coverage before use.

The backup branch is a recovery and reference point. Do not rewrite, delete,
or build new work directly on it.

## 3. Coordinator reset

Use a fresh coordinator for S5A through S5E. The coordinator that managed the
interrupted S5 should provide the branch and document handoff and then stop.
The replacement coordinator starts without inheriting implementation
assumptions from the interrupted agent.

Before dispatching S5A, the new coordinator must:

1. Read `AGENTS.md`, `docs/HOMELAB_DESIGN.md`, the complete
   `docs/HOMELAB_SIMPLIFICATION_PLAN.md`, and this document.
2. Confirm that the current branch contains `8d54ee3` and the commit that added
   this supplement.
3. Confirm a clean worktree.
4. Record the reference branch and commit from section 2.
5. Run the S5A start gate:

   ```sh
   go test ./...
   go vet ./...
   git diff --check
   ```

6. Stop on a failed gate. Do not run Restic integration or E2E merely to
   compensate for an unexplained local failure.

The coordinator must use one fresh task agent for each of S5A through S5E,
strictly serially, using the model, reasoning effort, context isolation, and
handoff rules in section 2.1 of the main plan. Do not reuse the interrupted S5
agent or any new task agent for another task.

Give each task agent only its task ID, `AGENTS.md`,
`docs/HOMELAB_DESIGN.md`, the complete main simplification plan, and this
supplement. The supplement is required S5 context, not optional coordinator
background.

Each task agent should produce one final task commit only after its focused and
repository-wide checks pass. Do not accept a partial handoff followed by a
stack of repair commits. Follow-up instructions are allowed only before that
task is accepted and only within its defined scope.

## 4. Current draft disposition

Treat the eight existing S5 commits as an unaccepted but useful implementation
draft.

### 4.1 Retain and complete

- The deletion of `internal/pipeline`, `internal/repositorystate`, and obsolete
  pre-cutover files.
- The combined-binary inspection, backup-worker, and restore-worker dispatch.
- The direct finite orchestrator and concrete Kubernetes facade usage.
- Exact read-only inspection Job reconstruction and immutable validation.
- Backup `current-run`, exact snapshot-time recovery, baseline safety, resource
  preparation, and retained-worker foundations where contract tests confirm
  them.
- Explicit cleanup mode and the obsolete-concept deletion sweep.

### 4.2 Refactor before extending

- Split the 620-line orchestrator service into files organized by concrete
  lifecycle responsibility.
- Split the orchestrator tests into the same behavioral areas and keep shared
  fake-client fixtures in one helper file.
- Inject the clock, run-ID source, and polling interval through the
  `Orchestrator` value. Do not use mutable package globals.
- Make dispatch-capacity changes explicit and testable without creating a
  generic workflow or resource framework.
- Make terminal reconciliation return an explicit safe outcome so callers do
  not continue after evidence could not be consumed.

### 4.3 Replace

- The simplified image validator that accepts arbitrary mutable tags.
- The eight-value worker environment tuple and its one-case CLI test.
- The current restore orchestration, which lacks complete concurrency,
  terminal recovery, projection, and authorization behavior.
- Any test that encodes an implementation shortcut rather than an approved
  state transition.

## 5. S5A — Restore foundation contracts and detectors

**Owner:** One fresh foundation-remediation agent.

**Primary files:**

- `internal/config` and its tests.
- `cmd/backup-orchestrator/main.go` and its tests.
- The VolumeSnapshot builder and focused test under `internal/kube`.
- Only the narrow shared constants or concrete input types required to keep
  worker dispatch and parsing consistent.

**Tasks:**

1. Port the VolumeSnapshot label conversion from backup commit `59b636c` and
   add the smallest dynamic-client detector that fails without it.
2. Restore the accepted S1 final-configuration detectors from `09aaee2`,
   adapting them only to remove the compile-time legacy bridge that S5 has
   deleted.
3. Preserve the accepted combined-image contract: a valid digest, a semantic
   version tag, or exactly the documented local minikube image. Reject empty
   image names, arbitrary tags such as `dev`, `latest`, malformed digests, and
   noncanonical local exceptions.
4. Cover normal, restore-only, and cleanup mode parsing; conflicting modes;
   required intervals and worker deadline; namespace and environment
   trimming; cleanup-only validation; log level; help; and the absence of all
   obsolete flags.
5. Restore complete per-PVC retention override and exact restore snapshot-ID
   tests. Do not reintroduce deleted compatibility settings merely to reuse an
   old test.
6. Replace the positional eight-value result from `workerInput` with separate
   concrete backup and restore worker input parsing. Validate operation-specific
   fields and exact internal boolean and integer forms.
7. Add focused combined-binary routing tests for inspection, backup, and
   restore entrypoints without invoking `os.Exit` from a test.
8. Keep signal handling and Kubernetes client construction finite. Do not add
   an application framework or a second CLI package.

**Focused verification:**

```sh
go test ./internal/config ./internal/kube ./cmd/backup-orchestrator
go test ./...
go vet ./...
git diff --check
```

**Acceptance:** The accepted S1 contract is protected again, worker entrypoint
parsing is operation-specific, and the Kubernetes correction is isolated from
the later orchestration work.

## 6. S5B — Reorganize orchestration and finish capacity/inspection control

**Owner:** One fresh orchestration-foundation agent after S5A.

**Primary files:** All of `internal/orchestrator` and its tests. Changes to a
lower package must be reported as out of scope unless a compile-blocking defect
prevents this task.

**Required organization:** Use concrete files such as `service.go`,
`inventory.go`, `inspection.go`, `terminal.go`, `backup.go`, `restore.go`, and
`names.go`, with corresponding focused test files and one shared test-helper
file. Exact filenames may vary, but one monolithic service and one monolithic
test file are not an acceptable handoff.

**Tasks:**

1. Perform the structural split without changing the behavioral contract.
2. Put the clock, run-ID source, and polling interval on `Orchestrator` with
   production defaults supplied by `New`.
3. Inventory all managed backup workers, restore workers, and inspection Jobs
   before dispatch, including work whose source PVC is disabled or missing.
4. Count active work globally across the configured namespace scope. Terminal
   work consumes no capacity; uncertain observation reserves capacity or
   prevents dispatch at the narrowest safely identifiable scope.
5. Use one coherent inventory/budget view. A second inventory must refresh the
   budget rather than silently observing newly active work without counting
   it.
6. Prevent a PVC from receiving a new worker or inspection while any operation
   for it remains active or uncertain. Existing active work is still observed
   when the configured maximum has been reduced.
7. Reattach an exact active inspection. Consume, validate, and delete an exact
   terminal inspection before creating another. Recreate a stale request only
   when capacity remains.
8. Consume and delete terminal inspections for disabled or missing source PVCs
   using the request and immutable Job identity; do not leave them as
   indefinite history.
9. Make terminal worker reconciliation distinguish achieved milestones,
   known failure, and uncertain/unreadable evidence. An unreadable result must
   not be followed by deletion or replacement in the same invocation.
10. Continue safely independent PVCs after one PVC-specific failure, while a
    genuinely global capacity uncertainty remains fail-closed.
11. Do not introduce client-go-mirroring interfaces, untyped resource maps,
    reflection, or a generic workflow/state-machine engine.

**Required focused tests:**

- Active backup, active restore, and active inspection accounting.
- Active work for disabled and missing PVCs.
- Limits of zero remaining capacity and limits reduced below current activity.
- New activity observed during a refreshed inventory.
- Active, terminal, stale, duplicate, malformed, and uncertain inspections.
- Terminal inspections for disabled and missing PVCs.
- Unreadable terminal worker evidence preventing deletion and replacement.
- Independent PVC and namespace continuation where safety permits it.

**Focused verification:**

```sh
go test ./internal/orchestrator ./internal/kube
go test ./...
go vet ./...
git diff --check
```

## 7. S5C — Complete the backup lifecycle

**Owner:** One fresh backup-orchestration agent after S5B.

**Primary files:** Backup and terminal-finalization portions of
`internal/orchestrator` and their focused tests.

**Tasks:**

1. Validate every local backup milestone and PVC-specific override before
   dispatching an inspection or mutating Kubernetes state.
2. Resolve an existing `current-run` before baseline and due checks.
3. Finalize exactly one inspected `backup-complete` current-run with its Restic
   snapshot time, including when a worker result is absent.
4. Treat a current-run without a complete snapshot as incomplete work, clean
   only its exact owned artifacts, and permit at most one replacement for that
   PVC in the invocation.
5. Evaluate due-ness from no prior backup or restore baseline, elapsed global
   backup interval, or exact one-shot force authorization. Manual
   CronJob-derived invocation must remain an ordinary due/force poll.
6. Enforce the complete baseline table:
   - Absent repository plus no local baseline may initialize.
   - Absent repository plus a local backup or restore baseline fails.
   - Readable repository with complete backups plus a local baseline may back
     up when due.
   - Readable repository with a complete backup and no local baseline fails
     with restore-only guidance.
   - An ordinary readable empty repository is not an absent repository and is
     refused.
   - Unreadable, ambiguous, malformed, or contradictory inspection fails
     closed.
7. Atomically write a fresh `current-run` and consume a present force
   annotation before creating snapshot, clone, verification PVC, or worker.
   A failed exact patch creates nothing.
8. Create and wait for the VolumeSnapshot, read-only clone, optional
   verification PVC, and exactly one serial backup worker in that order.
9. Roll back all exact temporary artifacts after every pre-worker failure.
   Preserve `current-run` so the next invocation resolves the interrupted work
   through inspection.
10. Reattach active backup work and process terminal results. Project backup
    success even if verification, retention, prune, or the Job later failed.
11. Project verification and prune milestones only when their independent
    component succeeded. Never project diagnostic text.
12. Use the exact result snapshot time or the exact inspected current-run
    snapshot time. Never use PVC patch time, Job time, or `now`.
13. Delete terminal-run snapshot, clone, and verification resources regardless
    of component outcome. Retain the latest terminal worker Job/Pod until
    immediately before a safe replacement.
14. Ensure a terminal result that cannot be consumed is preserved until exact
    repository inspection makes backup recovery safe.

**Required transition tests:**

- Current-run absent, incomplete, and complete.
- Worker active, terminal success, terminal later-component failure, terminal
  backup failure, missing result, and invalid result.
- Every baseline-table row above.
- Due, not due, first backup, backup-after-restore, and force backup.
- Force patch success, mismatch, failure, and exact one-shot removal.
- Verification due/not due and prune due/not due values passed to the worker.
- Every resource-preparation failure and joined cleanup failure.
- Completion followed by an immediately due new backup in the same invocation.
- One replacement maximum and independent PVC continuation.

**Focused verification:**

```sh
go test ./internal/orchestrator ./cmd/backup-orchestrator
go test ./...
go vet ./...
git diff --check
```

## 8. S5D — Complete the restore-only lifecycle

**Owner:** One fresh restore-orchestration agent after S5C.

**Primary files:** Restore and restore-finalization portions of
`internal/orchestrator` and their focused tests.

**Tasks:**

1. Apply the S5B capacity result before consuming authorization, deleting
   retained history, or creating a restore worker. A terminal inspection does
   not permit a capacity bypass.
2. Use read-only inspection to select the newest complete snapshot by default
   or validate the exact requested full snapshot ID. Refuse absent, unreadable,
   ambiguous, incomplete, malformed, and foreign results.
3. Refuse every non-terminal Pod that mounts the restore target.
4. Treat a present non-empty authorization as exact one-shot state. Reject a
   value other than `true`, consume `true` with compare-and-patch after all
   nonmutating preflight checks and immediately before worker creation, and
   create no worker when the patch fails.
5. Consume the authorization even when the target later proves empty. Pass the
   consumed value to the restore worker; never reread it inside generated shell
   source.
6. Create one restore worker with the exact selected ID and only the NFS and
   target PVC mounts. The worker's pre-Restic empty-target validation is the
   enforcement point when authorization was absent.
7. Process a valid terminal success by atomically projecting the exact snapshot
   and completion time as the restore baseline. Read back that projection
   before conditionally clearing a matching snapshot override.
8. Do not clear a changed or newly added snapshot override.
9. A valid failed restore must not project a baseline. A replacement worker
   without fresh non-empty authorization must be incapable of issuing Restic
   restore against a partially populated target.
10. A terminal restore result that is missing, invalid, or otherwise cannot be
    consumed is uncertain evidence. Preserve its Job/Pod, return failure for
    that PVC, and do not delete or replace it automatically. Explicit managed
    cleanup remains the deliberate escape hatch. This fail-closed rule follows
    the invariant that success must be recorded durably before deleting the
    resources that could prove it.
11. Retain the most recent known terminal restore worker until immediately
    before a safe, capacity-authorized replacement.
12. Ignore force-backup in restore-only mode and do not create or clear backup
    `current-run` state.

**Required transition tests:**

- Default selection and full-ID rollback selection.
- Absent, unreadable, ambiguous, incomplete, and foreign repository results.
- Capacity unavailable before and after a terminal inspection is consumed.
- Active target mount and uncertain mount observation.
- Empty target without authorization.
- Non-empty target without authorization, including refusal before Restic.
- Authorization present on an empty target and on a non-empty target.
- Invalid authorization, compare-and-patch mismatch, patch failure, and exact
  one-shot consumption.
- Terminal success, known failure, partial failure, Job failure with a valid
  strongest result, missing result, and invalid result.
- Successful baseline projection, projection failure/readback failure, matching
  override removal, and changed override preservation.
- Independent PVC continuation.

**Focused verification:**

```sh
go test ./internal/orchestrator ./internal/kube ./cmd/backup-orchestrator
go test ./...
go vet ./...
git diff --check
```

## 9. S5E — Complete runtime acceptance and deletion audit

**Owner:** One fresh runtime-verification agent after S5D. It may correct only
small S5 integration defects exposed by its focused audit. A cross-package or
behavioral redesign must be returned to the owning task instead.

**Tasks:**

1. Map all 17 original S5 tasks to final code and named tests. No task may be
   accepted solely because a lower package has a unit test.
2. Test `Orchestrator.Run` in normal, restore-only, and explicit-cleanup modes,
   including namespace preparation, cleanup error aggregation, global capacity,
   and independent PVC failure aggregation.
3. Verify combined-binary inspection, backup, and restore dispatch; finite
   signal handling; Kubernetes client creation; concise operation-neutral
   failure logging; and aggregate exit status.
4. Confirm that no code uses `JOB_NAME`, creation time, raw `latest`, log text,
   or resource names as application state or exact result identity.
5. Confirm that all obsolete production files, tests, exports, flags,
   environment variables, scripts, and packages remain deleted.
6. Confirm no ignored compatibility tests, compile shims, dead exports, or
   commented-out alternate runtime survives.
7. Review the complete S4R-to-S5 net diff, not only the final task commit.
8. Return a final matrix containing each S5 task, its code location, its test,
   and the gate that proves it.

**Focused verification:**

```sh
go test ./internal/orchestrator ./cmd/backup-orchestrator
go test ./...
go vet ./...
git diff --check
```

**Deletion sweep:**

```sh
rg -n 'HEAD\.json|commitSha256|maintenanceId|writer\.lock|repository-state|repository-scope|bootstrap-probe|bootstrap-restore|restore-request-id|retention-maintenance|NeedsAttention|dry-run' \
  cmd internal
```

Every match must be required by the final homelab design. A historical comment,
unused compatibility export, or test-only legacy string is not automatically
acceptable.

Do not run `make e2e`, minikube, kubectl, or any substitute cluster workflow.

## 10. Handoff and commit discipline

Every S5A through S5E handoff must contain:

1. The single task commit and its parent.
2. Files added, changed, and deleted.
3. The task requirements mapped to named tests.
4. Exact focused and repository-wide commands run.
5. Any intentionally deferred requirement and why it belongs to a later task.
6. Any lower-layer defect or design ambiguity. The agent must not silently
   expand scope to resolve it.

The coordinator reviews the complete task diff and reruns the task's focused
gate before accepting it. Do not dispatch the next agent while the current
task has an unresolved follow-up or an uncommitted worktree.

Do not rewrite the existing S5 history during S5A through S5E. The preserved
backup branch must remain intact. After S5E is accepted, the coordinator may
ask the user whether the still-local S5 draft and completion commits should be
consolidated. No reset, rebase, squash, or force push is authorized by this
document.

## 11. Completion gate

S5 is complete only when:

- S5A through S5E are accepted in order.
- The final S5E 17-task matrix has no partial or unverified row.
- The repository-wide Go test and vet gates pass.
- The deletion sweep is clean after review.
- The worktree is clean.
- No E2E work was run or modified.

After this gate, return to the main simplification plan and dispatch S6 with a
fresh deployment agent. The S5 coordinator may continue coordinating S6
through S8 only if the user explicitly chooses that handoff; otherwise it
should stop after reporting the accepted S5 state.
