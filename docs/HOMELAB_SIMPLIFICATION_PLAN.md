# Homelab Simplification Execution Plan

## 1. Objective

Reshape the repository around the behavioral contract in
`docs/HOMELAB_DESIGN.md` and remove the pre-deployment architecture that is no
longer part of the product.

This is a clean cutover. Backwards compatibility, dual reads, dual writes,
repository migration, resource adoption, and preservation of pre-release test
fixtures are explicitly out of scope.

The implementation should become smaller by deleting obsolete protocols, not
by hiding them behind new interfaces or compatibility flags.

## 2. Change strategy

### 2.1 Prefer replacement over adaptation

- Introduce a small shared run contract first.
- Build the simple repository, worker, Kubernetes, and configuration pieces
  against that contract in parallel.
- Wire the new orchestration after those pieces compile independently.
- Delete old subsystems immediately after cutover instead of leaving dormant
  branches.
- Rebuild the integrated suite around a disposable cluster.

### 2.2 File ownership rule for parallel agents

Each task below owns an explicit set of files. During a parallel wave, only the
integration owner may edit shared wiring such as `service.go`, `main.go`, or
package-wide public interfaces. Other agents expose narrow functions and types
from their owned files and use fakes in focused tests until integration.

An agent that discovers a necessary edit outside its ownership reports it to
the integration owner rather than making a cross-workstream change.

## 3. Target package boundaries

The intended implementation has these concrete responsibilities:

- `internal/run`: run IDs, stable resource labels, decision annotations,
  retention policy values, and the structured worker result.
- `internal/config`: CLI/environment loading and validation.
- `internal/repository`: per-PVC path construction, Restic tags, full snapshot
  ID validation, and snapshot selection helpers.
- `internal/restic`: one serial backup worker and one restore worker, with
  direct Restic execution and structured results.
- `internal/kube`: concrete Kubernetes operations for discovery, snapshots,
  PVCs, workers, observation, minimal infrastructure, credentials, and
  explicit cleanup.
- `internal/orchestrator`: finite scheduling, restart classification,
  milestone projection, backup preparation, restore preparation, and
  aggregate exit status.
- `cmd/backup-orchestrator`: process wiring and worker subcommand dispatch.
- `jsonnet`: CronJob, RBAC, configuration rendering, and fixtures.

There is no repository-state subsystem and no general workflow framework.

## 4. Shared contracts to freeze first

### F0 — Establish the slim run contract

**Execution:** Sequential foundation task.

**Exclusive ownership:**

- New `internal/run/identity.go`
- New `internal/run/metadata.go`
- New `internal/run/result.go`
- New `internal/run/policy.go`
- Corresponding tests

**Deliverables:**

1. Run ID generation and validation.
2. Full lowercase 64-character Restic snapshot ID validation.
3. Operations limited to `backup` and `restore`.
4. Stable labels:
   - `backup.restic.io/managed-by`
   - `backup.restic.io/instance`
   - `backup.restic.io/run-id`
   - `backup.restic.io/source-pvc`
   - `backup.restic.io/operation`
   - A small resource-kind label if discovery requires it.
5. Decision annotations:
   - `current-run`
   - `last-backup-run`
   - `last-backup-completed-at`
   - `last-verification-completed-at`
   - `last-prune-completed-at`
   - `last-restore-snapshot`
   - `last-restore-completed-at`
   - `restore-snapshot`
   - `restore-allow-non-empty`
   - `force-backup`
   - Existing snapshot-class and retention override keys.
6. One typed worker result with independent fields for:
   - Backup completion and final current snapshot ID.
   - Verification attempted/succeeded/completed time.
   - Retention attempted/succeeded.
   - Prune attempted/succeeded/completed time.
   - Restore completion and selected snapshot ID.
   - Overall error/exit suitable for logs, not PVC projection.
7. Daily and weekly retention values with global defaults and per-PVC
   overrides.

**Contract decisions:**

- Repository root is exactly `<cluster-name>/<namespace>/<pvc>/` within the
  configured NFS-backed PVC. There is no additional application, repository,
  or metadata directory.
- One Pod performs backup, optional verification, retention, and due prune
  serially.
- Verification does not gate backup completion, but a due verification failure
  skips retention and prune for that invocation. Maintenance resumes after a
  later backup when verification is not due or succeeds.
- `current-run` is written before pipeline resource creation. A matching
  `backup-complete` run can be finalized after a crash even when the worker
  result was not written.
- The global backup interval and the worker-reported completion time determine
  when each PVC is due. The CronJob schedule is only a wake-up cadence.
- `force-backup=true` is consumed atomically with current-run creation and
  makes one backup due regardless of the interval calculation.

**Verification:**

```sh
go test ./internal/run
```

All parallel implementation tasks depend on F0.

## 5. Parallel wave 1: independent foundations

The following tasks can start concurrently after F0.

### C1 — Configuration and CLI model

**Area:** Configuration.

**Exclusive ownership:**

- `internal/config/config.go`
- `internal/config/config_test.go`
- Other files under `internal/config`

**Tasks:**

1. Remove repository scope; cluster name supplies the repository path and
   instance label.
2. Remove repository-state, explicit retention-maintenance, bootstrap,
   canonical restore-request, compatibility, and repository fault-injection
   settings.
3. Keep normal and restore-only modes.
4. Require full snapshot IDs for restore overrides.
5. Add worker active deadline and global prune interval.
6. Add a required positive global backup interval independent of the Cron
   wake-up schedule.
7. Keep maximum concurrent workers and default it to one.
8. Keep global daily/weekly retention defaults and per-PVC overrides.
9. Keep an optional global verification interval.
10. Require one immutable combined image setting.
11. Ensure dry-run or cleanup-only validation requires only inputs used by
    those modes.

**Focused verification:**

```sh
go test ./internal/config
```

### R1 — Repository path and tag primitives

**Area:** Restic repository identity.

**Exclusive ownership:**

- `internal/repository/locator.go`
- `internal/repository/tags.go`
- New `internal/repository/policy.go` if needed
- Focused repository tests

**Tasks:**

1. Replace the versioned locator with the direct per-PVC repository root.
2. Retain canonical path joining, traversal rejection, and path-component
   validation.
3. Remove layout versions, flat-layout compatibility, metadata directories,
   commit paths, initialization intents, maintenance paths, and writer-lock
   paths.
4. Implement stable project/source/run tags plus `backup-complete` and
   `verified`.
5. Provide helpers to:
   - Recognize project-owned snapshots.
   - Locate exactly one snapshot by stable run tag.
   - Select the newest `backup-complete` snapshot.
   - Recognize abandoned run-tagged candidates.
6. Keep full ID and run ID validation.

**Focused verification:**

```sh
go test ./internal/repository
```

Tests must include path collisions, traversal, malformed tags, duplicate run
matches, tag-induced ID replacement, and newest-complete selection.

### K1 — Worker, snapshot, and PVC Kubernetes facade

**Area:** Kubernetes data-path primitives.

**Exclusive ownership:**

- `internal/kube/jobs.go`
- `internal/kube/discovery.go`
- `internal/kube/ownership.go`
- `internal/kube/builders.go`
- `internal/kube/snapshots.go`
- `internal/kube/volumes.go`
- Corresponding tests

**Tasks:**

1. Stamp stable installation labels on all created resources.
2. Retain run/source/operation/resource labels for normal grouping.
3. List active and terminal workers by stable instance and source identity.
4. Observe the single Pod controlled by the exact worker Job UID.
5. Validate only the worker identity and mounts necessary to resume it; remove
   full script, environment, and historical stage reconstruction.
6. Add `activeDeadlineSeconds` and retain `backoffLimit: 0`.
7. Keep concrete VolumeSnapshot, clone PVC, verification PVC, wait, and delete
   operations.
8. Remove repository-helper, bootstrap-probe, verification-only, and
   retention-only Job kinds.

**Focused verification:**

```sh
go test ./internal/kube -run 'Job|Pod|Snapshot|Volume|Discovery|Ownership'
```

### K2 — Minimal NFS, credentials, and explicit cleanup

**Area:** Stable infrastructure and destructive maintenance.

**Exclusive ownership:**

- `internal/kube/infrastructure.go`
- `internal/kube/credentials.go`
- New `internal/kube/explicit_cleanup.go`
- Their tests

**Tasks:**

1. Implement only these NFS states:
   - Neither object exists: create the pair.
   - Both matching managed objects exist: validate export and relationship,
     then reuse.
   - Partial, unmanaged, stale, or incompatible pair: fail without repair.
2. Remove stale claim-UID repair, partial-pair creation, legacy label
   acceptance, binding surgery, and comparison of irrelevant defaulted fields.
3. Create the namespace credential when absent, update its password when the
   matching managed Secret exists, and refuse unmanaged collisions.
4. Select explicit cleanup targets by stable management and instance labels.
5. Re-read those labels before each deletion.
6. Delete workers, temporary PVCs, snapshots, credentials, NFS PVCs, and NFS
   PVs in dependency order.
7. Preserve NFS while any non-terminal Pod mounts the claim.
8. Never require the old NFS configuration to authorize cleanup.
9. Never delete repository directories or force finalizers.

**Focused verification:**

```sh
go test ./internal/kube -run 'Infrastructure|Credential|Cleanup|NFS'
```

### D1 — Deployment and RBAC rendering

**Area:** Jsonnet deployment.

**Exclusive ownership:**

- `jsonnet/backup.libsonnet`
- `jsonnet/main.jsonnet`
- Environment `main.jsonnet` configuration files
- Deployment-rendering tests or snapshots

**Tasks:**

1. Render cluster name without a separate repository scope.
2. Render backup interval, global retention defaults, verification interval,
   prune interval, maximum workers, worker deadline, and restore-only mode.
3. Remove explicit retention mode, bootstrap settings, obsolete recovery
   settings, and test-only durable-recovery controls.
4. Collapse multiple image settings into one required immutable combined
   image. Remove contradictory floating defaults.
5. Stamp stable installation labels on CronJob resources.
6. Keep `concurrencyPolicy: Forbid`.
7. Set the orchestrator Job template to `backoffLimit: 0` and
   `restartPolicy: Never`; later Cron wakes perform recovery.
8. Treat the Cron schedule as polling cadence and document that it should not
   exceed the backup interval.
9. Reduce RBAC after comparison with K1 and K2's final API calls. Expected
   removals include PV update and whole-PVC update. Keep only verbs actually
   exercised.
10. Preserve a retain-style NFS PV reclaim policy.

**Focused verification:**

```sh
TANKA_DANGEROUS_ALLOW_REDIRECT=true tk show jsonnet/environments/minikube \
  --ext-str imageTag=local
```

Inspect the rendered arguments, labels, image, history limits, reclaim policy,
and exact RBAC verbs.

### E1 — Disposable E2E harness foundation

**Area:** Integrated test infrastructure.

**Exclusive ownership:**

- `jsonnet/environments/minikube/run-e2e.sh`
- `jsonnet/environments/minikube/e2e/config.sh`
- `jsonnet/environments/minikube/e2e/common.sh`
- `jsonnet/environments/minikube/e2e/cluster.sh`
- New minimal suite entrypoint

**Tasks:**

1. Make the full suite recreate its dedicated minikube profile before setup.
2. Pass the explicit profile and context to every minikube and kubectl call.
3. Never modify the caller's current kube context.
4. Remove the bespoke historical resource scrub list, stale-PV patching,
   legacy fixture cleanup, and repository-record mutation helpers.
5. Preserve bounded diagnostics and explicit image-ID verification.
6. Leave scenario assertions for E2 after runtime integration.

**Focused verification:**

```sh
bash -n jsonnet/environments/minikube/run-e2e.sh \
  jsonnet/environments/minikube/e2e/*.sh
shellcheck -x jsonnet/environments/minikube/run-e2e.sh
```

## 6. Parallel wave 2: runtime behavior

Wave 2 begins after the necessary Wave 1 interfaces compile. Tasks remain
file-separated and may run concurrently.

### R2 — Serial Restic backup worker

**Depends on:** F0, R1, C1 configuration types.

**Exclusive ownership:**

- `internal/restic/job.go`
- `internal/restic/contract.go`
- `internal/restic/protocol.go`
- Embedded backup/verification/maintenance scripts, or a new focused Go worker
  implementation under `internal/restic`
- Corresponding tests

**Tasks:**

1. Remove repository-state, bootstrap-probe, separate verification, and
   retention-only contracts.
2. Prefer a small Go worker subcommand over a growing shell protocol when it
   materially simplifies exit-code handling and typed JSON output.
3. After the orchestrator proves no prior worker is active, run bounded stale
   Restic lock cleanup.
4. List and forget exact abandoned project/run candidates without
   `backup-complete`; do not prune solely for candidate cleanup.
5. Resolve the newest `backup-complete` full ID and pass it as the explicit
   parent.
6. Run backup with stable source and run tags.
7. Handle Restic exit statuses distinctly:
   - 0: validate and mark `backup-complete`.
   - 1: no completed backup.
   - 3: incomplete candidate, never completion.
8. Re-resolve exactly one full ID by run tag after every tag mutation.
9. When due, restore that exact current ID into the verification PVC, run the
   content/tree comparison, and add `verified` on success.
10. Skip retention and due prune when verification was due and failed. Leave
    their scheduling milestones unchanged so they are retried after a later
    backup whose verification is not due or succeeds.
11. Apply retention only to `backup-complete`, keep the current run, and avoid
    grouping by the `verified` tag.
12. Emit the independent component result even when the overall worker exits
    unsuccessfully.

**Focused verification:**

```sh
go test ./internal/restic ./internal/repository
```

Include real-Restic integration tests for exit 3, tag-induced ID changes,
explicit parent selection, abandoned candidate forgetting, and retention
filtering. Fake argv tests alone are insufficient for these boundaries.

### O1 — Milestone projection and artifact cleanup

**Depends on:** F0 worker result.

**Exclusive ownership:**

- `internal/orchestrator/finalization.go`
- `internal/orchestrator/cleanup.go`
- Focused tests for those files

**Tasks:**

1. Patch only achieved PVC milestones.
2. Write and clear `current-run` with exact compare-and-patch behavior.
3. Finalize backup completion even when the worker later reports verification,
   retention, or prune failure.
4. Recover the crash boundary where the exact current run already has one
   `backup-complete` snapshot but the PVC milestone is missing.
5. Remove generic attempt status, error text, repository proof, commit,
   acceptance, and maintenance annotations.
6. Always delete terminal-run snapshot, clone, and verification PVC.
7. Retain the most recent terminal Job/Pod and delete it immediately before its
   replacement is created.
8. Project the worker-reported backup completion time rather than finalization
   time so delayed crash recovery cannot postpone the next due backup.

**Focused verification:**

```sh
go test ./internal/orchestrator -run 'Final|Milestone|Cleanup'
```

### O2 — Active-worker inventory and scheduling

**Depends on:** F0 and the K1 discovery interface.

**Exclusive ownership:**

- `internal/orchestrator/inventory.go`
- `internal/orchestrator/scheduler.go`
- Their tests

**Tasks:**

1. Count only active backup and restore workers with matching instance labels.
2. Count active workers even when their source PVC is disabled or missing.
3. Reattach active work before dispatching new work.
4. Treat terminal Jobs as not consuming capacity.
5. Reserve capacity on uncertain observation; never start a second worker for
   the same PVC.
6. Permit at most one fresh replacement attempt per PVC per orchestrator
   invocation.

**Focused verification:**

```sh
go test ./internal/orchestrator -run 'Inventory|Schedul|Concurrent'
```

### O3 — Normal backup orchestration

**Depends on:** F0, C1, K1, R1, and the R2 worker interface.

**Exclusive ownership:**

- New `internal/orchestrator/backup_simple.go`
- New focused backup tests

**Tasks:**

1. Discover enabled PVCs and resolve global/per-PVC policy.
2. Enforce the no-baseline/existing-complete-repository safety rule.
3. Finalize current work before deciding whether another backup is due.
4. Compare the worker-reported last completion time with the global backup
   interval for each PVC.
5. Accept `force-backup=true` as a one-shot per-PVC override and consume it
   atomically with current-run creation.
6. Persist `current-run` before resource creation.
7. Prepare snapshot, clone, and optional verification PVC.
8. Create one worker.
9. Reattach an active worker.
10. Finalize a terminal worker or exact current-run completion.
11. Clean and replace partial preparation or failed/expired work in the same
   invocation.
12. Treat every manually created Job from the CronJob as a normal poll: back up
    only PVCs that are due or forced.
13. Never adopt a repository or automatically restore.

The task uses fakes for O1/O2/K1/R2 until integration. It must not edit
`service.go`.

**Focused verification:**

```sh
go test ./internal/orchestrator -run 'Backup|Baseline|CurrentRun|Replace'
```

### O4 — Restore-only orchestration and worker

**Depends on:** F0, C1, K1, R1, and Restic command primitives from R2.

**Exclusive ownership:**

- New `internal/orchestrator/restore_simple.go`
- Restore-specific worker code under a pre-agreed file in `internal/restic`
- New focused restore tests

**Tasks:**

1. Remove automatic bootstrap and adoption behavior.
2. Default to the newest `backup-complete` snapshot.
3. Accept only a full-ID override and require that snapshot to be
   `backup-complete` with the expected source tags.
4. Refuse active target mounts.
5. Require an empty target unless the explicit non-empty restore annotation is
   present.
6. Restore the exact full ID.
7. Project a successful restore baseline and clear restore-control annotations.
8. Do not automatically retry a possibly partial restore into a now non-empty
   target.

This task must not edit `service.go` or the backup worker's owned files.

**Focused verification:**

```sh
go test ./internal/orchestrator ./internal/restic -run 'Restore'
```

## 7. Integration wave

### I1 — Cut over top-level orchestration and CLI

**Execution:** One integration owner after Wave 2 interfaces are ready.

**Exclusive ownership during integration:**

- `internal/orchestrator/service.go`
- `internal/orchestrator/state.go`
- `internal/orchestrator/job.go`
- `internal/orchestrator/types.go`
- Remaining shared orchestrator helpers
- `cmd/backup-orchestrator/main.go`

**Tasks:**

1. Wire C1, K1, K2, R2, O1, O2, O3, and O4.
2. Replace the large phase model with four observable states:
   - No run artifacts.
   - Preparation artifacts only.
   - Worker active.
   - Worker terminal.
3. Keep operations limited to backup and restore.
4. Continue independent PVCs after a failure and aggregate a final nonzero
   result when any component failed.
5. Remove `JOB_NAME`-based ownership, pipeline identity, and scheduling logic,
   plus repository-state subcommand dispatch.
6. Preserve finite execution, signal handling, logging, and client creation.

**Focused verification:**

```sh
go test ./internal/orchestrator ./cmd/backup-orchestrator
```

### I2 — Delete obsolete subsystems and compatibility tests

**Execution:** One deletion owner after I1 compiles. Avoid parallel deletion
while other agents still edit the affected packages.

**Delete entirely:**

- `internal/repositorystate`
- Repository record, commit, HEAD, initialization-intent, maintenance-ledger,
  canonical hashing, and writer-lock implementations and tests
- Old repository lifecycle orchestration
- Canonical restore-request orchestration
- Explicit retention-maintenance orchestration
- Bootstrap probe and automatic restore scripts, stages, and tests
- Legacy pipeline phase/state implementations replaced by `internal/run`
- Legacy ownership compatibility and NFS repair tests
- Fault injection that exists only for removed repository transaction
  boundaries

**Remove configuration and metadata vocabulary:**

- `repository-scope`
- `repository-inspect`, `repository-initialize`, and `repository-commit`
- Restore resolve/validate helper stages
- `bootstrap-probe` and `bootstrap-restore`
- `retention-maintenance`, maintenance IDs, attempts, intents, and results
- `HEAD`, commit, acceptance-mode, repository-ID, canonical-hash, restore
  request, `NeedsAttention`, and generic last-attempt annotations
- Legacy resource label generations and upgrade boundaries

**Verification:**

```sh
rg -n 'HEAD\.json|commitSha256|maintenanceId|writer\.lock|bootstrap-probe|repository-scope|restore-request-id|repository-state' \
  cmd internal jsonnet
go test ./...
```

Every remaining match must be reviewed and justified; compatibility-only code
is not retained.

### I3 — Final deployment integration

**Depends on:** C1, D1, I1, and K2.

**Tasks:**

1. Reconcile Jsonnet flags with the final CLI.
2. Confirm one combined image contains the orchestrator and worker entrypoints.
3. Reduce RBAC from actual client calls rather than historical requirements.
4. Render and inspect normal, verification-enabled, restore-only, and cleanup
   configurations.
5. Ensure CronJob history and Job retention settings implement the agreed
   most-recent-Pod rule without a TTL controller deleting evidence early.

## 8. Parallel wave 3: tests and operator documentation

After I1 establishes the runtime, E2 and DOC1 can proceed concurrently.

### E2 — Rebuild integrated scenarios

**Area:** E2E behavior.

**Exclusive ownership:**

- Scenario files under `jsonnet/environments/minikube/e2e`
- Minikube fixture YAML
- E2E assertions in the suite entrypoint

**Delete or replace:**

- Recovery-matrix scenarios.
- Retention-ledger crash scenarios.
- Canonical identity/HEAD corruption scenarios.
- Restore-request replay scenarios.
- Bootstrap and prefix-selection scenarios.
- Dirty-cluster NFS repair scenarios.

**Required clean-cluster scenarios:**

1. Fresh backup creates one `backup-complete` snapshot, records its milestone,
   and cleans temporary storage.
2. Verification not due avoids restore churn.
3. Verification due restores the exact new snapshot, compares content/tree,
   adds `verified`, and updates the scheduling timestamp.
4. Verification failure leaves the backup complete and unverified, fails the
   invocation, skips retention/prune without advancing their milestones, and
   permits the next backup. A later eligible backup retries due maintenance.
5. Restic exit 3 leaves an unaccepted candidate that the replacement run
   forgets; deferred prune later reclaims data.
6. Crash after `backup-complete` but before PVC finalization recovers through
   `current-run`.
7. Finalizing an old run uses its worker completion time and starts one new
   backup in the same invocation when the global interval is already due.
8. A one-shot per-PVC force annotation starts an immediate backup, is consumed
   with current-run creation, and is not duplicated after interruption.
9. A manually created Job from the CronJob backs up only due or forced PVCs;
   it does not force the entire discovered set.
10. Active worker is reobserved; expired or terminal failed work is replaced in
   the same invocation.
11. Global retention and one per-PVC override both work; due prune is global and
   maintenance failure does not revoke backup completion.
12. Restore-only selects newest complete by default and an older complete
   snapshot by full ID.
13. Restore refuses active mounts and non-empty targets without the explicit
    override.
14. Normal mode refuses an existing repository without a local baseline.
15. NFS create/reuse, partial-pair refusal, incompatible-pair refusal, and no
    repair.
16. Explicit cleanup deletes matching-instance Kubernetes resources, preserves
    unmatched resources and active NFS mounts, and leaves NFS repository data.
17. A completed worker Job/Pod remains until its replacement is about to be
    created.

**Verification:**

```sh
bash -n jsonnet/environments/minikube/run-e2e.sh \
  jsonnet/environments/minikube/e2e/*.sh
shellcheck -x jsonnet/environments/minikube/run-e2e.sh
make e2e
```

The full suite recreates the dedicated profile. Package tests remain the
primary inner loop.

### DOC1 — Reset user and implementation documentation

**Area:** Documentation.

**Exclusive ownership:**

- `README.md`
- Implementation guide
- Testing guide
- Recovery guide
- Obsolete design and phase-plan files

**Tasks:**

1. Preserve every section explicitly marked as a human comment.
2. Rewrite AI-authored README sections around the simple installation,
   labeling, status, restore-only, and cleanup workflows.
3. Describe the final package boundaries and flags only after I1/I3 names are
   stable.
4. Replace recovery guidance with:
   - Recreate PVCs from the external manifest source.
   - Deploy restore-only mode.
   - Select newest complete or annotate a full snapshot ID.
   - Require empty targets unless deliberately overridden.
   - Return to normal mode after successful baselines are recorded.
5. Document focused package tests and the disposable-profile E2E suite.
6. Delete obsolete pre-release proposals, remediation plans, phase audits, and
   durable-recovery rollout documents.
7. Remove instructions for custom HEAD, commits, canonical JSON, writer locks,
   maintenance ledgers, bootstrap probing, automatic restore, adoption,
   prefix selection, and NFS binding repair.

**Documentation verification:**

```sh
rg -n 'HEAD\.json|commitSha256|maintenanceId|writer\.lock|bootstrap-probe|repository-scope|restore-request-id|stale claim|adopt' \
  README.md docs
```

Any remaining match must be an intentional statement that the behavior is
unsupported, not an operational instruction.

## 9. Concurrency map

| Wave | Tasks that may run concurrently | Barrier |
| --- | --- | --- |
| 0 | F0 only | Contract types, names, result schema, and repository path compile |
| 1 | C1, R1, K1, K2, D1, E1 | Each owned package passes focused tests or rendering |
| 2 | R2, O1, O2, O3, O4 | Worker and orchestration interfaces compile independently with fakes |
| Integration | I1, then I2; I3 may overlap I2 only outside shared files | Repository-wide Go build and focused tests pass |
| 3 | E2 and DOC1 | Final CLI and package names are stable |
| Final | One verification owner | All local, render, static, and clean-cluster gates pass |

Suggested agent assignments should follow task IDs exactly. If fewer agents are
available, combine tasks only when their file ownership does not overlap.

## 10. Final verification gates

### 10.1 Local correctness

```sh
go test ./...
go vet ./...
go test -race ./...
```

### 10.2 Shell and deployment correctness

```sh
bash -n jsonnet/environments/minikube/run-e2e.sh \
  jsonnet/environments/minikube/e2e/*.sh
shellcheck -x jsonnet/environments/minikube/run-e2e.sh
TANKA_DANGEROUS_ALLOW_REDIRECT=true tk show jsonnet/environments/minikube \
  --ext-str imageTag=local
```

### 10.3 Obsolete-concept sweep

```sh
rg -n 'HEAD\.json|commitSha256|maintenanceId|writer\.lock|repository-state|repository-scope|bootstrap-probe|bootstrap-restore|restore-request-id|retention-maintenance|NeedsAttention' \
  cmd internal jsonnet README.md docs
```

Review all matches. Removed runtime concepts must not survive in dead code,
fixtures, flags, or user instructions.

### 10.4 Integrated behavior

```sh
make e2e
```

The run must start from a recreated dedicated minikube profile, verify the
loaded image ID, preserve the first failure for diagnostics, and complete the
full simplified scenario set once.

## 11. Completion criteria

The simplification is complete when:

- Only normal backup, explicit restore-only, dry-run, and explicit Kubernetes
  cleanup modes remain.
- Restic tags are the sole repository-side workflow markers.
- No custom repository metadata or locking protocol remains.
- No automatic restore or adoption behavior remains.
- Failed or incomplete work cannot block later scheduled backups indefinitely.
- Backup due-ness is based on a global interval and the original worker
  completion time, not CronJob identity or delayed finalization time.
- The CronJob is a finite polling mechanism and manual CronJob-derived Jobs do
  not force every PVC.
- A per-PVC force annotation safely creates one immediate backup.
- Backup completion remains truthful when verification or maintenance fails.
- A due verification failure skips retention and prune without revoking the
  backup or blocking later backup and maintenance attempts.
- Global retention defaults and per-PVC overrides work.
- Prune cadence is global and best-effort.
- Infrastructure behavior is create, minimally validate, use, or explicitly
  clean up—never repair.
- Explicit cleanup relies on stable labels and never deletes repository data.
- The package test suite and disposable-cluster E2E suite pass.
- Operator documentation describes only the simplified product.
