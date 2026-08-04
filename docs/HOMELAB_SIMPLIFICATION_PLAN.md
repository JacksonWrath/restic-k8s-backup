# Homelab Simplification Execution Plan

**Status:** Approved and in progress. S0 through S4R are complete. S5 is
paused at its committed cutover checkpoint and must be completed through the
approved supplement in `docs/HOMELAB_S5_COMPLETION_PLAN.md`.

## 1. Objective

Reshape the repository around the behavioral contract in
`docs/HOMELAB_DESIGN.md` and remove the pre-deployment architecture that is no
longer part of the product.

This is a clean cutover. The final implementation does not retain backwards
compatibility, dual reads, dual writes, repository migration, resource
adoption, or pre-release fixtures. It becomes smaller by deleting obsolete
protocols rather than hiding them behind adapters or compatibility flags.

The supported operating modes are:

- Normal backup.
- Explicit restore-only.
- Explicit managed-resource cleanup.

Dry-run mode is removed.

## 2. Execution model

### 2.1 Serial agent handoffs

Run the tasks below strictly in order. Use one fresh sub-agent for each task so
its implementation context is isolated from the main coordination thread, but
never run two implementation agents at the same time.

- Create every task agent with the `gpt-5.6-terra` model and high reasoning
  effort. Spawn it with `fork_turns="none"` so the model override is valid and
  the agent receives only the repository documents named below rather than the
  coordinator's conversation history.
- Never assign one sub-agent to more than one task. A task agent may receive
  follow-up instructions only while completing its current task; after its
  handoff is accepted, do not reuse it for implementation, review, remediation,
  or a later task.
- Give the agent only its task ID, this plan, `docs/HOMELAB_DESIGN.md`, and the
  repository guidance it must read.
- Do not start the next task until the current task's focused checks and
  repository-wide compile gate pass.
- An agent must report a needed out-of-scope change in its handoff instead of
  silently expanding its task.

The main thread remains the coordinator. It reviews each diff, verifies the
handoff, and dispatches the next task. It does not carry implementation detail
between agents unless that detail changes a frozen contract.

Before dispatching S0, record the baseline commit and require a clean worktree.
Commit the approved design, plan, and documentation-authority changes together
before implementation so later task diffs and handoffs have an unambiguous
baseline. If unrelated intentional changes must remain, record their exact
paths and keep every task agent from modifying them.

Run this baseline gate before S0 and stop on any failure:

```sh
go test ./...
go vet ./...
git diff --check
```

Do not add an E2E baseline run.

Before dispatching S0, the coordinator must verify that `AGENTS.md` names
`docs/HOMELAB_DESIGN.md` as the approved target contract for this cutover and
explicitly marks the current `docs/DESIGN.md`, `docs/IMPLEMENTATION.md`, and
`docs/TESTING.md` as non-authoritative pre-cutover descriptions. This guidance
was added when the plan was finalized; if it is missing or stale, restore it
before implementation begins. Without that explicit precedence, an
implementation agent must stop when the old and new documents conflict. S7
removes the temporary distinction by promoting the homelab design to
`docs/DESIGN.md` and refreshing the other public documentation.

### 2.2 Keep every handoff buildable

Before the runtime cutover, foundation tasks add the final narrow APIs and
tests while leaving symbols used by the current runtime intact. They do not add
adapters, dual runtime behavior, or compatibility branches. The old path is
left untouched only so the repository continues to compile until the single
cutover task switches callers and deletes it.

Every pre-cutover task must leave these commands passing:

```sh
go test ./...
go vet ./...
```

The cutover task removes the old runtime, its compile-only vocabulary, and its
tests in the same change. No obsolete API or dormant path survives that task.

### 2.3 Required handoff

Every task returns:

1. Files added, changed, and deleted.
2. The exact focused and repository-wide commands run.
3. Any intentionally retained old symbols that the cutover task must delete.
4. Any contract ambiguity or failed check. A failed gate blocks the next task.

Add the narrowest useful unit or real-Restic integration test in the task that
introduces the behavior.

### 2.4 E2E exclusion and stop boundary

E2E work is deliberately outside this plan. No task or coordinator executing
this plan may:

- Run `make e2e` or invoke `jsonnet/environments/minikube/run-e2e.sh`.
- Start or use minikube, run an ad hoc Kubernetes workflow, or substitute any
  other cluster integration check for E2E.
- Use an existing E2E result as an interim acceptance checkpoint.
- Modify the E2E harness, scenarios, assertions, or test-only fixtures to make
  an interim runtime change pass.
- Treat a failure from the current E2E suite as evidence that production code
  should be changed.

The current E2E suite describes the obsolete architecture and requires its own
audit and simplification. That work is specified separately in
`docs/HOMELAB_E2E_SIMPLIFICATION_PLAN.md`.

After the final task in this plan passes, the coordinator must stop. It must not
dispatch the E2E plan, reuse any agent from this plan, or continue into E2E
work. The user will start a fresh coordinator thread for that plan.

## 3. Frozen product contract

The implementation tasks use these decisions without reopening them:

- The repository root is exactly
  `<cluster-name>/<namespace>/<pvc>/` within the configured NFS-backed PVC.
- Restic tags are exactly `cluster:<cluster-name>`,
  `namespace:<namespace>`, `pvc:<pvc>`, `run:<run-id>`,
  `backup-complete`, and optional `verified`.
- Restic tags are the only repository-side workflow markers. There are no
  project HEAD files, commits, ledgers, initialization intents, or writer
  locks.
- Operations are limited to `backup` and `restore`.
- Resource labels are exactly `managed-by`, `instance`, and, for ephemeral
  work, `run-id`, `source-pvc`, and `operation` under
  `backup.restic.io/`.
- There is no resource-kind label. Kubernetes kind, the presence of `run-id`,
  and validated resource relationships distinguish workers, temporary
  resources, credentials, and stable NFS infrastructure.
- A finite read-only inspection Job may run before a new backup `current-run`
  is written. It uses a fresh run ID and the intended `backup` or `restore`
  operation label, mounts only the credential and read-only NFS repository,
  and is not a third operation or resource kind. It returns a bounded exact
  repository summary, never mutates the repository, consumes capacity while
  active or uncertain, and is deleted after its result is consumed.
- `current-run` is written before creation of a VolumeSnapshot, clone,
  verification PVC, or mutating backup worker. A replacement uses a new run ID
  and atomically replaces the prior incomplete run ID.
- The backup completion time is the Restic snapshot `time` read from the exact
  run-tagged snapshot after `backup-complete` is added. The worker returns that
  value as `backupCompletedAt`; crash recovery reads the same value from the
  exact snapshot when no result exists. Finalization time is never substituted.
- `restore-allow-non-empty` is one-shot authorization. Whenever an accepted
  restore attempt observes it, the orchestrator removes it with an exact
  compare-and-patch before creating the Restore Job, even if the target is
  currently empty. A failed or interrupted restore requires fresh
  authorization.
- The global backup, verification, and prune intervals are configured once but
  evaluated independently for each PVC repository.
- Policy resolution produces one resolved daily/weekly value pair. Only the
  Restic backup worker applies retention.
- A due verification failure leaves the backup complete, skips retention and
  prune for that invocation, and does not advance their milestones.
- One serial worker performs backup, optional verification, retention, and due
  prune. A separate serial worker performs restore.
- Normal cleanup retains the most recent terminal worker Job/Pod for each PVC
  operation until its replacement is about to be created.
- Explicit cleanup selects with both stable management labels, validates again
  before deletion, and never removes repository data.

Changing any item in this section is a design change. Stop and ask for approval
instead of implementing a local interpretation.

## 4. S0 — Freeze the shared run contract

**Owner:** One foundation agent.

**Files:**

- New `internal/run/identity.go`
- New `internal/run/metadata.go`
- New `internal/run/result.go`
- New `internal/run/policy.go`
- Their tests

**Tasks:**

1. Keep the existing run-ID lexical form and move its generation and validation
   into `internal/run`.
2. Define full lowercase 64-character Restic snapshot-ID validation once.
   Downstream packages call it rather than reimplementing it.
3. Define exact operation, label, annotation, and stable managed-by values from
   the homelab design. Do not add a resource-kind label.
4. Define one resolved retention-policy value with validated daily and weekly
   counts. Configuration resolves it; Restic applies it.
5. Define a versioned worker result written as one JSON object to
   `/dev/termination-log`, bounded to Kubernetes' 4096-byte termination-message
   limit.
6. The result identifies the run and operation and carries independent backup,
   verification, retention, prune, and restore outcomes. Attempted, succeeded,
   and not-attempted must be distinguishable.
7. Backup success requires the final current snapshot ID and
   `backupCompletedAt`. Verification, prune, and restore successes carry their
   completion times; restore also carries the selected full snapshot ID.
8. A bounded overall error is for logs only and is never projected onto a PVC.
9. Reject contradictory combinations, including a successful component with
   missing identity or completion fields.

**Verification:**

```sh
go test ./internal/run
go test ./...
go vet ./...
```

## 5. S1 — Add the final configuration model

**Owner:** One configuration agent after S0.

**Files:** `internal/config` and its tests.

**Tasks:**

1. Add the final normal, restore-only, and explicit-cleanup configuration.
2. Add a required positive global backup interval, global verification and
   prune intervals, maximum workers defaulting to one, and worker active
   deadline.
3. Keep cluster name as the sole repository-scope identity.
4. Keep global daily/weekly retention defaults and validated per-PVC override
   parsing.
5. Require full snapshot IDs for restore overrides.
6. Require one immutable combined image for worker-creating modes. Preserve the
   explicit local minikube image exception only.
7. Ensure cleanup validation requires only cleanup inputs and never requires
   historical NFS configuration to authorize label-selected cleanup.
8. Add the final flags and validation now. Leave compile-required obsolete
   fields and flags untouched and list them in the handoff for deletion by S5;
   do not render or document them as supported behavior.
9. The S5 deletion list must include dry-run, repository scope,
   repository-state, explicit retention-maintenance, bootstrap, compatibility,
   canonical restore-request, and repository fault-injection settings.

**Verification:**

```sh
go test ./internal/config
go test ./...
go vet ./...
```

## 6. S2 — Add simple repository primitives

**Owner:** One repository agent after S1.

**Files:** `internal/repository` and its tests.

**Tasks:**

1. Add direct per-PVC repository-root construction with canonical joining,
   traversal rejection, and Kubernetes-compatible component validation.
2. Add exact construction and parsing for the frozen tag vocabulary.
3. Add helpers to validate project-owned snapshots, locate exactly one snapshot
   by run tag, select the newest `backup-complete` snapshot, and identify
   abandoned incomplete candidates.
4. Use `internal/run` for run and full snapshot-ID validation.
5. Add retention argument construction from an already resolved policy. Do not
   parse PVC annotations or duplicate policy resolution here.
6. Cover path collisions, traversal, malformed or contradictory tags,
   duplicate run matches, tag-induced ID replacement, and newest-complete
   selection.
7. Leave old locator, record, and maintenance symbols intact only where the
   current runtime still needs them. List every such file for S5 deletion.

**Verification:**

```sh
go test ./internal/repository
go test ./...
go vet ./...
```

## 7. S3 — Add the complete Kubernetes facade

**Owner:** One Kubernetes agent after S2.

**Files:** `internal/kube`, including shared metadata and client helpers, plus
their tests.

**Tasks:**

1. Add final metadata construction using only `internal/run` constants.
2. Add enabled-PVC and managed-worker discovery by both stable installation
   labels. Source identity and operation further narrow ephemeral work.
3. Observe only the Pod controlled by the exact worker Job UID. Zero, multiple,
   or uncertain matches are observation failures, not permission to mutate.
4. Add worker creation with `activeDeadlineSeconds`, `backoffLimit: 0`, exact
   mounts, Secret references, and structured termination-message handling.
5. Keep concrete VolumeSnapshot, clone PVC, verification PVC, wait, mount-check,
   and ownership-validated delete operations.
6. Implement only the documented NFS create, validate-and-reuse, or fail states.
   Do not repair partial pairs, bindings, claim UIDs, or unmanaged collisions.
7. Create or update matching managed credentials and refuse unmanaged
   collisions.
8. Add explicit cleanup by both stable installation labels, with label
   revalidation, dependency ordering, active-NFS-mount preservation, and no NFS
   data deletion.
9. Leave old facade calls intact only where the current runtime still needs
   them. List them for S5 deletion.

**Verification:**

```sh
go test ./internal/kube
go test ./...
go vet ./...
```

## 8. S4 — Add both serial Restic workers

**Owner:** One Restic agent after S3.

**Files:**

- New focused worker files under `internal/restic`
- Restic worker tests
- A Docker-backed real-Restic integration target and its test assets
- The narrow Makefile wiring for that target

**Tasks:**

1. Implement the backup worker and restore worker together. No later task owns
   worker code in `internal/restic`, except the explicitly approved S4R
   remediation immediately below.
2. Use Restic 0.18.1 from the combined image for deterministic integration
   tests. Add `make restic-integration`; it must execute the tests and fail when
   Docker, the image, or Restic is unavailable. It must never silently skip.
3. After the orchestrator has proved no older worker for the repository is
   active, run bounded stale Restic lock cleanup.
4. Forget exact abandoned run-tagged candidates without `backup-complete`; do
   not prune solely for candidate cleanup.
5. Resolve the newest complete full ID and pass it as the explicit backup
   parent.
6. Treat Restic backup exit statuses 0, 1, and 3 distinctly. Only 0 can become
   complete; 3 remains an incomplete candidate.
7. Validate the new snapshot, add `backup-complete`, re-resolve exactly one full
   ID by run tag, and read its exact Restic snapshot time into
   `backupCompletedAt`.
8. When verification is due, restore that exact current ID, compare file
   contents and directory structure with the clone, and add `verified` only on
   success.
9. Skip retention and due prune after a due verification failure. Otherwise
   retain only `backup-complete`, always keep the current run, do not group by
   `verified`, and prune only when due.
10. Always emit the strongest valid structured result, including when a later
    component makes the worker exit unsuccessfully.
11. Restore accepts only the already selected full ID and never resolves raw
    `latest` or a prefix.
12. Keep the old runner contracts and scripts only while the current runtime
    imports them. List them for S5 deletion.

**Focused verification:**

```sh
go test ./internal/restic ./internal/repository
make restic-integration
go test ./...
go vet ./...
```

The real-Restic target covers exit 3, tag-induced ID changes and snapshot time,
explicit parent selection, abandoned-candidate forgetting, retention
filtering, exact restore, and content/tree comparison. Fake argv tests alone
are insufficient for those boundaries.

## 8.1. S4R — Add bounded read-only repository inspection

**Owner:** One fresh remediation agent after S4. This is an approved correction
to the missing S2/S3/S4 foundation slice. It is not part of S5 and does not
authorize any other reopening of accepted task scope.

**Reason:** S5 must inspect Restic before it can resolve `current-run`, apply
baseline safety, or select a restore snapshot. S0 through S4 provide neither a
bounded read-only inspection protocol nor an NFS-only inspection Job. The
approved crash-recovery and restore contracts cannot be implemented safely by
inferring repository state from Job status, logs, timestamps, or a missing
worker result.

**Files:**

- Narrow shared inspection request/result types under `internal/run`,
  `internal/repository`, or one new focused shared package, as required to
  avoid package cycles
- Exact snapshot lookup helpers in `internal/repository` and their tests
- Read-only inspection implementation under `internal/restic` and its unit and
  real-Restic integration tests
- NFS-only inspection Job construction, observation, result reading, and
  ownership validation under `internal/kube` and their tests
- Existing Restic integration test assets and Makefile target only as needed

**Tasks:**

1. Define one versioned, bounded inspection request and result. The result must
   fit Kubernetes' 4096-byte termination-message limit and must never return an
   unbounded snapshot inventory.
2. Bind every request and result to the inspection Job's run ID, intended
   `backup` or `restore` operation, and exact per-PVC repository identity.
   Inspection is an internal Job purpose; do not add an `inspect` operation,
   resource-kind label, annotation protocol, ConfigMap, or repository marker.
3. Support only the facts S5 requires: genuinely absent versus readable
   repository; optional exact current-run state; the newest
   `backup-complete` snapshot; and validation of one requested full snapshot
   ID. Return full snapshot IDs and canonical Restic snapshot times.
4. Validate all returned snapshots with the frozen cluster, namespace, PVC,
   run-tag, `backup-complete`, and optional `verified` vocabulary. Missing
   requested snapshots are explicit not-found results. Duplicate run matches,
   equal-time newest-complete ties, malformed tags, foreign source identity,
   and contradictory completion tags fail closed.
5. Classify a repository as absent only when its canonical root/config is
   genuinely absent and no contradictory repository contents exist. An
   existing repository with an authentication, corruption, I/O, malformed,
   or Restic listing failure is an inspection error and must never authorize
   initialization or baseline adoption.
6. Make inspection structurally read-only. It may list and validate snapshots
   but must not call Restic backup, restore, init, unlock, tag, forget, prune,
   or any other repository-mutating command. The Kubernetes Job mounts the NFS
   PVC read-only and mounts no source, clone, verification, or restore-target
   PVC.
7. Add a concrete inspection Job facade rather than weakening backup/restore
   volume validation. Give it the normal stable and ephemeral labels with a
   fresh inspection run ID, source PVC, and intended operation. Keep
   `activeDeadlineSeconds`, `backoffLimit: 0`, `restartPolicy: Never`, Secret
   references, exact Job-UID Pod observation, termination-message handling,
   collision refusal, and immutable configuration validation.
8. Provide final library-level entrypoints and exact argument/environment
   contracts that S5 can dispatch from the combined binary. Do not implement
   the S5 orchestrator state machine or cut over
   `cmd/backup-orchestrator/main.go` in this remediation.
9. Preserve the accepted backup and restore worker behavior. Refactor shared
   snapshot decoding only when it reduces duplication without broadening the
   worker contract.
10. Keep all old runtime symbols still needed for compilation and list them for
    S5 deletion. Do not modify deployment, E2E harnesses, scenarios, fixtures,
    or public operator documentation.
11. Test bounded encoding and strict decoding, request/result identity,
    exact-ID validation, absent versus unreadable classification, current-run
    incomplete and complete states, tag-induced ID changes, newest-complete
    selection, ambiguity, foreign or malformed tags, read-only argv, read-only
    NFS mounts, exact Pod ownership, collisions, and active/terminal
    observation.
12. Extend `make restic-integration` with real Restic 0.18.1 coverage for an
    absent repository, an initialized empty repository, incomplete and
    complete current-run snapshots, newest-complete and exact-ID selection,
    authentication/listing failure, tag-induced ID replacement, and successful
    inspection when the repository is mounted read-only. The target must still
    fail rather than skip when Docker, the image, or Restic is unavailable.

**Focused verification:**

```sh
go test ./internal/run ./internal/repository ./internal/restic ./internal/kube
make restic-integration
go test ./...
go vet ./...
git diff --check
```

**Required handoff additions:** In addition to section 2.3, report the exact
inspection request/result types, the final library entrypoint and worker
argument/environment contract S5 must wire, the Kubernetes facade calls S5
must use, and every deliberately retained old symbol S5 must delete. Any need
for repository mutation, a third operation, a new durable state object, or a
source/target PVC mount is a contract conflict and blocks S5.

## 9. S5 — Cut over the Go runtime and delete the old architecture

**Completion amendment:** The first S5 pass completed the code deletion and a
buildable runtime cutover but did not satisfy this section as a whole. Complete
S5 through the serial S5A through S5E tasks in
`docs/HOMELAB_S5_COMPLETION_PLAN.md`. That supplement replaces the original
single-agent execution model for S5 only; the 17 tasks, focused verification,
and deletion sweep below remain the acceptance criteria.

**Owners:** Five fresh serial task agents under the fresh coordinator defined
by the S5 completion supplement. Do not dispatch another monolithic S5 agent.

**Files:**

- All of `internal/orchestrator`
- `cmd/backup-orchestrator/main.go`
- Obsolete files and tests in `internal/config`, `internal/repository`,
  `internal/kube`, and `internal/restic` listed by S1 through S4R
- Delete `internal/pipeline`
- Delete `internal/repositorystate`

**Tasks:**

1. Wire the final configuration, run contract, repository helpers, read-only
   inspection capability, Kubernetes facade, and both mutating workers.
2. Discover enabled PVCs, resolve per-PVC policy, inventory active workers
   before dispatch, and continue independent PVCs after one fails.
3. Count all active managed backup and restore workers and read-only inspection
   Jobs, including work for a disabled or missing source PVC. Terminal workers
   do not consume capacity; uncertain observation reserves it.
4. Reattach an exact active inspection Job or consume and delete its terminal
   result before creating another. Create a fresh inspection only when
   capacity is available. Use its exact bounded result for current-run,
   baseline, and restore-selection decisions; never infer those facts from Job
   status, logs, Kubernetes timestamps, or a missing worker result.
5. For backup, resolve current work before baseline and due checks. Due-ness is
   based on no prior success, the global interval from exact snapshot
   completion time, or one-shot force authorization.
6. Atomically persist a new `current-run` before creating a VolumeSnapshot,
   clone, verification PVC, or mutating backup worker, and consume
   `force-backup` in the same patch. A failed or partial run is cleaned and
   replaced once per PVC per invocation with a new run ID.
7. Enforce the absent-repository/no-local-baseline and
   complete-repository/local-baseline rules. Never adopt or automatically
   restore.
8. Prepare snapshot, clone, optional verification PVC, and one backup worker;
   reattach active work and finalize terminal work.
9. Project only achieved milestones. Finalize backup success even when a later
   component failed, and use the exact snapshot completion time from the result
   or exact run snapshot.
10. Always delete terminal-run temporary snapshot and PVC artifacts. Retain the
   latest terminal Job/Pod until immediately before its replacement.
11. In restore-only mode, select newest complete by default or validate one full
    ID override, refuse active mounts, and require an empty target unless the
    one-shot non-empty authorization is present.
12. Consume a present non-empty authorization before Restore Job creation,
    even if the target is currently empty. A failed patch starts no Job; a
    failed restore requires the operator to add authorization again.
13. Restore the exact ID, project a successful restore baseline, and clear the
    optional snapshot override after successful projection.
14. Wire explicit managed-resource cleanup as its own finite mode.
15. Remove dry-run and every obsolete repository-state, bootstrap, automatic
    restore, explicit retention-maintenance, canonical request, generic attempt,
    compatibility, fault-injection, legacy metadata, and phase-model path.
16. Remove `JOB_NAME` as application identity and keep finite execution, signal
    handling, concise logging, Kubernetes client creation, and aggregate exit
    status.
17. Delete obsolete production files and their tests in this same task. Do not
    keep compile shims, dead exports, or ignored compatibility tests.

**Focused verification:**

```sh
go test ./internal/orchestrator ./cmd/backup-orchestrator
go test ./...
go vet ./...
```

**Deletion sweep:**

```sh
rg -n 'HEAD\.json|commitSha256|maintenanceId|writer\.lock|repository-state|repository-scope|bootstrap-probe|bootstrap-restore|restore-request-id|retention-maintenance|NeedsAttention|dry-run' \
  cmd internal
```

Every remaining match must be required by the simplified design. Unsupported
compatibility code is not retained.

## 10. S6 — Final deployment and RBAC

**Owner:** One deployment agent after S5.

**Files:** `jsonnet` deployment libraries, non-E2E environment configuration,
and rendering tests. This task must not edit
`jsonnet/environments/minikube/run-e2e.sh`, files under
`jsonnet/environments/minikube/e2e`, or test-only E2E fixtures.

**Tasks:**

1. Render only the final CLI flags and supported modes.
2. Render backup, verification, prune, worker deadline, concurrency, retention,
   restore-only, image, NFS, Secret, and cleanup settings.
3. Remove dry-run and every obsolete repository, bootstrap, recovery,
   compatibility, and test-only durable-recovery setting.
4. Use one required immutable combined image, with the explicit minikube local
   exception.
5. Stamp stable installation labels on the CronJob and its Pod template.
6. Keep `concurrencyPolicy: Forbid`, orchestrator `backoffLimit: 0`, and
   `restartPolicy: Never`.
7. Treat the Cron schedule as polling cadence rather than backup due-ness.
8. Derive RBAC once from the final Kubernetes facade calls. Remove PV update and
   whole-PVC update unless a final call proves they are still required.
9. Preserve retain-style NFS PV reclaim behavior.
10. Configure history without a TTL controller that would delete the retained
    worker Job/Pod early.
11. Render and inspect normal, verification-enabled, restore-only, and cleanup
    configurations.

**Verification:**

```sh
TANKA_DANGEROUS_ALLOW_REDIRECT=true tk show jsonnet/environments/minikube \
  --ext-str imageTag=local
go test ./...
go vet ./...
```

## 11. S7 — Reset operator and implementation documentation

**Owner:** One documentation agent after S6.

**Files:**

- `README.md`
- `AGENTS.md` documentation references
- `docs/DESIGN.md`
- `docs/IMPLEMENTATION.md`
- `docs/TESTING.md`
- Recovery guidance
- Obsolete pre-release design and rollout files

**Tasks:**

1. Preserve every section explicitly marked as a human comment.
2. Promote the finalized homelab design to `docs/DESIGN.md` and update
   repository guidance to name it as the approved behavioral contract. Replace
   the transitional authority section in `AGENTS.md`; do not leave two
   competing design specifications or a pointer that still treats the
   pre-cutover documents as normative.
3. Describe only normal backup, restore-only, and explicit cleanup workflows.
4. Document final package boundaries, flags, annotations, scheduling, status,
   one-shot restore authorization, and exact snapshot completion time.
5. Document the Docker-backed Restic integration target. Rewrite the local
   verification sections of `docs/TESTING.md` for the simplified runtime, then
   replace its obsolete active E2E instructions with a short warning that E2E
   validation is deferred to `docs/HOMELAB_E2E_SIMPLIFICATION_PLAN.md`. Update
   the E2E guidance in `AGENTS.md` with the same stop boundary; do not design,
   repair, or run the E2E suite in this task.
6. Replace recovery guidance with recreate PVCs, deploy restore-only, select
   newest complete or one full ID, require empty targets unless deliberately
   authorized, and return to normal mode after successful baselines.
7. Delete obsolete proposals, remediation plans, phase audits, and
   durable-recovery rollout documents after checking for human comments.
8. Remove instructions for dry-run, custom HEAD, commits, canonical JSON,
   writer locks, maintenance ledgers, bootstrap probing, automatic restore,
   adoption, prefix selection, and NFS binding repair.

**Verification:**

```sh
rg -n 'HEAD\.json|commitSha256|maintenanceId|writer\.lock|bootstrap-probe|repository-scope|restore-request-id|retention-maintenance|dry-run|stale claim|adopt' \
  AGENTS.md README.md docs
```

Any remaining match must be an intentional statement that the behavior is
unsupported or historical context in the homelab cutover documents, not an
operator instruction.

## 12. S8 — Final verification

**Owner:** One verification agent after S7. It does not redesign behavior.

Run gates from narrowest to broadest and preserve the first failure:

```sh
go test ./...
go vet ./...
go test -race ./...
make restic-integration
TANKA_DANGEROUS_ALLOW_REDIRECT=true tk show jsonnet/environments/minikube \
  --ext-str imageTag=local
git diff --check
```

Finally sweep removed runtime concepts:

```sh
rg -n 'HEAD\.json|commitSha256|maintenanceId|writer\.lock|repository-state|repository-scope|bootstrap-probe|bootstrap-restore|restore-request-id|retention-maintenance|NeedsAttention|dry-run' \
  AGENTS.md cmd internal jsonnet README.md docs
```

Review every match. If a focused gate fails, return the exact failure to the
owning task instead of making a broad speculative fix. Do not run E2E while
diagnosing or closing this plan.

## 13. Serial dispatch table

| Order | Task | Fresh owner | Start gate |
| --- | --- | --- | --- |
| 1 | S0 shared contract | Foundation agent | Homelab design approved and `AGENTS.md` aligned |
| 2 | S1 configuration | Configuration agent | S0 checks pass |
| 3 | S2 repository | Repository agent | S1 checks pass |
| 4 | S3 Kubernetes | Kubernetes agent | S2 checks pass |
| 5 | S4 Restic workers | Restic agent | S3 checks pass |
| 6 | S4R read-only inspection | Remediation agent | S4 checks pass and S4R amendment is committed |
| 7 | S5A-S5E runtime completion | Five fresh serial agents | S5 completion supplement start gate passes |
| 8 | S6 deployment/RBAC | Deployment agent | Repository-wide Go checks pass |
| 9 | S7 documentation | Documentation agent | Runtime, CLI, and render names are stable |
| 10 | S8 final verification | Verification agent | Documentation sweep passes |

There is no concurrency wave and no parallel exception.

Completion of S8 ends this coordinator thread. Do not continue into the E2E
plan; wait for the user to start a fresh coordinator thread.

## 14. Completion criteria

The simplification is complete when:

- Only normal backup, explicit restore-only, and explicit managed-resource
  cleanup modes remain.
- Restic tags are the sole repository-side workflow markers.
- No custom repository metadata, locking, adoption, automatic restore,
  compatibility, or dry-run path remains.
- Failed or incomplete work cannot block later scheduled backups indefinitely.
- Read-only repository inspection safely distinguishes absence from failure and
  supplies exact current-run and restore-selection facts without adding a
  third operation or repository-side state.
- Backup due-ness uses the exact Restic snapshot time, not CronJob identity or
  delayed finalization time.
- Manual CronJob-derived Jobs perform ordinary due/force polling.
- Force-backup and non-empty restore authorization are safely one-shot.
- Backup completion remains truthful when verification or maintenance fails.
- Global retention defaults, per-PVC overrides, and per-repository prune
  scheduling work.
- Infrastructure is created, minimally validated, used, or explicitly cleaned
  up; it is never repaired or adopted.
- Explicit cleanup relies on both stable labels and never deletes repository
  data.
- Local, race, vet, real-Restic, render, and documentation gates pass.
- Operator documentation describes the simplified product and clearly marks
  E2E validation as deferred.

Completion of this plan does not claim that the current E2E harness or suite is
valid or passing. That claim belongs only to the separate E2E simplification
plan executed from a fresh coordinator thread.
