# Orchestrator Invocation Work Set Remediation Plan

**Status:** Approved and active implementation workstream.

## 1. Objective

Make one finite normal or restore-only orchestrator invocation process its
fixed invocation work set through:

1. read-only repository inspection;
2. backup or restore worker dispatch;
3. worker terminal observation;
4. strongest-valid-result consumption and milestone projection; and
5. ownership-validated cleanup.

The orchestrator must reuse capacity as Jobs finish and must not require a
later Cron wake for ordinary inspection continuation, backlog dispatch, or
final result projection.

## 2. Origin of the gap

The read-only inspection protocol was added after the original simplified
runtime foundations. Its safety contract covered exact identity, bounded
results, read-only repository access, and recovery, but did not require the
creating orchestrator invocation to wait for the result. The runtime therefore
made one inventory pass, created work up to capacity, and returned. Later unit
and E2E coverage accepted repeated CronJob-derived polls as the ordinary way to
advance inspection, worker dispatch, and projection.

This plan changes that invocation lifecycle. It does not weaken any inspection,
ownership, repository, restore, or milestone invariant.

## 3. Frozen invariants

- The application remains a finite CronJob-driven CLI, not a controller.
- There is no CRD, external queue, generic workflow engine, or new durable
  orchestration record.
- Kubernetes resources and metadata remain the durable source of pipeline
  state; Restic tags remain the repository proof.
- Inspection remains a separate read-only NFS-only Job with a bounded exact
  request and result. It is not moved into the orchestrator container.
- `max-workers` counts every active backup worker, restore worker, and
  inspection, including managed work whose source is disabled or missing.
- A PVC has at most one active worker or inspection.
- Resource use, mutation, result consumption, and deletion require exact
  identity, ownership, and immutable-configuration validation.
- `current-run` is recorded before mutable backup resources, and one-shot
  annotations keep their existing atomic consumption rules.
- Successful milestones are recorded before deleting the evidence that proves
  them. Uncertain evidence is preserved.
- One serial backup worker still performs backup, optional verification,
  retention, and due prune. One serial restore worker performs restore.
- Safely resolved failures do not stop independent PVCs and contribute to the
  aggregate nonzero result.

Changing an invariant above is outside this plan and requires a separate
design decision.

## 4. Target invocation lifecycle

### 4.1 Fixed invocation work set

After validating configuration and resolving the namespace scope, the
orchestrator discovers enabled PVCs once and captures one globally ordered work
set. It then prepares only the namespaces represented in that captured set. It
does not list enabled PVCs again to drive dispatch and does not add PVCs or
requests that appear after discovery. Prior exact managed work for a PVC in the
work set is incorporated before new work is considered.

Managed work for a disabled or missing source is inventory-only capacity
evidence rather than a newly enabled work-set item. It still counts against the
global limit. When such active work is the only reason pending work-set items
cannot start, the scheduler waits for a refreshed inventory; it does not adopt
the source into the work set or mutate uncertain evidence.

Normal mode may classify a PVC with no `current-run`, a valid local backup
milestone that is not due, and no force request as a no-op without spending a
slot on repository inspection. Current-run recovery, due candidates, and all
restore-only candidates require inspection.

Each PVC in the work set may reach one terminal invocation classification:

- conclusive no-op;
- safely resolved success with projection and cleanup complete;
- safely resolved failure with all achieved milestones projected and cleanup
  complete; or
- blocked by uncertain evidence, with that evidence preserved and an error
  included in the aggregate result.

### 4.2 Work-conserving capacity

The orchestrator refreshes exact managed-work inventory before dispatch and
after every terminal transition. It fills all available slots. When pending
items in the work set remain but all slots are occupied, it waits for managed
work to become terminal instead of exiting.

One capacity reservation follows a PVC from inspection into the worker
authorized by that inspection. An inspection result must not release the slot
and permit unrelated dispatch between the preflight decision and its worker
creation. After worker result projection and required cleanup, the slot is
released and immediately becomes available to another pending PVC in the work
set.

If the configured maximum has been reduced below currently active work, the
orchestrator observes existing work but creates nothing new until activity
falls below the limit.

### 4.3 Inspection rendezvous

For a fresh or reattached inspection, the orchestrator:

1. reconstructs and validates the exact immutable Job specification;
2. waits within the caller context and the Job active deadline;
3. treats zero controlled Pods as pending only while that exact compatible Job
   is non-terminal and remains within its active deadline, including after an
   interruption before the first Pod was created;
4. continues to reject multiple Pods, wrong owners, incompatible Job shape, or
   contradictory identity;
5. reads and validates the bounded result from the exact UID-controlled Pod;
6. deletes the exact inspection Job and Pod only after safe consumption; and
7. continues the PVC decision in the same invocation.

A valid active-to-terminal transition after an inventory read is normal and is
consumed immediately. Cancellation leaves exact active inspection evidence for
the next invocation. A terminal Job with no exact Pod, multiple controlled
Pods, a wrong owner, or contradictory identity remains uncertain evidence.

### 4.4 Worker rendezvous and projection

The orchestrator waits for every backup or restore worker it dispatches. When
the exact worker becomes terminal, it:

1. reads the strongest valid structured result;
2. uses exact current-run repository inspection for backup recovery only where
   the existing contract permits it;
3. projects every achieved backup, verification, prune, or restore milestone;
4. reports component and overall worker failure without revoking achieved
   milestones;
5. deletes the exact safely resolved Job and Pod;
6. waits for Pod deletion before removing dependent temporary resources; and
7. releases the capacity slot only after required projection and cleanup.

The exact non-terminal worker uses the same bounded zero-Pod rule as an
inspection, whether it was just created or reattached after interruption.

If the result or a successful milestone cannot be resolved safely, the worker
and dependent evidence remain intact. The PVC becomes blocked for this
invocation, other PVCs in the work set continue when capacity permits, and the
aggregate result is nonzero.

### 4.5 Invocation completion

The orchestrator does not return merely because every currently available slot
has been filled. It returns only after every PVC in the work set has a terminal
invocation classification and every worker dispatched by the invocation has
reached terminal handling.

The fixed work set, existing one-replacement-per-PVC rule, child Job active
deadlines, and caller context keep the run finite. If the orchestrator is
interrupted, the next invocation reconstructs progress from exact Kubernetes
resources, PVC milestones, and Restic tags; it never reconstructs an in-memory
queue.

## 5. Implementation sequence

### 5.1 Change placement and preservation rules

The new lifecycle has two warranted ownership scopes: one PVC's continuous
inspection-to-worker reservation, and the global fixed-work-set supervisor.
Give them dedicated orchestrator files rather than appending them to
`service.go`, `inventory.go`, `backup.go`, or `restore.go`. Suggested homes are
`pvc_lifecycle.go` for the reservation runner and `workset.go` for work-set
state, slot supervision, and aggregate completion.

Keep `service.go` as the finite entrypoint and namespace-infrastructure
boundary. Keep `inventory.go` focused on exact managed-work discovery and
capacity facts. Reuse the existing backup/restore decision functions, resource
builders, one-shot patches, milestone projection, and ownership-validated
cleanup in their current owning files. Change their call shapes where needed,
but do not move or rewrite those sections merely to make the scheduler look
self-contained. Replace the current one-pass `runNamespace` coordinator only
after the reusable per-PVC lifecycle exists; do not build a second temporary
scheduler beside it.

Exact Job waiting is a shared Kubernetes lifecycle concern. Put the small
shared polling mechanism in a focused file such as `internal/kube/job_wait.go`,
with inspection- and worker-specific adapters. Continue the existing exact
immutable-spec reconstruction for inspections. For workers, retain managed
identity, result identity, and exact-Pod ownership checks and add the focused
operation-specific immutable contract validation needed for safe waiting. Do
not derive a self-justifying expected spec from arbitrary observed fields,
append worker waiting to the already broad `homelab.go`, move unrelated facade
operations, or create a generic Kubernetes resource framework.

### D0 — Approve and activate the contract

1. Review and approve the draft changes in `docs/DESIGN.md`,
   `docs/IMPLEMENTATION.md`, and `docs/TESTING.md`.
2. Change their draft notices and this plan's status to approved.
3. Update `AGENTS.md` to name this document as the active approved workstream
   and remove wording that would make an older workstream plan authoritative
   for this remediation.
4. Leave `HOMELAB_SIMPLIFICATION_PLAN.md` and
   `HOMELAB_E2E_SIMPLIFICATION_PLAN.md` unchanged as prior workstream records.

No production change starts before D0 is complete.

### D1 — Add exact bounded Job waits without moving lifecycle policy

1. Add focused Kubernetes facade operations for waiting on exact inspection
   and worker Jobs. Reuse the existing type-specific observation and exact-Pod
   ownership checks, preserve inspection immutable-spec reconstruction, and add
   focused worker-contract validation rather than copying policy into the
   orchestrator or a generic waiter.
2. Poll with the existing orchestrator interval; do not add watch RBAC unless a
   separately justified design change is approved.
3. Treat zero Pods as pending only for an exact compatible non-terminal Job
   within its deadline, for both newly created and reattached inspections and
   workers. Continue to reject terminal zero-Pod evidence, duplicate Pods,
   orphaned Pods, wrong owners, and contradictory identity.
4. Preserve context cancellation and active-deadline behavior.

Focused verification:

```sh
go test ./internal/kube
```

### D2 — Build one continuous PVC reservation lifecycle

1. Add one reusable per-PVC runner that owns a reservation continuously from an
   exact created or reattached inspection through the authorized worker's
   terminal projection and cleanup.
2. Replace the current ambiguous created/ready boolean handoffs at this new
   boundary with a small typed lifecycle outcome. Keep backup and restore
   policy decisions and resource construction in their existing files.
3. Reuse the existing terminal result consumption, strongest-valid milestone
   projection, worker deletion, and backup-artifact cleanup functions rather
   than reimplementing them in the runner.
4. Reattach prior exact inspection or worker work through the same runner.
   Preserve current-run recovery, one-shot annotation timing, and the existing
   one-replacement-per-PVC rule.
5. Prove the runner for backup and restore independently before adding global
   scheduling. Do not yet replace `runNamespace` with an interim scheduler.

Focused verification:

```sh
go test ./internal/orchestrator ./internal/kube
```

### D3 — Introduce the finite work-set supervisor

1. Capture enabled PVCs once across the namespace scope, preserve their
   deterministic order, and prepare infrastructure only for namespaces in that
   captured set. Remove repeated dispatch-time enabled-PVC discovery.
2. Add the global supervisor around the D2 runner. Represent each PVC state and
   reservation explicitly; do not encode the scheduler as loosely related
   booleans or an untyped framework.
3. Apply the local normal-mode no-op prefilter before allocating a reservation
   only after prior exact terminal evidence has been reconciled and when no
   current-run recovery is needed. Terminal reconciliation and other
   non-dispatch transitions must remain possible even when no new capacity is
   available.
4. Start every capacity-using runner allowed by the refreshable exact
   managed-work inventory. Count in-memory inspection-to-worker reservations
   during the interval in which their exact inspection was deleted but their
   worker is not active yet, so an inventory refresh cannot oversubscribe the
   configured limit.
5. Supervise concurrent reservations so one long-running Job does not prevent
   other available slots from being filled, and refill an individual slot as
   soon as its runner reports terminal projection and cleanup.
6. Account for inventory-only active work whose source is disabled or missing.
   Wait for refreshed inventory only while it blocks a pending work-set item;
   never turn it into a newly discovered PVC.
7. Replace the current one-pass `runNamespace` coordinator with this supervisor
   while preserving aggregate errors, independent progress, per-PVC attempt
   limits, and caller-context cancellation.

Focused verification:

```sh
go test ./internal/orchestrator ./cmd/backup-orchestrator
go test ./internal/kube
```

### D4 — Update deployment and black-box acceptance

1. Confirm the existing CronJob `concurrencyPolicy: Forbid`, `backoffLimit: 0`,
   and `restartPolicy: Never` remain correct for a longer work-set-processing
   Job.
2. Change the E2E finite-poll helper and scenarios so repeated orchestrator
   Jobs cannot hide missing continuation.
3. In backup scheduling, configure more due PVCs than `max-workers` and prove
   one orchestrator Job stays active across waves, never exceeds capacity,
   projects all final results, and cleans all safely resolved work.
4. Change interrupted recovery to interrupt one exact in-flight orchestrator
   invocation after child work is dispatched, then prove one replacement
   invocation reattaches that exact work and finishes projection and cleanup.
   Do not retain concurrent ordinary orchestrator polls as a substitute for
   interruption recovery.
5. Prove the restore-only inspection, Restore worker, projection, and cleanup
   complete in one orchestrator invocation.
6. Update cleanup isolation so one expected-failing orchestrator invocation
   still drains the independent valid PVC through projection and cleanup; it
   must not depend on later polls to advance that valid work.
7. Preserve focused failure diagnostics and the existing clean-profile rules.

The current `e2e/scenarios.py` is already the broad scenario/fixture owner. Do
not append process supervision or a second polling state machine to it. Put the
new exact in-flight orchestrator-invocation handle and observations in a small
dedicated E2E module, keep explicit-context command construction in the
existing command boundary, and adapt the affected scenario flows to use that
helper. Reuse the current fixture, public-resource query, cleanup, and
diagnostic helpers rather than rewriting the scenarios wholesale.

Focused verification:

```sh
make e2e-scenario E2E_SCENARIO=backup-scheduling
make e2e-scenario E2E_SCENARIO=interrupted-recovery
make e2e-scenario E2E_SCENARIO=verification-restore
make e2e-scenario E2E_SCENARIO=cleanup-isolation
```

### D5 — Final verification

Run the narrow and repository-wide gates, preserving the first failure:

```sh
go test ./internal/orchestrator ./internal/kube ./cmd/backup-orchestrator
go test ./...
go vet ./...
go test -race ./...
make restic-integration
TANKA_DANGEROUS_ALLOW_REDIRECT=true tk show jsonnet/environments/minikube \
  --ext-str imageTag=local
git diff --check
```

After focused E2E diagnosis is complete, run the single final gate once:

```sh
make e2e
```

## 6. Required change detectors

At minimum, tests must prove:

- a clean first backup uses one orchestrator invocation from inspection through
  terminal backup projection and cleanup;
- a clean restore uses one orchestrator invocation from inspection through
  terminal restore projection and cleanup;
- `max-workers=1` drains at least three due PVCs serially without exceeding
  capacity;
- `max-workers>1` refills individual slots as workers finish rather than
  waiting for a complete wave;
- locally not-due PVCs without current work do not consume inspection slots;
- an active inspection that becomes terminal after inventory is consumed in
  the same invocation;
- a newly created or reattached exact inspection or worker can pass through an
  initial zero-Pod interval while non-terminal, without accepting zero-Pod
  terminal evidence or ambiguous Pod ownership;
- cancellation at inspection, worker, and pre-projection boundaries preserves
  recoverable evidence;
- safely resolved component failures project achieved milestones, free their
  slot after cleanup, and do not stop independent PVCs;
- uncertain results or failed milestone projection preserve evidence, report
  failure, and never become apparent success; and
- the orchestrator Job does not complete successfully while any worker it
  dispatched remains active or awaits required projection or cleanup.

## 7. Completion criteria

The remediation is complete when one CronJob-derived normal or restore-only
Job drains its invocation work set through final result projection and cleanup,
capacity is continuously reused without exceeding `max-workers`, interruption
remains recoverable from existing durable evidence, all focused and final gates
pass, and the operator documentation no longer describes repeated ordinary
polls as a workflow requirement.
