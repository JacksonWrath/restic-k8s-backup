# Homelab Kubernetes PVC Backup Design

**Status:** Approved behavioral contract.

## 1. Purpose

This application backs up selected Kubernetes PersistentVolumeClaims (PVCs)
to Restic repositories on an NFS share. It is intended for a homelab: it must
be straightforward to deploy and maintain, easy to inspect and troubleshoot,
and trustworthy enough to show that a PVC backup was created and that selected
backups can be restored with the expected file contents and directory tree.

The application is a finite CLI run by a Kubernetes CronJob. It is not a
long-running controller and does not define custom resources.

An optional, independent Prometheus exporter serves read-only backup health
between invocations. Its Deployment uses a separate, non-root image containing
only the exporter. It shares the deployed policy with the CronJob and cannot
dispatch work. The orchestrator and workers remain finite.

A normal or restore-only invocation captures one fixed invocation work set of
enabled PVCs, drains every safe action for that work set through terminal
worker result projection and cleanup, and then exits. It does not continuously
discover new PVCs or new requests while it is running.

## 2. Goals

- Back up a crash-consistent CSI snapshot rather than a live mounted PVC.
- Keep the application PVC isolated from backup-side writes.
- Store each PVC in its own encrypted Restic repository.
- Distinguish complete backups from incomplete or interrupted candidates.
- Periodically restore a newly created backup and compare it with the exact
  clone from which the backup was made.
- Resume useful work after interruption without allowing stale work to block
  later scheduled backups indefinitely.
- Apply configurable retention automatically and run pruning often enough that
  repository size does not require routine operator attention.
- Provide an explicit, safe restore mode for a recreated cluster and for
  rollback to a named snapshot.
- Keep machine state small and keep diagnostic details in logs.
- Make uninstall and development reset easy through explicit cleanup of
  application-managed Kubernetes resources.

## 3. Non-goals

- Application-consistent database backups, pre-backup hooks, or post-restore
  application validation.
- Multiple live clusters writing to the same repository scope.
- Automatic restoration during a normal backup run.
- Adopting an existing PVC or repository into a new local baseline.
- Backwards compatibility or migration from earlier repository layouts,
  metadata formats, resource labels, or pipeline state.
- A repository transaction layer alongside Restic, including custom HEAD
  files, commit records, hashes, maintenance ledgers, or writer locks.
- Repairing malformed Kubernetes resources, stale bindings, or partially
  managed infrastructure.
- Treating Kubernetes annotations as a diagnostic log store.
- Deleting repository contents through Kubernetes cleanup.

## 4. Operating assumptions

- One live cluster name owns a repository scope at a time. Avoiding concurrent
  clusters with the same cluster name and NFS root is an operator
  responsibility.
- The configured CSI driver supports VolumeSnapshots and creating PVCs from
  them.
- The NFS share is reliable enough for Restic and is reachable from target
  namespaces.
- The Restic password is supplied through a Kubernetes Secret.
- Workloads are scaled down before restore. The application also refuses to
  restore while another active Pod mounts the target PVC.
- Pod logs may be retained outside Kubernetes. Kubernetes resources and PVC
  annotations therefore carry only orchestration state and a bounded set of
  unresolved backup failure codes. Detailed diagnostics stay in logs.

## 5. Configuration and PVC discovery

The global configuration defines:

- Cron wake-up schedule and target namespace scope.
- Backup interval.
- Cluster name.
- NFS server, export path, optional subpath, and CSI driver.
- Source Restic password Secret and key.
- Default VolumeSnapshotClass.
- Default daily and weekly retention values.
- Global prune interval.
- Verification interval. When absent, restore-and-compare verification is
  disabled.
- Maximum concurrent PVC workers, defaulting to one.
- Worker active deadline.
- Normal, restore-only, or explicit managed-resource cleanup mode.

The cluster name is the sole repository-scope identifier. A separate
repository-scope concept is not required.

PVCs opt in with:

```text
backup.restic.io/enabled=true
```

An enabled PVC may request one immediate backup with:

```text
backup.restic.io/force-backup=true
```

The orchestrator consumes this annotation atomically when it records the new
current run. It is intended as an imperative development and operator trigger,
not as a value that a manifest reconciler continuously reapplies. It is
ignored in restore-only mode.

A PVC may override:

- VolumeSnapshotClass.
- Daily retention.
- Weekly retention.

In restore-only mode a PVC may optionally request an older snapshot with:

```text
backup.restic.io/restore-snapshot=<full-64-character-restic-snapshot-id>
```

Short prefixes are not supported. If the annotation is absent, restore mode
selects the newest complete backup.

A deliberately destructive restore to a non-empty PVC additionally requires:

```text
backup.restic.io/restore-allow-non-empty=true
```

This annotation is ignored outside restore-only mode. When a restore attempt
observes it, the orchestrator removes it with an exact compare-and-patch before
creating the Restore Job, whether the target is currently empty or non-empty.
If that patch fails, the restore does not start. The authorization is therefore
one-shot and must be added again after any failed or interrupted restore. The
optional snapshot override is cleared after a successful restore.

Invalid global configuration fails before work begins. Invalid PVC-specific
configuration fails only that PVC and does not stop independent PVCs from
being processed.

## 6. Resource identity and ownership

Every Kubernetes resource created by the application has these stable labels:

```text
backup.restic.io/managed-by=restic-k8s-backup
backup.restic.io/instance=<cluster-name>
```

Ephemeral pipeline resources also have:

```text
backup.restic.io/run-id=<run-id>
backup.restic.io/source-pvc=<pvc-name>
backup.restic.io/operation=<backup|restore>
```

The stable management and instance labels authorize explicit managed-resource
cleanup. Run and source labels group ordinary pipeline resources and prevent
one PVC run from being confused with another.

Ephemeral resource names include a run-specific suffix. A same-named resource
without the stable management labels is never used, changed, or deleted.

CronJob, Job, or Pod UIDs are not stable application identities. They may be
used to observe the current Kubernetes owner relationship, but they are not
used to decide which resources belong to an installation after redeployment.

## 7. Repository layout and snapshot tags

Each PVC has one Restic repository within the NFS-backed PVC:

```text
<cluster-name>/<namespace>/<pvc>/
```

The path components are validated Kubernetes-compatible names. Repository
paths are derived from configuration and PVC identity, never from arbitrary
annotations or repository contents.

Every snapshot created by the application begins with these tags:

```text
cluster:<cluster-name>
namespace:<namespace>
pvc:<pvc-name>
run:<run-id>
```

After a successful Restic backup and exact snapshot readback, the snapshot is
given:

```text
backup-complete
```

After a successful restore-and-compare verification, it is additionally
given:

```text
verified
```

Changing Restic tags changes the snapshot ID. The stable run tag is the
locator across tag changes, and every tag operation must capture and validate
the resulting full snapshot ID.

`backup-complete` means only that Restic completed the backup successfully and
the resulting snapshot was read back with the expected source and run tags. It
does not mean that verification, retention, or pruning succeeded.

`verified` is an informational assurance marker. It is not required for
restore selection and does not exempt a snapshot from retention.

## 8. Normal backup lifecycle

### 8.1 Discovery and baseline safety

For each enabled PVC, the orchestrator examines local PVC milestones, the
per-PVC repository, and any application-managed resources for the current or
previous run.

Repository facts needed before a mutating backup or restore worker can be
created are obtained through a finite read-only inspection Job in the target
namespace. The Job mounts only the namespace NFS repository PVC and Restic
credential, with the repository mount read-only. It never mounts the source,
clone, verification, or restore-target PVC and may run only non-mutating
Restic inspection commands.

An inspection Job uses the normal ephemeral labels with a fresh inspection
run ID and the intended `backup` or `restore` operation. Inspection is a Job
purpose, not a third operation or a new resource-kind label. Its bounded
structured result distinguishes a genuinely absent repository from a readable
repository and returns only the exact snapshot facts requested by the
orchestrator: current-run state, the newest complete snapshot, or validation
of one full snapshot ID. An existing repository that is unreadable,
contradictory, ambiguous, or fails authentication is an error, never
misclassified as absent.

An active inspection Job is reattached and consumes one concurrency slot. An
uncertain inspection reserves that slot. The orchestrator waits for an exact
created or reattached inspection to become terminal, validates and consumes
its bounded result, deletes its exact Job and Pod, and continues the PVC in the
same invocation. A valid terminal transition observed after an earlier
inventory is consumed normally rather than deferred to another invocation.
An exact compatible non-terminal inspection with no controlled Pod yet remains
pending whether it was created by this invocation or reattached after an
interruption. The Job active deadline and caller context bound that interval;
a terminal Job with no exact Pod, multiple controlled Pods, a wrong owner, or
an incompatible Job remains uncertain evidence and fails closed.
This short-lived preflight is the only application resource that may precede
recording a new backup `current-run`, because it cannot create or change
repository or source data.

In normal mode, a PVC without `current-run` that is conclusively not due from
its local backup milestone and has no force request is a no-op without a
repository inspection. Current-run recovery, every due backup candidate, and
every restore-only candidate still require exact inspection before any
mutating worker can be created.

Before applying new-cluster baseline safety, it resolves any PVC
`current-run`. If exactly one snapshot for that run has `backup-complete` and
the expected source tags, the orchestrator finalizes that interrupted run and
then reevaluates whether another backup is due. A current run without a
complete snapshot is ordinary incomplete work and is cleaned before one
replacement attempt; completing that already-due work does not require the
interval to elapse again.

After resolving current work, a new backup is due when any of these is true:

- The PVC has no prior successful backup.
- The configured backup interval has elapsed since
  `backup.restic.io/last-backup-completed-at`.
- `backup.restic.io/force-backup=true` is present.

The completion time used by this calculation is the Restic snapshot time read
from the exact run-tagged snapshot after `backup-complete` is added. The worker
includes that value as `backupCompletedAt` in its structured result. If the
worker result is missing during crash recovery, the orchestrator reads the same
time from the exact `backup-complete` snapshot. It never substitutes the later
PVC finalization time. Consequently, finalizing old work during a later wake-up
does not postpone a backup that is already due.

The CronJob schedule controls how often the finite orchestrator wakes to check
PVCs; it is not itself the backup schedule. A backup starts on the first wake
at or after its interval becomes due. Manually creating a Job from the CronJob
therefore performs the same per-PVC due check and does not force every PVC.

Normal backup is allowed when:

- The repository is absent and the PVC has no prior local backup or restore
  baseline. The worker initializes the repository before its first backup.
- The repository contains complete backups and the PVC has a local successful
  backup or restore milestone.

Normal backup is refused when:

- The repository contains a complete backup but the PVC has no local backup
  or restore milestone. The operator must use restore-only mode.
- The PVC has a local baseline but the expected repository is absent or cannot
  be read.
- Repository identity, tags, or source information contradict the configured
  cluster, namespace, or PVC.

There is no adoption or automatic-restore branch.

### 8.2 Snapshot and clone

After baseline safety succeeds and before creating a VolumeSnapshot, clone,
verification PVC, or mutating backup worker, the orchestrator records:

```text
backup.restic.io/current-run=<run-id>
```

This is temporary decision state, not history. It makes a crash after the
worker adds `backup-complete` but before PVC milestone finalization
recoverable without a repository-side commit protocol. The same atomic patch
removes `backup.restic.io/force-backup` when a forced run is accepted, so a
crash cannot lose the requested work or consume it twice.

The orchestrator creates a CSI VolumeSnapshot of the source PVC and waits for
it to become ready. It resolves the temporary PVC capacity from the first
positive value in this order: the ready VolumeSnapshot's
`status.restoreSize`, the exact bound source PV's `spec.capacity.storage`, and
the source PVC's `status.capacity.storage`. Missing and non-positive values
fall through to the next source. If none is positive, preparation fails. The
source PVC's requested storage is never used because it is only a requested
minimum and the provisioner may have rounded the actual volume above it.

The orchestrator creates a temporary PVC from the snapshot with that resolved
capacity and mounts the clone read-only in the worker.

When verification is due, the orchestrator also creates an empty temporary
verification PVC with the same resolved capacity. The worker mounts it
read-write.

Failures before worker creation cause the run's temporary resources to be
cleaned and the PVC to be retried from the beginning on the next opportunity.
There is no benefit in reconstructing a partially prepared snapshot or clone.

### 8.3 One serial worker

One Kubernetes Job performs all Restic operations for a PVC run in sequence.
The Job has no internal parallel Restic processes.

The worker:

1. Opens the expected per-PVC repository, or initializes it when the repository
   is truly absent and the PVC has no prior baseline.
2. After the orchestrator has proved that no older worker for the repository is
   active, removes stale Restic locks and abandoned candidates from older
   inactive runs.
3. Resolves the newest `backup-complete` snapshot, if any, and passes its exact
   current ID as the backup parent.
4. Runs Restic backup against the read-only clone with the stable source and
   run tags.
5. Treats only Restic exit status 0 as a complete backup. Exit status 3 is an
   incomplete candidate, not a success.
6. Reads back the new snapshot and verifies its full ID, source tags, and run
   tag.
7. Adds `backup-complete` and captures the resulting full ID.
8. If verification is due, restores that exact snapshot into the verification
   PVC, compares file contents and directory structure with the clone, and
   adds `verified` only after comparison succeeds.
9. If verification was not due or succeeded, applies retention to
   `backup-complete` snapshots.
10. If verification was not due or succeeded, runs prune when the global prune
    interval is due.
11. Writes one small structured termination result containing the exact backup
    snapshot ID and completion time plus separate verification, retention, and
    prune outcomes.

The clone remains an independent reference for verification. The comparison
allows an absent entry only for a source Unix socket omitted by Restic. It
counts those omissions and still rejects lookup errors, type changes and
extra paths.

The worker uses Restic's locking. No additional repository writer protocol is
needed because a repository has one live cluster writer and one serial worker.

The orchestrator observes every worker it dispatches until the Job becomes
terminal. It consumes the strongest valid structured result, projects every
achieved milestone, performs ownership-validated cleanup, and only then
releases that capacity slot for another PVC in the invocation work set.
The same bounded zero-Pod rule applies to an exact compatible non-terminal
worker created or reattached before its first Pod appears; terminal, duplicate,
or contradictory Pod evidence still fails closed.

### 8.4 Backup completion

A backup milestone is recorded only after the snapshot has
`backup-complete`. The source PVC stores:

```text
backup.restic.io/last-backup-run=<run-id>
backup.restic.io/last-backup-completed-at=<timestamp>
```

It does not store diagnostic text or a general success value that could blur
backup, verification, and maintenance outcomes.

The same PVC patch clears `backup.restic.io/current-run`. During the ordinary
invocation, the orchestrator applies this patch before considering the worker
result consumed. After interruption, exactly one `backup-complete` snapshot
with the PVC's current run tag is sufficient to finalize that run after its
source tags are validated, even if the worker died before emitting its final
structured result. After finalization, the orchestrator evaluates the exact
snapshot completion time against the backup interval and may start one newly
due backup in the same invocation. A current run with no complete snapshot is
failed or incomplete work and is replaced from the beginning.

When verification succeeds, the source PVC additionally updates:

```text
backup.restic.io/last-verification-completed-at=<timestamp>
```

This timestamp exists only to determine when verification is next due. A
failed verification leaves it unchanged so verification is attempted again on
the next eligible backup.

When prune succeeds, the source PVC updates:

```text
backup.restic.io/last-prune-completed-at=<timestamp>
```

This timestamp exists only to enforce the global prune interval. A failed or
interrupted prune leaves it unchanged.

### 8.5 Independent component outcomes

- Backup failure means no backup milestone is recorded and no
  `backup-complete` tag is added.
- Verification failure does not revoke `backup-complete` or the backup
  milestone. The `verified` tag and verification timestamp are not added.
- When verification was due and fails, retention and prune are skipped for that
  invocation. Their prior successful timestamps remain unchanged, so due
  maintenance is retried after a later backup whose verification is not due or
  succeeds. The verification failure does not block that later backup attempt.
- Retention or prune failure does not revoke a completed backup.
- Any verification, retention, or prune failure makes the overall worker and
  orchestrator invocation unsuccessful so external monitoring can alert.
- Other PVCs continue when one PVC fails. The orchestrator returns a nonzero
  final status after processing all work it can safely process.

#### Unresolved backup failures

With recording enabled, `backup.restic.io/backup-problems` on a source PVC
holds a sorted set of known failure reasons and, when available, the affected
backup run in `blockedRun`. Preflight failures use the current or last
finalized backup run, never an inspection ID. Reasons accumulate across
attempts. They have no effect on scheduling or repository selection. Once a
marker exists, continue maintaining it even if monitoring is disabled.

A failed backup worker can still prove individual milestones. Project those
and any new failure codes in one conditional patch. A failed attempt without
a backup milestone retains `current-run` for ordinary recovery. A missing
or contradictory outcome cannot prove success. Use the original validated
worker verification and prune decisions, including after reattachment.

Only a distinct later successful backup can resolve the marker. The exact Job
must succeed with a matching, error-free result proving backup, retention and
all due verification and pruning. Project milestones first, then finish exact
cleanup while holding the reservation. Finally remove the observed marker only
if the PVC UID, finalized run and completion time still match and there is no
current run. A cleanup failure adds a reason and blocks that run from clearing.
A failed clear reports an error. A crash before clearing can leave the marker
visible until another full success. A no-op poll, inspection, restore, explicit
cleanup or repository-only recovery cannot clear it.

### 8.6 Retention and pruning

Global daily and weekly retention defaults apply to every repository. A PVC
may override either value.

After each successful backup, Restic forget applies the resolved policy only
to `backup-complete` snapshots, unless verification was due and failed in that
invocation. The current run's completed snapshot is always kept. Tags are not
part of retention grouping, so `verified` does not create a separate retention
class.

Prune cadence is global rather than per-PVC. Each repository is pruned after a
successful backup when its last successful prune is older than the configured
interval and any due verification succeeded. Forget and prune are best-effort
maintenance: a failure is visible but is retried after a later successful
backup without blocking that backup.

## 9. Incomplete and interrupted work

An application-created Restic snapshot with a run tag but without
`backup-complete` is an abandoned candidate once no active worker exists for
that run. It is never eligible for automatic restore or retention.

Before starting a new backup, the worker forgets the exact IDs of abandoned
candidates from inactive runs. Immediate prune is unnecessary; the next
scheduled prune reclaims their unreferenced data. Cleanup never selects a
snapshot only by timestamp, prefix, or raw `latest`.

At startup, an orchestrator invocation incorporates prior Kubernetes work into
its fixed work set and handles it as follows:

- An active worker within its deadline is reattached and observed through its
  terminal result when its source PVC can still be reconciled safely.
- A terminal worker is read and its completed milestones are finalized if the
  orchestrator stopped before recording them. After its result is safely
  consumed, its exact Job and Pod are deleted.
- A failed, expired, missing, or only partially prepared run is cleaned and
  replaced from the beginning, up to one replacement attempt for that PVC in
  the invocation.
- After a completed interrupted run is finalized, a new worker is created only
  when the backup interval is due or the PVC carries a force-backup request.
- A worker has a configurable active deadline. After it is terminal and no Pod
  remains active, it cannot reserve capacity or block later backups.
- Only active workers and active read-only inspection Jobs consume the
  configured concurrency limit.
- If the orchestrator itself is interrupted, the next invocation reattaches
  exact active work or consumes exact terminal evidence. Interruption is a
  recovery path, not the ordinary boundary between inspection, worker
  dispatch, worker completion, and milestone projection.

Redoing backup work is preferred to reconstructing a large intermediate state
machine. Local-network bandwidth is not a reason to preserve incomplete work.

## 10. Kubernetes cleanup and terminal workers

After a worker becomes terminal, the orchestrator safely resolves its outcome
from its structured result or, for backup recovery, the exact current-run
repository inspection. It records any successful milestones durably on the
source PVC and logs its concise outcome summary. It then deletes the exact
worker Job and Pod and waits for the Pod object to be gone before deleting the
temporary verification PVC, clone PVC, and VolumeSnapshot. This applies to
successful workers and workers with a safely resolved failed result;
completed worker objects are not retained as Kubernetes history.

If the terminal outcome cannot be safely resolved, or an achieved milestone
or required failure marker cannot be recorded, the worker and its temporary
resources are left intact as uncertain evidence for a later invocation or
operator inspection. They are
not ordinary retained history and cannot be deleted merely to unblock
temporary PVC cleanup.

Read-only inspection Jobs are preflight helpers rather than retained workers.
They are deleted after their terminal result is consumed. The orchestrator
waits for inspection completion and continues from the result in the same
invocation. If the orchestrator stops first, the next invocation reattaches an
active inspection or consumes and deletes a terminal one using its exact
managed identity.

Managed-work inventory is refreshed whenever an inspection or worker becomes
terminal. A terminal transition observed after a prior inventory immediately
updates capacity after exact result consumption and required projection; it is
not deferred to the next Cron wake. Uncertain identity, result, or projection
evidence remains preserved and cannot release capacity merely because a Job
appears terminal.

Source PVC milestones are the durable local evidence of successful backup and
restore outcomes, while Restic snapshot tags prove complete and verified
repository state. External log retention, rather than PVC annotations or
retained worker objects, is responsible for diagnostic history.

## 11. Restore-only mode

Restore is an explicit finite mode. It never runs automatically during normal
backup processing.

For every enabled PVC in scope, restore-only mode:

1. Validates the expected repository and source tags.
2. Resolves either the newest `backup-complete` snapshot or the exact full ID
   from `backup.restic.io/restore-snapshot`.
3. Requires the selected snapshot to have the expected source tags and
   `backup-complete`.
4. Proves that no other active Pod mounts the target PVC.
5. Requires the target PVC to be empty, apart from an allowed filesystem root
   directory such as `lost+found`, unless the PVC carries the explicit
   non-empty restore annotation.
6. If `backup.restic.io/restore-allow-non-empty` is present, consumes it with an
   exact compare-and-patch. It then runs one Restore Job with the exact resolved
   snapshot ID and the target PVC mounted read-write.
7. Waits for that exact Restore Job to become terminal and consumes its bounded
   result. On success, records:

   ```text
   backup.restic.io/last-restore-snapshot=<full-snapshot-id>
   backup.restic.io/last-restore-completed-at=<timestamp>
   ```

8. Clears `backup.restic.io/restore-snapshot` after successful readback of the
   PVC update. The non-empty authorization was already consumed before Job
   creation.
9. Deletes the safely resolved terminal Restore Job and Pod before considering
   the PVC complete for the invocation.

A successful restore milestone is a valid local baseline for later normal
backups. It does not claim that restore created a backup or that the restored
snapshot was verified.

A failed restore may have partially written the target. It is not
automatically retried when the target is non-empty because any prior non-empty
authorization has already been consumed. The operator must recreate or clean
the PVC, or deliberately add the override again, before explicitly running
restore-only mode again.

## 12. Stable NFS and credential infrastructure

The orchestrator creates or validates one stable NFS PV/PVC pair and one
namespace-local Restic credential Secret only when its current discovery finds
at least one enabled PVC in that target namespace. Existing managed
infrastructure is not deleted during normal operation when no enabled PVCs
remain.

NFS infrastructure follows this state table:

| Observed state | Behavior |
| --- | --- |
| Neither PV nor PVC exists | Create both with stable management labels |
| Both exist and have matching management labels | Validate the configured export and pair relationship, then use them |
| Either same-named object lacks matching management labels | Fail without touching either object |
| Only one half exists | Fail and instruct the operator to run explicit cleanup |
| The managed pair conflicts with configuration | Fail and instruct the operator to clean up and recreate it |

The orchestrator does not repair claim UIDs, mutate bindings, adopt resources,
or migrate NFS configuration. Stable infrastructure is not deleted by normal
pipeline cleanup.

The namespace credential Secret follows these rules:

- Create it from the configured source Secret when absent.
- Update its password value when the source value changes.
- Refuse a same-named Secret without matching management labels.
- Retain it during normal operation.

## 13. Explicit managed-resource cleanup

Explicit cleanup is an intentionally destructive Kubernetes maintenance mode.
It selects resources using both stable management labels. Their presence is
sufficient cleanup authorization; the command does not reconstruct pipeline
graphs or validate historical immutable specifications.

Cleanup proceeds in dependency order:

1. Managed worker Jobs and Pods.
2. Managed verification and clone PVCs.
3. Managed VolumeSnapshots.
4. Managed namespace credential Secrets.
5. Managed namespace NFS PVCs and PVs.

Before deletion, each object is read again and must still have both stable
management labels. An NFS PVC is preserved when any remaining active Pod
mounts it. Cleanup does not force finalizers, delete unrelated Pods, or touch
same-named unmanaged resources.

The exporter Deployment, its Pods and supporting resources are outside worker
inventory and explicit cleanup. Its Pods carry stable installation and distinct
component labels without a run ID. The exporter uses no worker slot.

Cleanup deletes Kubernetes objects only. It never removes Restic repository
directories or other NFS data. Managed NFS PVs use a retain-style reclaim
policy so deleting the PV/PVC cannot erase the backup repository.

## 14. Scheduling and concurrency

- The Kubernetes CronJob uses `concurrencyPolicy: Forbid`.
- The CronJob Job template uses `backoffLimit: 0` and `restartPolicy: Never`.
  Interrupted work is recovered by a later wake-up; an automatic no-op retry
  must not turn a verification or maintenance failure into apparent success.
- The Cron schedule is a polling cadence. It should be shorter than or equal
  to the backup interval; the difference bounds how late a due backup may
  start.
- A normal or restore-only invocation captures one fixed work set from its
  initial enabled-PVC discovery. New PVCs and requests that appear afterward
  wait for the next Cron wake, so the CLI remains finite rather than becoming
  a controller.
- The orchestrator has a configurable maximum number of active PVC workers and
  read-only inspection Jobs, defaulting to one.
- Before dispatch and after every terminal transition, it inventories active
  workers and inspections carrying the stable installation labels.
- A PVC never has more than one active worker or inspection Job.
- Existing active workers are observed even if the configured limit has since
  been reduced.
- Existing active inspection Jobs are observed under the same rule.
- An inspection and the worker authorized by its result use one continuous
  capacity reservation. The slot transfers from inspection to worker without
  briefly authorizing unrelated work between them.
- The orchestrator fills every available slot, waits when undispatched items in
  the work set remain behind active Jobs, and reuses each slot after exact
  terminal result consumption, milestone projection, and required cleanup.
- The orchestrator waits for every worker it dispatches to become terminal and
  projects its strongest valid result before completing the invocation. The
  final worker wave is not left for an ordinary later wake to finalize.
- A successful invocation ends only after every PVC in the work set is
  conclusively a no-op or has had its dispatched work safely resolved,
  projected, and cleaned.
  Safely resolved component failures contribute to a nonzero aggregate result
  but do not stop independent PVCs. Uncertain evidence is preserved, reported,
  and never converted into success merely to drain the work set.
- The fixed work set, one-attempt limits, worker active deadlines, and caller
  context bound the invocation. If the process is interrupted, later recovery
  resumes from Kubernetes resources and PVC milestones rather than from a
  private in-memory queue.
- An API error that prevents proving whether a worker or inspection is active
  stops new dispatch for the affected PVC without deleting uncertain work.

## 15. Inspection and troubleshooting

The primary inspection surfaces are intentionally ordinary:

- CronJob status and Job and Pod status while those objects exist for overall
  execution.
- Worker logs while a worker exists, and externally retained logs thereafter,
  for detailed backup, verification, retention, prune, and restore diagnostics.
- PVC milestone annotations for the most recent completed backup,
  verification, prune, and restore.
- `restic snapshots` and its tags for complete and verified repository state.
- CSI VolumeSnapshot, temporary PVC, and worker state while a run is active.

The optional exporter lists only enabled PVCs at startup and periodically in
the configured scope. Scrapes read the last complete scan. A failed list keeps
the previous timestamp and values. Counts are absent until a scan succeeds.
Installation gauges show coverage, distinct unhealthy PVCs and scan time.
Only affected PVCs have series by namespace, claim and reason. In addition
to stored failures, the exporter computes missing, invalid and overdue state
from the CronJob schedule, effective time zone, intervals and completion grace.
These derived conditions never become PVC state.

The application logs one concise per-PVC summary containing the independent
component outcomes and exact current snapshot ID. It does not copy failure
messages, command output, or stack traces into Kubernetes annotations.

## 16. Security boundary

- Restic passwords enter workers through Secret references, never command-line
  arguments or generated shell source.
- Read-only inspection Jobs mount the NFS repository PVC read-only and cannot
  mount a source, clone, verification, or restore-target PVC.
- User-controlled annotation values are parsed and validated before they are
  used as names, paths, selectors, or Restic arguments.
- Restore accepts only a full lowercase hexadecimal Restic snapshot ID.
- Backup clones are mounted read-only.
- Restore targets and verification PVCs are mounted read-write only by the
  worker that needs them.
- RBAC grants only the Kubernetes operations required for PVC discovery and
  milestones, snapshots, temporary and NFS PV/PVC resources, namespace
  credentials, Jobs, Pods, and logs.
- The exporter has a dedicated account with only PVC list access. It consumes
  policy through required ConfigMap keys and needs no NFS access or Restic
  credentials.
- Resource names alone never authorize normal use or cleanup.

## 17. Required verification

Local tests must cover:

- Configuration defaults and per-PVC overrides.
- Backup interval due/not-due handling, worker-time finalization, manual
  CronJob-derived invocation behavior, and one-shot force-backup consumption.
- Repository paths and tag parsing.
- Restic exit statuses 0, 1, and 3.
- Snapshot ID changes after tag updates.
- Temporary clone and verification PVC capacity precedence across snapshot
  restore size, bound PV capacity, and PVC status capacity, including refusal
  when no positive value exists.
- Abandoned candidate cleanup and explicit complete-parent selection.
- Backup success with verification or maintenance failure.
- Verification due, not due, success, and failure, including suppression and
  later retry of retention/prune after a due verification failure.
- Retention filtering and current-snapshot preservation.
- Global prune cadence and retry after failure.
- Active-worker reattachment, worker expiry, terminal finalization and
  deletion, and fresh restart of partial preparation.
- Crash recovery after `backup-complete` is added but before the PVC milestone
  and current-run cleanup are patched.
- Read-only repository inspection for absent, readable, unreadable, ambiguous,
  current-run, newest-complete, and exact-ID cases; inspection must not issue
  repository-mutating Restic commands.
- Same-invocation inspection completion, result consumption, and backup or
  restore worker dispatch, including created and reattached zero-Pod intervals
  for exact non-terminal inspections and workers, and an active-to-terminal
  observation transition.
- Fixed-work-set processing through terminal worker results, milestone
  projection, and cleanup before orchestrator success.
- Minimal PVC milestone patches, failure union, UID and conflict checks, and
  conditional resolution only after full backup success and cleanup.
- Schedule-aware freshness, bounded reason labels, complete-scan publication
  and recovery after exporter restart.
- Empty-only restore, default selection, exact-ID rollback, active-mount
  refusal, one-shot non-empty authorization, refusal after a partial restore
  failure until fresh authorization, and successful baseline creation.
- Minimal NFS create-or-validate behavior and refusal of partial, unmanaged, or
  incompatible pairs.
- Label-authorized explicit cleanup and repository-data preservation.
- Concurrency, including active or uncertain inspection Jobs, continuous
  inspection-to-worker slot transfer, capacity reuse across multiple worker
  waves, and independent PVC failure isolation.

The integrated Kubernetes suite must run against a disposable dedicated minikube
cluster. It verifies the supported product workflow from clean prerequisites;
it does not require production code to repair arbitrary pollution left by an
earlier test run. A broken integrated environment is recreated rather than
becoming a new production reconciliation requirement.
