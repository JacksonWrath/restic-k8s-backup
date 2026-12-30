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
- General migration from earlier repository layouts, metadata formats,
  resource labels, or pipeline state. The only label migration is adding
  the namespace to existing managed NFS PVs as described in sections 12 and 13.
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
- The configured CSI driver supports VolumeSnapshots and creating filesystem
  PVCs from them. The storage class can bind temporary claims before a
  worker Pod is scheduled.
- The NFS share is reliable enough for Restic and is reachable from target
  namespaces.
- The Restic password is supplied through a Kubernetes Secret.
- Workloads are scaled down before restore. The application also refuses to
  restore while another active Pod mounts the target PVC.
- Pod logs may be retained outside Kubernetes. Kubernetes resources and PVC
  annotations carry orchestration state, bounded failure codes and recovery
  capacity warnings. Detailed diagnostics stay in logs.
- An empty restore volume may need more storage than the source. Restic
  writes ordinary files and does not preserve the original hole map.
  Successful comparison proves neither physical allocation nor application
  reservations or future write headroom. The operator provisions application
  targets and handles any expansion separately.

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
- `backup.restic.io/restore-capacity`, an absolute Kubernetes storage
  quantity such as `120Gi`. Parse with `resource.ParseQuantity` and require
  a positive exact whole byte count in range before conversion. Compare
  quantities numerically. Absence means automatic verification sizing and
  no explicit minimum in restore-only mode.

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

This annotation is ignored outside restore-only mode. After successful
preflight including capacity checks, the orchestrator removes it with an
exact compare-and-patch before creating the Restore Job, whether the target
is currently empty or non-empty.
If that patch fails, the restore does not start. A consumed authorization
is never reinstated, even if a final safety check or Job creation fails.
A successful restore clears only a matching snapshot override.

Invalid global configuration fails before work begins. Invalid PVC-specific
configuration fails only that PVC and does not stop independent PVCs from
being processed.

## 6. Resource identity and ownership

Every Kubernetes resource created by the application has these stable labels:

```text
backup.restic.io/managed-by=restic-k8s-backup
backup.restic.io/instance=<cluster-name>
```

Managed NFS PVs also carry `backup.restic.io/namespace=<claim-namespace>`
so a namespace cleanup can select cluster-scoped volumes directly.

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

A verification continuation is a second serial Job in the same backup
operation and run. Pin the source, snapshot, clone, first verification claim,
replacement claim and observed Job identities across the handoff. Revalidate
UIDs, binding, source, run, operation, labels, immutable specifications,
snapshot data source and deletion state before use or ordinary removal.
The handoff cannot grant authority over a same-named replacement.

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

Resolve a pending `backup.restic.io/verification-retry` before no-op, force,
replacement or restore dispatch. Restore-only mode cannot start a verification
continuation. An accepted retry needs the original, exact failed worker result.
A repository inspection cannot authorize it.

In normal mode, a PVC without pending work that is conclusively not due from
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

When verification is due, create an empty temporary claim at the same
resolved capacity unless `restore-capacity` specifies an explicit first
request. This can test a smaller fresh volume. Neither the clone request nor
any application PVC is changed. Check the bound size against the request.
The worker mounts the verification claim read-write.

Evaluate verification only for a scheduled or forced backup. When enabled,
verification is due at a missing or expired verification timestamp. An
unresolved `verification-capacity-warning` also requests verification if
the larger attempt has not succeeded or if the first-attempt setting in
that warning differs from the current override. Adding or removing an override
counts as a change, as does changing its numeric value. With no warning,
even an older milestone needs no extra metadata and configuration changes
wait for the usual interval. A zero verification interval disables every
such check. Freeze the setting with the run, including absence.

Failures before worker creation cause the run's temporary resources to be
cleaned and the PVC to be retried from the beginning on the next opportunity.
There is no benefit in reconstructing a partially prepared snapshot or clone.

### 8.3 Serial workers

The initial backup Job performs Restic operations in sequence. Only a
confirmed verification target shortfall allows a second Job as described
below. The Jobs never overlap or run internal parallel Restic processes.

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
10. After successful retention, runs prune when the global prune interval
    is due.
11. Writes one small structured termination result containing the exact backup
    snapshot ID and completion time plus separate verification, retention, and
    prune outcomes.

The clone remains an independent reference for verification. The comparison
allows an absent entry only for a source Unix socket omitted by Restic. It
counts those omissions and still rejects lookup errors, type changes and
extra paths.

Both verification and recovery restore `<full-ID>:/source` with ordinary
writes and `--exclude-xattr security.selinux`. Only an authorized application
overwrite adds `--delete`. Keep Restic locking and one active writer.

#### Confirmed verification target exhaustion

Only the Restic process adapter may classify target block exhaustion. Drain
both streams through bounded readers and validate complete JSON records
before diagnostic truncation or redaction. For pinned Linux Restic 0.18.1
require exit 1, the expected final error, and at least one restore item
error. Every error must be the supported `write` failure for the exact
validated item under the target with the canonical ENOSPC message. Require
target filesystem statistics showing zero available blocks and at least
one free inode.
Unknown, mixed, oversized, truncated or ambiguous evidence, backend errors,
quotas and inode exhaustion do not qualify. Recheck on each binary upgrade.

Use the typed code `restore_target_enospc` only on failed verification
restore or failed explicit restore. Keep the complete structured result
within 4,096 bytes. Never classify from logs, an aggregate summary, a Job
timeout or a missing result.

After a confirmed first shortfall allow one additional attempt on a fresh
claim. For the greater of first request and bound capacity `B`, request
`roundUpMiB(B + max(ceil(B / 5), 8 MiB))` with checked arithmetic. Require a
bound capacity at least that request and strictly greater than the first
bound size. Overflow prevents the retry. Never automatically change the
configured capacity or size a volume from logical file length.

The `verify-retry` worker must prove the original full ID, unique run, source
tags, completion state and unchanged snapshot time. It never initializes,
unlocks, selects a parent, or backs up again. Restore into a new exclusive
directory on the larger volume. Compare against the same read-only clone.
After a successful comparison, tag `verified`, validate the changed full ID,
source and run tags and snapshot time, then perform the original retention
and due prune once. Preserve the current run in retention.

The orchestrator observes every worker it dispatches until the Job becomes
terminal. It consumes the strongest valid structured result, projects every
achieved milestone, performs the applicable handoff or ownership-validated
cleanup, and releases the slot for another PVC only after the run drains.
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

A first or larger success advances this timestamp. A failure leaves it
unchanged. Keep no additional capacity history on healthy PVCs. A larger
success with unchanged settings returns to the ordinary verification interval
even while the warning remains.

When prune succeeds, the source PVC updates:

```text
backup.restic.io/last-prune-completed-at=<timestamp>
```

This timestamp exists only to enforce the global prune interval. A failed or
interrupted prune leaves it unchanged.

### 8.5 Independent component outcomes

- A failed Restic backup command never qualifies for `backup-complete`.
  If tagging succeeds but readback fails, the tag can exist even though
  the worker cannot report a backup milestone. Recovery must validate the
  exact completed snapshot for the current run before recording it.
- Terminal verification failure does not revoke `backup-complete` or the
  backup milestone. Only successful verification and tag readback prove a
  new verification milestone.
- A terminal verification failure skips retention and prune for that run.
  The prune timestamp stays unchanged. Retention has no timestamp. A later
  successful backup runs retention and any due prune if verification succeeds
  or is not due.
- Retention or prune failure does not revoke a completed backup.
- Any terminal verification, retention, or prune failure makes the worker and
  orchestrator unsuccessful. A fully successful continuation exits zero and
  preserves all achieved milestones. The parent still exits nonzero for
  the initial shortfall, even with monitoring disabled.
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

#### Capacity warnings

Always record a confirmed verification shortfall in a separate
`backup.restic.io/verification-capacity-warning`. Keep the run, original
override or automatic setting, initial request and bound capacity, retry
request when representable, and exact completed snapshot ID. This represents
`restore_target_enospc` until a proved larger success records the actual
verified bound size and updated full snapshot ID. Then report
`verification_larger_target_used`. The size describes a tested volume only.
A `verified` tag alone never conveys capacity.

Avoid accumulating a provisional `verification_failed` on the first shortfall.
Record additional terminal failures independently. A later poll or unrelated
backup inherits no nonzero status from the warning. Clear only after a
distinct backup verifies on its first attempt at the intended capacity,
succeeds at every required step and finishes cleanup. Guard the clear by UID,
run, completion time, observed warning and unchanged policy. An edit alone,
a larger success, a backup without verification, a restore, inspection or
interrupted cleanup cannot clear it.

Track confirmed explicit restore capacity failures separately on the target
in `backup.restic.io/restore-capacity-problem`. This contains only
`restore_target_undersized` or `restore_target_enospc`. A successful explicit
restore clears it. Backups preserve it. It never conveys authorization or
changes scheduling.

### 8.6 Retention and pruning

Global daily and weekly retention defaults apply to every repository. A PVC
may override either value.

After each successful backup, Restic forget applies the resolved policy only
to `backup-complete` snapshots, unless verification was due and failed in that
invocation. When the continuation succeeds, it applies the original policy
once. The current run's completed snapshot is always kept. Tags are not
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
- Ordinary incomplete backups may be cleaned and replaced once in the
  invocation. Never replace a failed application restore or a consumed
  verification continuation.
- After a completed interrupted run is finalized, a new worker is created only
  when the backup interval is due or the PVC carries a force-backup request.
- Each worker has a configurable active deadline. An old terminal Job
  cannot by itself authorize new dispatch or bypass the worker limit.
  Keep reservations for active work, handoffs and unresolved evidence.
- If the orchestrator itself is interrupted, the next invocation reattaches
  exact active work or consumes exact terminal evidence. Interruption is a
  recovery path, not the ordinary boundary between inspection, worker
  dispatch, worker completion, and milestone projection.

### Verification handoff

1. Require a matching `current-run`, exact failed Job and Pod, and valid
   result proving backup completion, due verification, the typed shortfall
   and no maintenance. In one conditional patch project the backup milestone
   and exact snapshot time, remove `current-run`, and write the warning and
   bounded temporary `verification-retry` record. Preserve the post-completion
   full ID, pinned identities and original inputs including image, deadline,
   capacity, retention and prune decision. Check UID, resource version and
   observed state. No evidence deletion or clearing before this transition.
2. Reconcile the recorded phase before new work. Wait for exact first Job and
   Pod deletion, then delete only the first scratch PVC and await disappearance.
   Keep the snapshot and clone. Bound preparation by a persisted deadline
   based on the original worker deadline. Pin the separate, freshly bound
   scratch UID before dispatch. Never recreate a missing pinned claim.
3. Reconcile the deterministic Job name against the exact contract. Pin its
   UID once observed and reattach compatible work. Use the original active
   deadline, zero Job backoff and no container restarts. A lost known Job,
   contradictory identity or uncertain API observation cannot authorize
   another retry. Before any Restic action, exclusively create the work
   directory on the pinned fresh volume. Only its creator proceeds. Never
   remove or reuse it. This bounds actual retry work even after a lost
   create response or duplicate Pod start.
4. Project every proved milestone and mark the handoff consumed in the same
   conditional patch. A conclusive preparation failure records its reason
   and ends the retry. Missing termination evidence cannot prove a component
   timestamp or maintenance success. Retain the backup and capacity warning
   and report `worker_result_failed` when evidence is lost. Never substitute
   inspection for failed projection of a readable result. Preserve unresolved
   ambiguity and its evidence.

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

During a verification handoff, preserve the original clone and snapshot
until the continuation is consumed. Then clean the exact continuation Job,
Pod, scratch PVC, clone and snapshot in dependency order. Retire the temporary
record only after cleanup. A consumed record permits cleanup only on replay.
An unresolved projection preserves the worker and artifacts.

When the first verification attempt needs no continuation, record the
worker result, then save the resource identities in the source PVC's
`backup.restic.io/verification-cleanup` annotation before deleting the Job.
After an interruption, resume the remaining deletions before evaluating
new work. Remove the annotation only after cleanup finishes. Resuming
cleanup cannot clear a capacity warning or failure marker.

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
4. Confirms the target UID, binding and actual capacity, with no pending
   filesystem resize. A confirmed bound capacity below `restore-capacity`
   reports `restore_target_undersized` and both sizes. An unknown capacity
   or incomplete binding is a separate prerequisite failure. A prior
   verification shortfall warrants a warning even without a configured floor.
5. Proves that no other active Pod mounts the target. The restore worker
   enforces emptiness apart from an allowed filesystem root directory such
   as `lost+found`, unless explicitly authorized.
6. If `backup.restic.io/restore-allow-non-empty` is present, consumes it with an
   exact compare-and-patch after preflight. Recheck target identity,
   annotations and mount safety before dispatch. A preflight refusal starts
   no Restore Job. A successful dispatch pins the target UID on the immutable
   Job template, mounts the target read-write and restores the exact resolved
   ID. Reattachment rejects a different UID and projection requires the full
   authorized snapshot ID.
7. Waits for that exact Restore Job to become terminal and consumes its
   bounded result. A successful result must match the authorized snapshot
   ID before the orchestrator records the two restore milestones.

   ```text
   backup.restic.io/last-restore-snapshot=<full-snapshot-id>
   backup.restic.io/last-restore-completed-at=<timestamp>
   ```

8. Clears a matching `backup.restic.io/restore-snapshot` after successful
   readback of the PVC update. Preserve any newer selection.
9. Deletes the safely resolved terminal Restore Job and Pod before considering
   the PVC complete for the invocation.

When resuming a prior Job, validate its target UID and the exact authorized
snapshot. A recovered backup leaves the restore request pending and requires
fresh restore inspection. A recovered restore can satisfy the original
request for its exact ID if the request is unchanged and there is no pending
consent. For an implicit newest selection, compare against a fresh read-only
inspection while retaining the Restore Job as evidence. Neither a mismatch
nor interruption of that comparison can authorize a second application
restore. A retained Restore Job whose target cannot be confirmed blocks
recovery for that claim.

A successful restore milestone is a valid local baseline for later normal
backups. It does not claim that restore created a backup or that the restored
snapshot was verified.

A failed restore may have partially written the target. Never resize an
application PVC or automatically retry an application restore, including
when reconciling a failed Job. Require a new explicit invocation with fresh
checks. Provision an adequately sized empty volume or arrange suitable
expansion separately and confirm filesystem resize completion. A non-empty
target requires fresh explicit authorization.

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
| Both exist and have matching management labels | Validate the configured export and pair relationship, add the PV namespace label if missing, then use the pair |
| Either same-named object lacks matching management labels | Fail without touching either object |
| Only one half exists | Fail and instruct the operator to run explicit cleanup |
| The managed pair conflicts with configuration | Fail and instruct the operator to clean up and recreate it |

An existing namespace label must match the claim namespace. A conflict
prevents reuse and leaves the label untouched. When adding the label, require
the observed PV UID, labels and claim reference to remain unchanged.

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
Both stable management labels establish ownership. Cleanup does not reconstruct
pipeline graphs or validate historical immutable specifications.

Before any deletions, list this installation's PVs missing the namespace
label once. Add it only where a valid claim reference identifies a namespace
in scope. This covers prebound volumes even if creating the PVC failed.
Stop before deletion if a required label patch fails.

Cleanup proceeds in dependency order:

1. Managed worker Jobs and Pods.
2. Managed verification and clone PVCs.
3. Managed VolumeSnapshots.
4. Managed namespace credential Secrets.
5. Managed namespace NFS PVCs and PVs.

Before deletion, each object is read again and must still have both stable
management labels. Each namespace pass preserves an NFS PVC and its PV when
an active Pod mounts the claim. Select PVs by both stable labels and the
namespace label. Require the freshly read namespace label and `spec.claimRef`
to agree with the current namespace. Preserve ambiguous PVs. Cleanup does
not force finalizers, delete unrelated Pods, or touch same-named unmanaged
resources.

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
- Poll at least as often as the backup interval. A backup that becomes due
  just after a poll can wait until the next poll. Missed schedules, a
  running invocation or a lack of free worker slots can delay it further.
- A normal or restore-only invocation captures one fixed work set from its
  initial enabled-PVC discovery. New PVCs and requests that appear afterward
  must wait for the next invocation.

  Each PVC keeps its original force request, restore selection and consent
  through recovery. Before dispatch, recheck those inputs against the live
  PVC and preserve requests that changed since discovery.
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
  briefly authorizing unrelated work between them. Keep that slot through
  verification handoff, provisioning, continuation, projection and cleanup.
  After restart, gate new dispatch on available capacity even if the original
  failed worker has already terminated or the configured limit decreased.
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
These derived conditions never become PVC state. Validate both capacity
markers independently and report their three bounded reasons through
`restic_backup_problem`. Count each affected claim once. Expose the bound
size of a successful larger target as `restic_backup_verified_capacity_bytes`
only while its warning exists. Never put sizes or IDs in labels. Allow time
for provisioning and both Jobs when setting completion grace. See the
[error reference](ERRORS.md) for diagnosis and resolution.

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
- Validate frozen inputs against trusted installation configuration. Neither
  warnings nor retry records can select arbitrary commands, paths, images or
  resources. Never probe an application target by writing to it.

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
- Capacity parsing, numeric equivalence, addition and removal of overrides,
  old and healthy milestones, mid-run edits, failed early checks, unchanged
  fallback settings, disabled verification and overflow-safe retry sizing.
- Restore JSON framing and filesystem corroboration, rejection of mixed and
  ambiguous evidence, bounded termination messages and both capacity outcomes.
- Same-snapshot continuation, changed tag IDs, restart at handoff and cleanup,
  duplicate starts, lost evidence, worker limits and warning persistence
  through exporter restart. Verify application preflight before consent,
  incomplete resizing and no automatic retry after failure.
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
