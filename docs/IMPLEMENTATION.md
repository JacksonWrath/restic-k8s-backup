# Implementation and Operations Guide

`restic-k8s-backup` is a finite Go CLI run by a Kubernetes CronJob. It is not a
long-running controller and does not define custom resources. The approved
behavioral contract is [DESIGN.md](DESIGN.md).

## Package boundaries

- [`cmd/backup-orchestrator`](../cmd/backup-orchestrator) starts the finite
  process, loads configuration, creates Kubernetes clients, and returns the
  aggregate outcome.
- [`cmd/backup-metrics-exporter`](../cmd/backup-metrics-exporter) runs the
  optional HTTP server. [`internal/metrics`](../internal/metrics) evaluates
  PVC metadata and publishes the last complete scan.
- [`internal/config`](../internal/config) owns flags, defaults, validation,
  mode selection, image validation, and PVC retention-policy overrides.
- [`internal/run`](../internal/run) owns validated run IDs, full snapshot IDs,
  labels, annotations, operations, and bounded worker/inspection results.
- [`internal/repository`](../internal/repository) owns per-PVC repository
  paths, frozen Restic tag parsing, exact snapshot selection, and retention
  arguments.
- [`internal/restic`](../internal/restic) owns backup, restore, and read-only
  inspection execution. The backup worker performs backup, optional
  verification, retention, and due prune in sequence.
- [`internal/kube`](../internal/kube) owns the concrete Kubernetes resource
  facade: discovery, Jobs and Pods, snapshots, temporary PVCs, NFS
  infrastructure, credentials, and label-authorized cleanup.
- [`internal/orchestrator`](../internal/orchestrator) owns per-PVC scheduling,
  inspection, lifecycle decisions, milestone projection, recovery, and
  cleanup of temporary artifacts.
- [`jsonnet`](../jsonnet) renders the CronJob, service account, RBAC, and
  deployment defaults.

## Configuration and flags

For normal and restore-only invocations, supply `--nfs-server`, `--nfs-path`,
`--restic-image`, `--backup-interval`, `--prune-interval` and
`--worker-active-deadline`. Jsonnet supplies the intervals and deadline
from its defaults unless overridden. The table includes optional flags
and describes the CLI defaults.

| Flag | Meaning |
| --- | --- |
| `--namespace` | Optional PVC namespace scope; empty scans all permitted namespaces. |
| `--restic-secret-namespace` | Source password Secret namespace. Falls back to `POD_NAMESPACE`, then `--namespace`, then `default`. |
| `--nfs-server`, `--nfs-path` | Required NFS server and export path. |
| `--nfs-subpath`, `--nfs-csi-driver` | Optional subdirectory under the export and driver name (default `nfs.csi.k8s.io`). |
| `--default-snapshot-class` | Default CSI `VolumeSnapshotClass` (`rook-ceph-block`). Must be nonempty in normal mode. |
| `--restic-secret-name`, `--restic-secret-key` | Source Restic password Secret and key. Defaults are `restic-repository-password` and `password`. |
| `--restic-image` | Required immutable combined image for workers. A digest or semantic-version tag is required, except `homelab/backup-orchestrator:local` for the local minikube environment. |
| `--cluster-name` | Identifies the cluster and determines each repository root. Defaults to `kubernetes`. |
| `--backup-interval` | Positive per-PVC backup interval. |
| `--verification-interval` | Non-negative verification interval. The default `0s` disables verification for new backups. |
| `--prune-interval` | Positive global per-repository prune interval. |
| `--record-backup-problems` | Record persistent PVC failures. Disabled by default and accepted only in normal mode. |
| `--max-workers` | Maximum active backup/restore workers and read-only inspections; defaults to `1`. |
| `--worker-active-deadline` | Positive worker deadline. |
| `--default-keep-daily`, `--default-keep-weekly` | Non-negative retention counts (defaults `7` and `4`). At least one must be positive. |
| `--log-level` | `debug`, `info` (default), `warn`, or `error`. |

The orchestrator first tries in-cluster Kubernetes credentials. If those
are unavailable, it reads the kubeconfig file named by `KUBECONFIG` or,
when unset, `$HOME/.kube/config`. Check the selected context before running
the CLI locally. The exporter requires in-cluster credentials.

The mutually exclusive modes are:

- normal mode (the default), which backs up due enabled PVCs;
- `--restore-only`, which processes explicit restores and never starts normal
  backups; and
- `--cleanup-managed-resources`, which needs only `--cluster-name` and optional
  `--namespace` and deletes label-authorized Kubernetes resources.

There are no dry-run, retention-only, bootstrap, adoption, automatic-restore,
or repository repair modes.

## PVC contract and status

A PVC opts into backup with the label:

```text
backup.restic.io/enabled=true
```

The supported PVC annotations are:

| Annotation | Meaning |
| --- | --- |
| `backup.restic.io/force-backup=true` | One immediate normal backup request; it is atomically consumed when a new run is recorded. |
| `backup.restic.io/snapshot-class` | Per-PVC `VolumeSnapshotClass` override. |
| `backup.restic.io/retention-keep-daily` | Per-PVC daily retention override. |
| `backup.restic.io/retention-keep-weekly` | Per-PVC weekly retention override. |
| `backup.restic.io/restore-capacity` | Optional absolute first verification request and minimum bound capacity for application recovery. See [recovery sizing](#recovery-sizing). |
| `backup.restic.io/restore-snapshot` | Optional full lowercase 64-character snapshot ID for restore-only mode. |
| `backup.restic.io/restore-allow-non-empty=true` | One-shot authorization to restore to a non-empty target in restore-only mode. |

The orchestrator owns the optional [`backup.restic.io/backup-problems`](#backup-health-exporter)
annotation and the following verification and recovery annotations. Keep
these out of declarative PVC overrides. All use the `backup.restic.io/` prefix.

| State | Lifetime |
| --- | --- |
| `verification-retry` | Temporary handoff through cleanup. Never edit or use it to restart work. |
| `verification-cleanup` | Temporary first-attempt resource identities, removed after the last deletion is confirmed. |
| `verification-capacity-warning` | Initial shortfall, including any proved larger success, until a later backup verifies on its first attempt and finishes all required work and cleanup. |
| `restore-capacity-problem` | Confirmed application target shortfall until a successful explicit restore. |

The orchestrator temporarily writes `backup.restic.io/current-run` before it
creates mutable backup resources. On success it records
`last-backup-run` and `last-backup-completed-at`, then clears `current-run`.
The completion timestamp is the exact Restic snapshot `time` read after the
snapshot receives `backup-complete`; it is never a CronJob or PVC-finalization
time. `last-verification-completed-at` and `last-prune-completed-at` advance
only after their respective components succeed. A successful restore records
`last-restore-snapshot` and `last-restore-completed-at`.

Every application-managed resource has both stable labels:

```text
backup.restic.io/managed-by=restic-k8s-backup
backup.restic.io/instance=<cluster-name>
```

Ephemeral work also carries a run ID, source PVC, and `backup` or `restore`
operation label. Names alone never establish ownership.

### Upgrading existing NFS volumes

Managed NFS PVs carry `backup.restic.io/namespace` with the namespace of
their claim. Deploy the updated Jsonnet ClusterRole with the image so the
orchestrator can `patch` persistent volumes. The next backup or restore
invocation that prepares an existing namespace validates the managed pair
and adds the missing label in place. This works even when no backup is due.
It leaves the binding, other labels and repository data intact.

An existing label with a different or empty value blocks reuse. Inspect the
PV's management labels, `spec.claimRef` and the PVC's `spec.volumeName`
before correcting a discrepancy. The orchestrator never overwrites a
conflicting namespace label.

## Normal backup workflow

The Cron schedule determines when the orchestrator checks for work. Each
invocation discovers enabled PVCs and their requests once and accounts for
active Jobs. Set requests before starting the Job. The orchestrator rechecks
the live PVC before dispatch and leaves later requests for the next
invocation. A safely resolved failure on one PVC lets the others continue.

A backup is due when there is no prior successful backup, the full
`--backup-interval` has elapsed since the snapshot time, or the PVC has a
force-backup request. A PVC with no pending work and no backup due skips
repository inspection. Jobs created manually from the CronJob use the
same per-PVC checks.

After recovering a successful application restore or finishing cleanup of a
prior backup's verification retry, normal mode checks once whether a backup
is due. A retry for a backup started in this invocation cannot trigger a
second backup. A failed application restore requires explicit recovery.

Before creating mutable work, a read-only inspection Job obtains exact
repository facts. The orchestrator waits for the exact inspection, consumes
and deletes it, and continues from its bounded result in the same invocation.
Normal backup may initialize an absent repository only when the PVC has no
local backup or restore baseline. A complete repository without a local
baseline is refused; use restore-only mode instead. The application never
adopts a repository or automatically restores a PVC.

For an accepted run, the orchestrator records `current-run`, creates a CSI
snapshot, and waits for it to become ready. It sizes the read-only clone from
the first positive value among the snapshot's `status.restoreSize`, the exact
bound source PV's `spec.capacity.storage`, and the source PVC's
`status.capacity.storage`. It does not use the source PVC request. If no source
provides a positive capacity, preparation fails. An empty verification PVC is
created only when verification is due, using the resolved capacity or the
explicit `restore-capacity` override.

The clone and verification claims inherit the source PVC's storage class.
Both must bind before the orchestrator creates their worker Job. A class
that waits for a consuming Pod can leave the clone pending indefinitely.
The worker's active deadline does not cover the clone wait.

The initial backup worker follows these steps in sequence.

1. Open or initialize the exact per-PVC repository.
2. Remove stale Restic locks and exact abandoned candidates after the
   orchestrator has proved that no older worker is active.
3. Back up the read-only clone with the stable source and run tags.
4. Validate and tag the exact snapshot as `backup-complete`.
5. When due, restore that exact snapshot to the verification PVC and compare
   its contents and tree with the clone before adding `verified`.
6. If verification succeeded or was skipped, apply retention only to
   `backup-complete` snapshots, grouped by source path within the PVC
   repository so successive worker hostnames share one policy.
7. Run due prune after retention succeeds.

Backups include `lost+found` and its contents. Restic captures extended
attributes normally, including readable SELinux labels. Verification and
restore-only recovery always restore `<full-snapshot-id>:/source` with
`--exclude-xattr security.selinux` and ordinary writes. The filter prevents
Restic from setting or removing SELinux labels. For example, the original
`lost+found` may have no stored label, but the kernel can label the directory
Restic creates on the target and deny removal of that label. Other attributes
retain Restic's normal handling.

After a successful restore, verification independently walks the clone and
the restored tree in both directions. It checks paths, entry types, symlink
text and every regular file's bytes, including `lost+found` contents. Restic
omits Unix sockets. The verifier counts an omission in `omitted_unix_sockets`
only when the source inode is a socket and the target lookup reports absence.
A present entry must match the source type. A missing FIFO, symlink or
regular file fails verification, even if its name ends in `.sock`.
Unexpected entries and I/O errors also fail.
`verified` does not certify ownership, permissions, timestamps, hard link
identity, device numbers, extended attributes, SELinux labels or allocation.

A terminal verification failure leaves the backup milestone intact. It
advances no verification milestone and skips retention and prune for that run.
Retention or prune failure never revokes a completed backup, although the
overall invocation reports failure so monitoring can alert.

The orchestrator waits for every worker it dispatches. After a terminal result
is safely consumed and successful milestones are recorded, the exact worker
Job and Pod are deleted. The orchestrator waits for the Pod object to disappear
before deleting temporary snapshots and PVCs, then reuses the released slot
for another PVC in the work set. It exits only after the entire work set has
been processed: each PVC is either a conclusive no-op or has reached safely
resolved terminal projection and cleanup. Uncertain Job identity, unreadable
results, or failed milestone writes preserve the available evidence and
hold a slot for the remainder of the invocation. Other PVCs can use the
remaining slots. If unresolved work holds all slots, the invocation reports
the queued PVCs and exits unsuccessfully.

### Recovery sizing

To test a specific recovery volume, set an absolute storage quantity on the
source PVC. This example requests 120 GiB on the first verification attempt.

```yaml
metadata:
  annotations:
    backup.restic.io/restore-capacity: "120Gi"
```

Use a Kubernetes quantity. After parsing, it must represent a positive
whole byte count within signed 64-bit range. Oversized binary quantities
that saturate during parsing are rejected. For example, `1.5Gi` is valid,
but `1m`, `8Ei` and an empty value are invalid. Invalid configuration can
block even a normal poll with no verification due. Remove the key to return
to automatic sizing. A smaller explicit request is allowed for a fresh
verification claim. It never changes the clone or an application PVC. On recovery,
include the intended setting on a recreated target. Retain it in the
recovery configuration since deleting the source also loses its warnings.

When verification is enabled, a scheduled or forced backup verifies if the
last verification timestamp is missing or the interval has elapsed. The
capacity warning determines whether an earlier test is due.

- Without a warning, a change to `restore-capacity` waits for the normal interval.
- If the warning records no successful retry, verification stays due on every
  eligible backup, even when an earlier verification timestamp is recent.
- If the warning records a successful retry, the usual interval applies
  unless the operator adds, removes or numerically changes the original
  first-attempt setting. Such a change requests verification on the next backup.

For example, if automatic sizing failed at 100 GiB and 120 GiB passed on
retry, setting `120Gi` requests a first-attempt test. Changing `120Gi` to
`122880Mi` alone changes nothing. A capacity edit never triggers a backup.
A zero verification interval disables new verification decisions. Work
already authorized, including a pending retry, retains its original
decision and cannot clear a warning against a changed capacity setting.

If the first verification restore demonstrably runs out of target blocks,
the orchestrator checks the source, snapshot, clone and scratch claim
against the failed Job's recorded identities. A mismatch or read error
leaves `current-run` and the worker evidence in place. When the checks
pass, one update records the backup, warning and retry and clears
`current-run`. The orchestrator removes the first Job, Pod and scratch
claim and retains the snapshot, read-only clone and worker slot.
The single `verify-retry` Job restores the same complete ID on a fresh
larger claim and compares against the same clone. It never backs up again.
The larger request adds the greater of one fifth rounded up or 8 MiB to
the larger of the first request and actual bound capacity, then rounds up
to whole MiB. With no provisioning adjustment, 8 MiB becomes 16 MiB,
64 MiB becomes 77 MiB and 100 GiB becomes 120 GiB. Check quota and available
storage. The request can still be insufficient.

If interrupted, check `verification-retry` before changing the deployment.
Resume with one normal invocation using the original trusted worker image
and active deadline. A mismatch blocks reconciliation. The preparation
deadline covers removal of the first Job, Pod and scratch claim as well as
provisioning the larger claim. It runs from the handoff and does not restart
on the next invocation. The retry Job has its own active deadline.

An interruption can leave a larger claim or retry Job in Kubernetes before
the handoff records its UID. Recovery validates the resource's ownership and
configuration before recording that UID. It can reattach a compatible Job
even after preparation expires. A refused first create ends the retry and
leaves the warning in place.

If a lookup fails, ownership is unclear or a Pod survives its Job, preserve
the handoff and storage. Check API access, management labels and Pod owner
references before running again. If a pinned Job and its Pod are both gone,
the retry ends without proof of verification. No replacement Job runs.

Before accepting the retry result, the orchestrator rechecks the source,
snapshot, clone, larger claim, handoff and affected milestones. After a
write conflict it repeats these checks against the new source version.
A mismatch preserves the unresolved warning and worker evidence. Each
cleanup pass for pinned verification resources is bounded by the worker
deadline. A timeout does not prove deletion.

Resolve pending work before switching to restore-only mode or upgrading the
image. Never delete the record, scratch volume or clone to force a new
attempt. A consumed record can finish cleanup only. Preserve ambiguous
evidence and inspect the parent log before proceeding.

For a first attempt that needs no continuation, the orchestrator saves
`verification-cleanup` after recording the result and before deleting the
Job. If cleanup stops, the next invocation checks the remaining Job, Pod,
scratch claim, clone and snapshot in that order before deciding whether
new work is due. A same-name replacement blocks cleanup. Leave the record
intact and inspect the parent log. Finishing interrupted cleanup runs no
Restic commands and clears neither a capacity warning nor a failure marker.

Blocked verification recovery holds one worker slot per affected PVC, even
after the last Job becomes terminal. This includes interrupted first-attempt
cleanup and conflicting inspections. Other PVCs can use the remaining slots.
If blocked recoveries occupy every slot, the invocation reports failure and
leaves pending work for a later invocation.

| Verification outcome | Backup and verification | Maintenance and status |
| --- | --- | --- |
| First attempt passes | Both milestones advance. A distinct clean run can clear a prior warning. | Retention and due prune run. Normal status. |
| Larger attempt passes | Both milestones advance. The updated full ID has `verified`. | Maintenance runs once. The continuation can exit zero. The parent exits nonzero with `verification_larger_target_used`. |
| Larger verification fails or cannot start | Completed backup remains. Verification time stays unchanged. | Maintenance skipped. Parent exits nonzero with the capacity warning and any independent failures. |
| Later backup without verification | Backup time advances. Warning stays visible. | Normal maintenance and status. |

A failure after successful verification preserves the verification milestone.
Retention failure skips prune.

Inspect the warning's `configured` field (empty means automatic), `initial`
request, `bound` capacity, `retry` request,
and optional `verified` bound capacity. An empty retry request indicates
arithmetic overflow. The recorded run and full snapshot ID identify the
incident. The `verified` tag alone carries no size information. A tested
size is neither a minimum nor a guarantee of usable space.

### Diagnosing verification failures

Use the [error reference](ERRORS.md) and search the parent Job log for
`terminal worker failed`, `verification_failed` or `restore target exhausted`.
Before cleanup the orchestrator logs the PVC, `run_id` and the validated
worker result's `error` field (up to 512 bytes). The `larger verification
outcome` log includes the retry's actual bound size and component results.
`restore exact snapshot for verification` means the restore step failed
before comparison. `compare restored snapshot` means the restore completed
and the comparison failed.

For more detail, use the worker Job name to find its Pod logs while it
exists or in your log archive after cleanup. A failed Restic command reports
the subcommand, exit status and up to 4 KiB of diagnostic text from stderr.
A failed restore logs a bounded diagnostic sample and, when available,
target block and inode counts. A sample matching a line of a multiline
password may be withheld. Classification uses the original records.
Review worker logs for the full context.
File paths can appear in these logs. Diagnostic text stays out of PVC
annotations and metric labels.

For `no space left on device` under `/verify`, capture the snapshot restore
size, both PVC requests and bound capacities before cleanup. In the worker,
check `df -k /source /verify` and `df -i /source /verify`. Compare logical
sizes with allocated blocks on both mounts (for example, `stat -c '%s %b %B'`
on a large file gives bytes, blocks and bytes per block). Check filesystem
overhead, inode limits, quotas and backend limits. The narrow [block
exhaustion classifier](ERRORS.md#restore_target_enospc) can miss real
shortfalls. A generic failure alone cannot establish the cause.

## Restore-only recovery workflow

Use restore-only mode to establish a baseline after recreating a cluster or
to roll back a named snapshot. Each invocation considers **every enabled PVC
in scope**. Jsonnet renders a CronJob even with `restoreOnly: true`. An
unsuspended schedule can start another invocation. Keep scheduling suspended
and use a single explicit Job.

1. Wait for previous orchestrators to exit. Check for unfinished verification
   handoffs and [resolve them in normal mode](#recovery-sizing). Review the
   target namespace scope and the enabled claims. Resolve retained Restore
   Jobs and preserve their evidence before replacing an application PVC.
2. Stop workloads that mount each target. Use bound filesystem PVCs with
   known capacity and no unresolved resize. The restore worker cannot act as
   the first consumer to trigger binding. Prefer fresh, empty volumes.
   Check prior warnings and preserve the intended `restore-capacity` on
   recreated claims. Label each intended target
   `backup.restic.io/enabled=true`.
3. Omit `restore-snapshot` to choose the newest `backup-complete` snapshot,
   or supply one full 64-character snapshot ID. Prefixes and raw `latest`
   are not accepted.
4. Keep the target empty apart from `lost+found`. For a deliberate overwrite
   only, add `backup.restic.io/restore-allow-non-empty=true`.
5. Run one orchestrator Job with `--restore-only` and the normal NFS, Secret,
   image, cluster, interval, retention, worker and namespace settings. When
   adapting a monitored template by hand, remove `--record-backup-problems`.
   Jsonnet omits it when `restoreOnly` is enabled.
6. The orchestrator checks snapshot selection, target identity, binding,
   actual capacity, completed filesystem resize and mount safety before
   consuming any non-empty authorization. A bound target smaller than
   `restore-capacity` reports `restore_target_undersized` with both sizes.
   Without an override there is no explicit minimum. After these checks,
   the orchestrator consumes any one-shot authorization, even for an empty
   target. It rechecks target identity, annotations, binding, capacity and
   mount safety before dispatch. A refusal starts no Restore Job. Consent
   already consumed is never reinstated.
7. The orchestrator waits for the exact Restore Job. Success must identify
   the authorized snapshot. It records the result and deletes the safely
   resolved Job and Pod. A successful restore milestone becomes a valid local
   baseline. Return to normal mode before resuming scheduled backups and
   workloads.

Restore Jobs record the target PVC UID on the Pod template. Recovery
requires that pin to match the current PVC. Resolve retained Jobs before
replacing a target. Keep other writers stopped throughout recovery.

After recovering a backup, restore-only mode performs a fresh restore
inspection and preflight. After recovering a restore, it records the exact
restored snapshot and checks whether it fulfills the captured request. An
implicit newest request uses a fresh read-only comparison, with the prior
Restore Job retained until inspection finishes. A different snapshot or
renewed overwrite consent leaves the request pending and reports a failure
for the claim.

A successful restore clears the restore capacity problem alongside the
baseline update. It clears the matching snapshot override after readback
when the selection still belongs to the completed request.

A failed restore may leave partial data. Even when reconciling a previous
failed Job, the orchestrator never launches an automatic replacement.
Inspect the failure before another explicit invocation. Use a new empty volume
or arrange [supported expansion](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#expanding-persistent-volumes-claims)
separately. Confirm the new bound capacity and completed filesystem resize.
A non-empty target requires fresh deliberate authorization.

Both empty-target restores and authorized overwrites leave SELinux labeling
to the destination. Check any workload-specific labels before restarting the
workload. Only an authorized overwrite adds `--delete`. Ordinary writes can
allocate more space than the source used. [Restic restore](https://restic.readthedocs.io/en/v0.18.1/050_restore.html)
does not retain the source hole map and can skip matching content on
overwrite. Prefer an empty target when reservations matter. A byte comparison
cannot establish allocation, reservations beyond EOF, future write headroom
or database consistency. Check application requirements before restart.

## Explicit managed-resource cleanup

`--cleanup-managed-resources` is an intentionally destructive Kubernetes
maintenance mode. It selects only resources carrying both stable labels,
revalidates those labels immediately before deletion, and deletes Jobs/Pods,
temporary PVCs, VolumeSnapshots, namespace credentials, and managed NFS
PVCs/PVs in dependency order. It preserves an NFS PVC mounted by an active Pod
and the PV backing that claim.

Cleanup can be the first invocation after an upgrade. Before deleting
anything, it lists managed PVs missing the namespace label once and labels
those with a valid `spec.claimRef` in scope. This includes a prebound PV
whose PVC creation failed. A patch failure stops cleanup before deletion.

Even with `--namespace` omitted, cleanup processes one namespace at a time.
Each pass selects PVs by both management labels and the namespace label.
It rechecks all three labels and the claim reference before deletion. A
missing, malformed or contradictory claim reference leaves the PV in place.

Cleanup never deletes repository directories or other NFS data, never forces
finalizers, and never acts on same-named unmanaged resources. The managed NFS
PV uses retain-style reclaim behavior for this reason.

## Deployment behavior

Jsonnet renders the CronJob with `concurrencyPolicy: Forbid`, `backoffLimit: 0`,
and `restartPolicy: Never`. It stamps the stable labels on the CronJob and its
Pod template, keeps one successful and one failed history entry, and grants
only the concrete Kubernetes permissions required by the implementation.

The orchestrator Job may span multiple inspection and worker waves. It keeps
no durable private queue: its work set is fixed in memory for that invocation,
while Kubernetes resources, Restic tags, and PVC milestones remain the durable
recovery state if the process is interrupted.

### Manual invocations and overlap

Run one orchestrator invocation per installation at a time, including normal,
restore-only, and explicit cleanup invocations. For a manual run, suspend the
CronJob, wait for existing scheduled and manual orchestrators to exit, and then
create one Job from the deployed template. Wait for that Job to finish and
inspect its outcome before resuming the schedule. Suspension affects future
scheduling only; it neither stops active Jobs nor prevents another operator
from starting a manual Job. An interrupted orchestrator may leave exact child
work for the replacement invocation to reattach normally.

Kubernetes [`concurrencyPolicy: Forbid`](https://kubernetes.io/docs/concepts/workloads/controllers/cron-jobs/#concurrency-policy)
is a CronJob-controller scheduling policy, not an installation lock. A manual
`kubectl create job --from=cronjob/backup-orchestrator` copies the template and
can overlap a scheduled or another manual invocation. The installation has no
cross-process dispatch reservation or cleanup lock; `max-workers` and the
inspection-to-worker reservation are not a distributed semaphore. Concurrent
invocations can race on inventory, dispatch, result consumption, and cleanup.
They can exceed the intended worker limit or report missing evidence after
another consumer deletes it. Use `max-workers` within one invocation for
parallel PVC processing.

Exact PVC annotation patches retry Kubernetes resourceVersion conflicts up to
five attempts, checking the PVC UID and every selected precondition on
each attempt. Authorization failures, other API errors, and failed readback
remain errors. One-shot backup and restore requests never become successful
merely because another invocation consumed them. Backup authorization checks
that the inspected run and force request still match, including when either
was absent.

Successful backup projection uses a fresh PVC and atomically records backup
and any achieved verification/prune milestones while clearing `current-run`.
If another consumer has already recorded the same backup run and exact snapshot
completion time, with no current run, projection is idempotent. An interrupted
partial projection can be completed under those same run/time preconditions;
component timestamps cannot move backwards. A changed projection precondition
permits at most five fresh decision attempts. A different current run, a
nonmatching finalized result, or incompatible component state fails closed.
These bounded retries tolerate result-recording races; they do not make the
whole invocation concurrently safe. Successful milestones still precede
ownership-validated worker and artifact deletion, and unresolved projection
preserves its evidence.

Only a missing or malformed termination message from the exact worker allows
backup recovery by repository inspection. If Kubernetes cannot confirm the
worker's identity, or its result names another run or operation, the
orchestrator leaves the worker and its temporary resources in place.

### Recovering a suspended or stale schedule

1. Keep scheduling suspended while inspecting the installation. Use an explicit
   Kubernetes context for every command; check the CronJob's `spec.suspend`,
   schedule, arguments, image digest, and active Jobs/Pods, including manual
   orchestrators. Wait for active orchestrators to exit before starting a
   replacement. Preserve unresolved worker evidence.
2. Build and publish the corrected combined image, pin its immutable digest in
   the deployment source, render and review the configuration, and deploy while
   keeping the CronJob suspended. The orchestrator container image and its
   `--restic-image` worker argument must use the corrected image. Updating the
   template does not update existing Jobs.
3. Resume the CronJob in normal mode in the deployment source and cluster.
   Unsuspending can start a Job immediately, subject to the CronJob's deadline
   and missed-schedule rules. The next normal Job reconciles compatible
   interrupted work and backs up overdue PVCs using their
   `last-backup-completed-at` milestones. If you need an immediate run while
   scheduling stays paused, start one normal manual Job from the corrected
   template and let it finish before resuming the CronJob.
4. Check the Job outcome and per-PVC backup, verification (when due), and
   prune milestones. Inspect CronJob events if no Job starts. Alert on
   suspension, failed Jobs, and stale per-PVC milestones. A successful no-op
   Job alone does not demonstrate a recent backup.

Render the desired configuration before applying it. The normal, verification,
restore-only, and cleanup render shapes are covered by Jsonnet tests. For local
runtime verification, see [TESTING.md](TESTING.md).

## Backup health exporter

Both monitoring options default to off. Add the following to a normal
`backupOrchestrator` configuration. The example assumes the controller uses
UTC and allows four hours to finish all worker waves.

```jsonnet
metrics: {
  enabled: true,
  image: 'example.test/restic-k8s-backup-metrics-exporter:v1.2.3',
  controllerTimeZone: 'UTC',
  scanInterval: '1m',
  completionGrace: '4h',
  serviceMonitor: {
    enabled: true,
    labels: { monitoring: 'example' },
    interval: '30s',
  },
},
```

Omit `serviceMonitor` to run without monitoring CRDs. When enabled, its
labels must match the Prometheus installation's discovery selector. The
monitor targets the named `metrics` port of the `backup-metrics-exporter`
ClusterIP Service. The Service selects only exporter Pods for this installation.
The single-replica Deployment requires its own `metrics.image`. Pin
`ghcr.io/jacksonwrath/restic-k8s-backup-metrics-exporter` separately from the
CronJob and worker `image` (`ghcr.io/jacksonwrath/restic-k8s-backup`). Each
Actions build reports both multi-platform digests. Use matching releases
and the digest for each image. The exporter runs as a non-root user with
`/usr/local/bin/backup-metrics-exporter` as its entrypoint. The CronJob keeps
its single finite container. Restore-only and cleanup renders stand alone.

The exporter uses its own ServiceAccount. A Role in `targetNamespace` grants
only `list` on PVCs there. With an empty scope a ClusterRole permits one
all-namespace list per scan. The exporter has no access to Restic credentials,
worker storage or write operations. The endpoint exposes namespace and claim
names within the cluster. Limit access to intended scrapers.

### Shared policy and rollout

The immutable `backup-policy-<hash>` ConfigMap in the CronJob namespace
contains the effective policy. Both templates expand required environment
keys into direct flags for `--cluster-name`, `--namespace`, `--backup-interval`,
`--verification-interval`, `--prune-interval` and `--worker-active-deadline`.
The exporter also requires `--schedule`, `--time-zone`, `--scan-interval` and
`--completion-grace`. Keys are flag names without leading dashes. Set the
namespace explicitly to the empty string for all namespaces. Use positive
Go durations except that a zero verification interval disables verification
for new backups and suppresses verification freshness checks.

The schedule must be a calendar schedule, such as a five-field cron expression
or `@daily`. Put an explicit IANA zone in top-level `timeZone` to set both
the CronJob and exporter. Leaving it unset preserves the controller's schedule.
Set `metrics.controllerTimeZone` to the controller's effective zone in that
case. Its default is UTC. Enabling monitoring alone never sets the CronJob
time zone. Embedded zones and relative `@every` intervals are unsupported.

Apply the new map with both workloads. A policy change rolls the exporter
and applies to future Jobs. Running Jobs retain their inputs. Keep each older
map until no Pod, Job, CronJob template or retained Deployment revision
references it and its rollback window has closed. Review these references
before pruning old maps. To roll back, restore the prior map and matching
templates together. To disable, set both switches to false, update the
CronJob, then retire the exporter, Service, monitor, account and associated
RBAC through the deployment tooling. Check for obsolete bindings when changing
namespace scope. Managed-resource cleanup leaves these resources alone.

### What a problem means

The normal CronJob opts into `--record-backup-problems`. This cannot reconstruct
past attempts. It stores only a bounded, sorted set of [failure codes](METRICS_EXPORTER.md#stored-failure-reasons)
and an optional blocked backup run. For example, verification can fail after
the backup milestone advances. If the next backup verifies but retention
fails, both reasons remain. Only a later, distinct backup with a successful
Job, an error-free matching result, all originally requested steps including
retention, and successful cleanup clears the observed marker. A cleanup error
adds its own reason. A no-op poll, accepted force request, inspection, restore
or repository-only recovery cannot resolve a failure. A successful larger
verification leaves earlier ordinary failure markers intact because the
initial backup Job failed.

Capacity warnings and explicit restore capacity problems are always recorded.
See [recovery sizing](#recovery-sizing) and [all problem codes](ERRORS.md).
Disabling monitoring stops creation of new `backup-problems` markers.
Existing markers remain active through recovery. Removing the opt-in label
removes a PVC from scans without deleting its marker. Re-enabling the same
claim reveals outstanding failures. If projection fails, inspect the parent
Job and logs. A readable worker result must survive for retry. Even a
separate `milestone_recording_failed` marker cannot replace the milestone
patch. An API outage can prevent all marker writes.

The exporter lists immediately, then every `metrics.scanInterval` (default
`1m`), with a 30-second timeout and no overlapping calls. HTTP scrapes read
only the latest complete scan. A failed list preserves the preceding values
and timestamp. Before the first complete scan only the zero timestamp is
present. A complete empty list reports zero counts.

| Gauge | Meaning |
| --- | --- |
| `restic_backup_enabled_pvcs` | Enabled claims in scope |
| `restic_backup_unhealthy_pvcs` | Distinct claims with at least one problem |
| `restic_backup_last_scan_timestamp_seconds` | Unix seconds of the last complete evaluation |
| `restic_backup_problem` | One sample of 1 per affected PVC and reason, removed on resolution |
| `restic_backup_verified_capacity_bytes` | Actual bound bytes of a successful larger test while its warning remains |

All gauges use `backup_instance` from `clusterName`. The two per-claim gauges
add `pvc_namespace` and `pvc`. Only problem series include `reason`. Three
series cover any number of healthy PVCs. Malformed markers, inconsistent
milestone pairs, noncanonical UTC
timestamps or timestamps more than five minutes in the future produce
`invalid_state`. Valid stored reasons remain visible alongside it.

Let `wake(t)` be the first scheduled poll at or after `t`. Completion grace
`G` defaults to the worker deadline. Allow for queueing, inspections,
multiple waves, both serial Jobs and provisioning because a single worker
deadline does not limit the whole invocation. With backup interval `B`,
`backup_overdue` starts strictly after `wake(lastBackup + B) + G`.
A 02:05 snapshot with a 24-hour interval
and daily 02:00 poll is first due two mornings later. Verification and prune
run only with backups. Their overdue thresholds use
`wake(lastComponent + componentInterval + B) + G`. Ignore verification
freshness when disabled. Retention has no timestamp.

Without a backup, only `backup_missing` applies among freshness conditions.
After the first backup, missing component times produce `verification_missing`
or `prune_missing` when required. Allow a full eligible backup window in
the missing alert's `for` duration. PVC creation does not date opt-in.

### Alert examples

Use independent [Prometheus alert rules](https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/)
for the expressions below. Include the monitoring system's cluster label
in selectors, grouping and joins when querying multiple clusters. Adjust
the target selector to match actual discovery labels. The first rule keeps
a stable identity across exporter Pod replacements.

```promql
max by (backup_instance, pvc_namespace, pvc, reason) (
  restic_backup_problem{reason=~".*_failed|invalid_state|restore_target_enospc|restore_target_undersized|verification_larger_target_used"}
) == 1
```

Use separate alerts for overdue and missing milestones. Only the missing
rule needs the onboarding delay.

```promql
max by (backup_instance, pvc_namespace, pvc, reason) (
  restic_backup_problem{reason=~".*_overdue"}
) == 1
```

```promql
max by (backup_instance, pvc_namespace, pvc, reason) (
  restic_backup_problem{reason=~".*_missing"}
) == 1
```

Check for an absent target and a failing scrape independently.

```promql
absent(up{namespace="backup-system", service="backup-metrics-exporter"})
```

```promql
up{namespace="backup-system", service="backup-metrics-exporter"} == 0
```

For one-minute scans, allow three minutes for a fresh list. Compare coverage
to an independently maintained minimum, here twelve claims for `demo`.

```promql
time() - max by (backup_instance) (restic_backup_last_scan_timestamp_seconds) > 180
```

```promql
max by (backup_instance) (restic_backup_enabled_pvcs{backup_instance="demo"}) < 12
```

Keep parent Job and log alerts. Discovery, namespace preparation, inventory
and configuration failures can occur before any PVC is identified. A failure
resolved between scans can escape sampling. For scheduled parents, use
[kube-state-metrics Job ownership and failure conditions](https://github.com/kubernetes/kube-state-metrics/blob/main/docs/metrics/workload/job-metrics.md).
Manual Jobs need separate coverage.

```promql
(kube_job_failed{namespace="backup-system", condition="true"} == 1)
and on (namespace, job_name)
kube_job_owner{namespace="backup-system", owner_kind="CronJob", owner_name="backup-orchestrator"}
```

Check [CronJob scheduling](https://github.com/kubernetes/kube-state-metrics/blob/main/docs/metrics/workload/cronjob-metrics.md)
separately. For a daily poll, this example allows 26 hours between starts
and uses creation time until the first scheduled run. Adjust for the longest
expected gap and planned suspensions.

```promql
time() - (
  kube_cronjob_status_last_schedule_time{namespace="backup-system", cronjob="backup-orchestrator"}
  or on (namespace, cronjob)
  kube_cronjob_created{namespace="backup-system", cronjob="backup-orchestrator"}
) > 26 * 3600
```

```promql
absent(kube_cronjob_info{namespace="backup-system", cronjob="backup-orchestrator"})
```
