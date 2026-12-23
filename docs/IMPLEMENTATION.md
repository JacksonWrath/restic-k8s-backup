# Implementation and Operations Guide

`restic-k8s-backup` is a finite Go CLI run by a Kubernetes CronJob. It is not a
long-running controller and does not define custom resources. The approved
behavioral contract is [DESIGN.md](DESIGN.md).

## Package boundaries

- [`cmd/backup-orchestrator`](../cmd/backup-orchestrator) starts the finite
  process, loads configuration, creates Kubernetes clients, and returns the
  aggregate outcome.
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

Normal and restore-only modes require these flags (or their Jsonnet-rendered
equivalents):

| Flag | Meaning |
| --- | --- |
| `--namespace` | Optional PVC namespace scope; empty scans all permitted namespaces. |
| `--restic-secret-namespace` | Source password Secret namespace; defaults from `POD_NAMESPACE`, then the target namespace. |
| `--nfs-server`, `--nfs-path`, `--nfs-subpath`, `--nfs-csi-driver` | NFS repository storage configuration. |
| `--default-snapshot-class` | Default CSI `VolumeSnapshotClass`; required in normal mode. |
| `--restic-secret-name`, `--restic-secret-key` | Source Restic password Secret and key. |
| `--restic-image` | Required immutable combined image for workers. A digest or semantic-version tag is required, except `homelab/backup-orchestrator:local` for the local minikube environment. |
| `--cluster-name` | Identifies the cluster and determines each repository root. |
| `--backup-interval` | Positive per-PVC backup interval. |
| `--verification-interval` | Non-negative verification interval; `0s` disables verification. |
| `--prune-interval` | Positive global per-repository prune interval. |
| `--max-workers` | Maximum active backup/restore workers and read-only inspections; defaults to `1`. |
| `--worker-active-deadline` | Positive worker deadline. |
| `--default-keep-daily`, `--default-keep-weekly` | Default non-negative retention policy; at least one must be positive. |
| `--log-level` | `debug`, `info`, `warn`, or `error`. |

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
| `backup.restic.io/restore-snapshot` | Optional full lowercase 64-character snapshot ID for restore-only mode. |
| `backup.restic.io/restore-allow-non-empty=true` | One-shot authorization to restore to a non-empty target in restore-only mode. |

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

## Normal backup workflow

The Cron schedule is a polling cadence, not a backup schedule. On each finite
invocation the orchestrator captures one fixed invocation work set of enabled
PVCs, observes active managed work, and drains the work set without letting one
safely resolved failure stop the others. It does not continuously discover new
work while it runs. A backup is due when there is no prior successful backup,
the exact snapshot completion time is older than `--backup-interval`, or the
PVC has a force-backup request. A PVC with no current run that is locally not
due does not spend capacity on repository inspection. A manually created Job
from the CronJob follows the same per-PVC due check and drains its invocation
work set.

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
created with the same resolved capacity only when verification is due. One
serial worker then:

1. opens or initializes the exact per-PVC repository;
2. removes stale Restic locks and exact abandoned candidates after the
   orchestrator has proved that no older worker is active;
3. backs up the read-only clone with the stable source and run tags;
4. validates and tags the exact snapshot as `backup-complete`;
5. when due, restores that exact snapshot to the verification PVC and compares
   its contents and tree with the clone before adding `verified`;
6. applies retention only to `backup-complete` snapshots, grouped by source
   path within the PVC repository so successive worker hostnames share one
   policy; and
7. runs prune only when due.

Verification failure leaves the backup milestone intact but does not add the
`verified` tag or timestamp; it also skips retention and prune for that run.
Retention or prune failure never revokes a completed backup, although the
overall invocation reports failure so monitoring can alert.

The orchestrator waits for every worker it dispatches. After a terminal result
is safely consumed and successful milestones are recorded, the exact worker
Job and Pod are deleted. The orchestrator waits for the Pod object to disappear
before deleting temporary snapshots and PVCs, then reuses the released slot
for another PVC in the work set. It exits only after the entire work set has
been processed: each PVC is either a conclusive no-op or has reached safely
resolved terminal projection and cleanup. Workers with unresolved results or
unrecorded successful milestones are left intact for a later invocation or
operator inspection and make the invocation fail.

## Restore-only recovery workflow

Use restore-only mode to establish a baseline after recreating a cluster or to
roll back a named snapshot:

1. Recreate the target PVC and scale down every workload that mounts it.
2. Label the PVC `backup.restic.io/enabled=true`.
3. Deploy the orchestrator with `--restore-only` and the normal NFS, Secret,
   image, cluster, interval, retention, worker, and namespace settings.
4. Omit `restore-snapshot` to choose the newest `backup-complete` snapshot, or
   supply one full 64-character snapshot ID. Prefixes and raw `latest` are not
   accepted.
5. Keep the target empty, apart from an allowed filesystem root directory such
   as `lost+found`. For an intentional overwrite, add
   `backup.restic.io/restore-allow-non-empty=true`.
6. The orchestrator proves no active Pod mounts the target and consumes a
   present non-empty authorization with an exact compare-and-patch before it
   creates the Restore Job. A failed or interrupted attempt requires fresh
   authorization.
7. The orchestrator waits for the exact Restore Job, projects its terminal
   result, and deletes the safely resolved Job and Pod. After success, the
   restore milestone becomes a valid local baseline. Remove any restore-only
   deployment/configuration and return to normal mode before resuming scheduled
   backup and workloads.

The optional snapshot override is cleared after a successful restore. A failed
restore can have written partial data; recreate or clean the PVC before trying
again unless a deliberate fresh non-empty authorization is supplied.

## Explicit managed-resource cleanup

`--cleanup-managed-resources` is an intentionally destructive Kubernetes
maintenance mode. It selects only resources carrying both stable labels,
revalidates those labels immediately before deletion, and deletes Jobs/Pods,
temporary PVCs, VolumeSnapshots, namespace credentials, and managed NFS
PVCs/PVs in dependency order. It preserves an NFS PVC mounted by an active Pod.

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
parallel PVC processing. Full overlapping-invocation support would need a
separate approved coordination design.

Exact PVC annotation patches retry Kubernetes resourceVersion conflicts up to
five attempts, reading the PVC and revalidating every selected precondition on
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
