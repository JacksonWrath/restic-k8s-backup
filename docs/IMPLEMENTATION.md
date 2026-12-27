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
| `--record-backup-problems` | Opt into persistent PVC failures for normal backups. Disabled by default. |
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

The orchestrator owns the optional [`backup.restic.io/backup-problems`](#backup-health-exporter)
annotation. Keep it out of declarative PVC overrides.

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

Backups include `lost+found` and its contents. Restic captures extended
attributes normally, including readable SELinux labels. Verification and
restore-only recovery always restore `<full-snapshot-id>:/source` with
`--sparse --exclude-xattr security.selinux`. Sparse writes let Restic leave
some zero ranges unallocated. The filter prevents Restic from setting or
removing SELinux labels. For example, the original `lost+found` may have no
stored label, but the kernel can label the directory Restic creates on the
target and deny removal of that label. Other attributes retain Restic's
normal handling.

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

### Diagnosing verification failures

Search the parent orchestrator Job log for `terminal worker failed` and
`verification_failed`. Before cleanup, the orchestrator logs the PVC,
`run_id` and the validated worker result's `error` field (up to 512 bytes).
`restore exact snapshot for verification` means the restore step failed
before comparison. `compare restored snapshot` means the restore completed
and the comparison failed.

For more detail, use the worker Job name to find its Pod logs while it
exists or in your log archive after cleanup. A failed Restic command reports
the subcommand, exit status and up to 4 KiB of diagnostic text from stderr.
A failed restore with empty stderr uses stdout. Long messages keep the
beginning and end. File paths can appear in these logs. Diagnostic text
stays out of PVC annotations and metric labels.

For `no space left on device` under `/verify`, capture the snapshot restore
size, both PVC requests and bound capacities before cleanup. In the worker,
check `df -k /source /verify` and `df -i /source /verify`. Compare logical
sizes with allocated blocks on both mounts (for example, `stat -c '%s %b %B'`
on a large file gives bytes, blocks and bytes per block). Sparse restore
cannot reproduce every hole. Filesystem overhead, inode limits, quotas and
storage backend limits can also reduce usable capacity. Any restore error
still fails verification.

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

Both empty-target restores and authorized overwrites leave SELinux labeling
to the destination. Check any workload-specific labels before restarting the
workload. Allow room for data that Restic cannot restore sparsely, especially
when updating existing files. Only an authorized overwrite adds `--delete`.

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
Go durations except that zero disables verification.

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
or repository-only recovery cannot resolve a failure.

Disabling monitoring stops creation of new markers. This version continues
maintaining existing markers through recovery. Removing the opt-in label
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

All gauges use `backup_instance` from `clusterName`. Only problem series add
`pvc_namespace`, `pvc` and `reason`. Three series cover any number of healthy
PVCs. Malformed markers, inconsistent milestone pairs, noncanonical UTC
timestamps or timestamps more than five minutes in the future produce
`invalid_state`. Valid stored reasons remain visible alongside it.

Let `wake(t)` be the first scheduled poll at or after `t`. Completion grace
`G` defaults to the worker deadline. Increase it for queueing, inspections
and multiple waves because a single worker deadline does not limit the
whole invocation. With backup interval `B`, `backup_overdue` starts strictly
after `wake(lastBackup + B) + G`. A 02:05 snapshot with a 24-hour interval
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
  restic_backup_problem{reason=~".*_failed|invalid_state"}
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
