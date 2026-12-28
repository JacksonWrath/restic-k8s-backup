# Backup health exporter

The optional [Prometheus exporter](../cmd/backup-metrics-exporter) reports
which enabled PVCs need attention between scheduled backups. It combines
three kinds of evidence from each PVC.

| Evidence | Where it comes from | When it clears |
| --- | --- | --- |
| [Ordinary backup failures](#stored-failure-reasons) | The orchestrator records unresolved failures in `backup-problems`. | A later backup succeeds at every required step and finishes cleanup. |
| [Capacity problems](#capacity-warnings) | Verification and explicit restore record separate annotations, even with monitoring disabled. | Each problem has its own recovery rule. |
| [Scan conditions](#seven-exporter-only-conditions) | The exporter checks metadata and milestone times against the deployed policy. | The next complete scan no longer finds the condition. |

For example, a backup can create a valid snapshot but fail verification.
The backup timestamp advances and `verification_failed` remains visible
across worker cleanup, exporter restarts and polls with no backup due.
If the next backup verifies but retention fails, the exporter reports both
reasons. A subsequent backup must complete all required work and cleanup
to clear them.

See the [operations guide](IMPLEMENTATION.md#backup-health-exporter) for
deployment and rollback, the [error reference](ERRORS.md) for diagnosis
and the [design](DESIGN.md) for the recovery requirements.

## Deployment and permissions

[Jsonnet](../jsonnet/backup.libsonnet) defaults both `metrics.enabled` and
`metrics.serviceMonitor.enabled` to `false`. In normal mode, enabling
monitoring adds a single-replica Deployment with its own image
(`metrics.image`), a ClusterIP Service, a shared policy ConfigMap and
dedicated RBAC. The [Dockerfile](../Dockerfile) builds the exporter separately
from the finite orchestrator and worker image. Restore-only and cleanup
manifests have no monitoring dependencies.

The Service selects exporter Pods by installation and component labels and
serves `/metrics` on the named `metrics` port (8080). An optional
`monitoring.coreos.com/v1` ServiceMonitor targets that port. It requires
the exporter to be enabled. Its discovery labels and scrape interval are
configurable. The exporter alone requires no monitoring CRDs.

The exporter ServiceAccount can only list PVCs. A Role and RoleBinding in
`targetNamespace` grant access there. An empty scope uses a ClusterRole
and ClusterRoleBinding for one all-namespace list per scan. The exporter
has no worker credentials, NFS mount or API access to Secrets, Jobs, Pods
or ConfigMaps. Its Pods have no run ID and consume no worker slots.

## Shared policy

Jsonnet derives the CronJob schedule and the immutable policy ConfigMap
from the same settings. The map lives in the CronJob namespace.

| Consumer | Jsonnet settings |
| --- | --- |
| Both executables | `clusterName`, `targetNamespace` (empty means all), `backupInterval`, `verificationInterval`, `pruneInterval`, `workerActiveDeadline` |
| CronJob schedule and exporter | `schedule` and the effective time zone |
| Exporter only | `metrics.scanInterval` (default `1m`), `metrics.completionGrace` (defaults to `workerActiveDeadline`) |
| Orchestrator only, outside the map | Image, storage, snapshot, concurrency, retention and Secret references |

Both Pod templates use required `configMapKeyRef` entries and Kubernetes
[argument expansion](https://kubernetes.io/docs/tasks/inject-data-application/define-command-argument-container/)
to pass flags such as `--backup-interval=$(BACKUP_INTERVAL)` directly to the
executables. The map contains no Secret data. The exporter requires every
policy flag, including an explicit namespace value. It uses the shared
[configuration validator](../internal/config/config.go) for scope and
backup intervals and [validates its own schedule](../internal/metrics/policy.go).
Durations must be positive except for `verificationInterval`, which may be
zero.

An explicit `timeZone` applies to both workloads. Otherwise the CronJob
uses its controller's zone and the exporter uses `metrics.controllerTimeZone`
(default `UTC`). Match that setting to the controller so freshness checks
use the actual [CronJob time zone](https://kubernetes.io/docs/concepts/workloads/controllers/cron-jobs/#time-zones).
Enabling monitoring alone leaves the schedule unchanged.

Both templates reference the same content-versioned ConfigMap name. A
policy change rolls the exporter and affects future Jobs. Running Jobs
retain their original inputs. Since [environment variables](https://kubernetes.io/docs/concepts/configuration/configmap/)
are read at Pod startup, keep older maps while any workload or rollback
revision references them. See [policy rollout](IMPLEMENTATION.md#shared-policy-and-rollout).

## Persistent backup failures

[Worker results](../internal/run/result.go) distinguish attempted and
successful components. [Terminal handling](../internal/orchestrator/terminal.go)
records achieved milestones and deletes resolved workers. Retention has no
timestamp. Milestones and the remaining Jobs alone cannot reconstruct a
failed attempt.

### Annotation format

The monitored CronJob sets `--record-backup-problems`. The orchestrator
continues maintaining existing markers after recording is disabled.
Enabling recording cannot recover failures that were never stored.

The optional `backup.restic.io/backup-problems` annotation holds a
[canonical JSON object](../internal/run/problems.go) of at most 512 bytes
with a sorted, unique `reasons` array. The optional `blockedRun` identifies
a backup run that cannot clear the marker. For example, an invalid retention
override before the first backup produces `{"reasons":["pvc_validation_failed"]}`.

An empty set needs no annotation. The marker contains no diagnostic text or
attempt history and plays no role in scheduling or snapshot selection.

### Stored failure reasons

The orchestrator and exporter share the 15 [allowed codes](../internal/run/problems.go).
The writer rejects unknown codes. The exporter reports `invalid_state` for
an unrecognized value and keeps independently valid reasons visible.

| Reason | What it means |
| --- | --- |
| `pvc_validation_failed` | PVC-specific configuration or milestone metadata failed validation. |
| `repository_inspection_failed` | The orchestrator could not establish reliable repository facts or rejected a pending verification retry before inspection. Check the parent log first. |
| `baseline_check_failed` | Reliable repository facts conflicted with the PVC's local baseline. |
| `snapshot_failed` | CSI snapshot creation, readiness or capacity resolution failed. |
| `clone_failed` | The snapshot clone PVC could not be created or bound. |
| `verification_volume_failed` | The orchestrator could not provision or validate a verification claim. |
| `repository_setup_failed` | The backup worker could not open, initialize or prepare the repository before backup. |
| `backup_failed` | Backup creation, completion tagging or snapshot readback and validation failed. |
| `verification_failed` | Verification restore, comparison, tagging or readback failed. Confirmed target exhaustion has a separate capacity warning. |
| `retention_failed` | Applying the retention policy failed. |
| `prune_failed` | Repository pruning failed. |
| `worker_failed` | Backup worker creation, execution or termination failed with no more specific cause. |
| `worker_result_failed` | The exact terminal worker's result was missing, malformed, contradictory or lacked a required outcome. |
| `milestone_recording_failed` | The orchestrator could not save a milestone or update the verification retry record on the source PVC. |
| `cleanup_failed` | Cleanup of the worker or temporary backup resources failed. |

### Classification rules

The orchestrator uses structured worker outcomes. Only the pinned
[Restic restore adapter](../internal/restic/restore.go) classifies target
block exhaustion from restore JSON and filesystem evidence. The worker
explicitly signals repository setup failure because an unattempted backup
alone cannot identify the cause.

When verification fails, skipping retention and prune is expected. A
retention failure likewise prevents prune. Missing a required step without
an explanation produces `worker_result_failed`. The orchestrator uses
`worker_failed` when it has no more specific failure to report.

Independent failures accumulate, including cleanup errors after a failed
backup. Global configuration, discovery, namespace preparation and inventory
failures may be visible only in the parent Job and logs.

### Recording and resolving failures

1. The [orchestrator](../internal/orchestrator/problems.go) merges new
   reasons with the observed marker. It uses the affected backup run for
   `blockedRun` when known, then falls back to the current or last finalized
   backup run. Inspection IDs cannot identify a backup.
2. For a valid failed worker result, the orchestrator records the failure
   codes and any achieved milestones in one conditional PVC update before
   cleanup. Without a backup milestone, `current-run` remains available
   for recovery. If the update fails, the worker and artifacts remain
   intact. A separate guarded failure marker cannot replace the milestone
   update. Repository inspection cannot reconstruct the worker's separate
   component outcomes.
3. To clear the marker, a distinct backup Job must succeed with an error-free,
   matching result for backup, retention and every requested verification
   and prune step. On reattachment the orchestrator reads the original
   `RESTIC_WORKER_VERIFY` and `RESTIC_WORKER_PRUNE` decisions from the
   validated worker template.
4. After recording the milestones and completing cleanup, the orchestrator
   removes the observed marker while holding the worker slot. The PVC UID,
   marker, finalized run and completion time must still match. No current
   run may be present. A cleanup failure adds its own reason.
5. [Conditional writes](../internal/kube/client.go) check the resource
   version and revalidate preconditions on bounded conflict retries.
   Replaying a successful clear is safe. A newer marker or a replacement
   PVC cannot be cleared by the old result. A failed write is reported
   through the parent Job and logs.

A no-op poll, force request, inspection, restore, explicit cleanup or replay
of a failed run cannot clear the marker. Repository recovery can prove
`backup-complete` without proving later components. A distinct successful
replacement in the same invocation can clear the marker even if the parent
reports an earlier error.

### Capacity warnings

The orchestrator maintains `verification-capacity-warning` and
`restore-capacity-problem` separately from `backup-problems`. The exporter
checks the configured size, warning structure, quantities, identities and
restore codes. Invalid data raises `invalid_state` alongside independently
valid reasons. A temporary `verification-retry` record proves no outcome.

| Reason | Evidence and resolution |
| --- | --- |
| `restore_target_enospc` | The verification target ran out of blocks and the retry has no recorded success, or an explicit restore ran out of blocks. Both can apply to one PVC. A successful explicit restore clears only the application target problem. |
| `verification_larger_target_used` | Verification and tag readback succeeded on a larger claim. The warning includes the bound capacity. The parent still reports the initial shortfall. |
| `restore_target_undersized` | The bound application target is smaller than its configured minimum. A successful explicit restore clears this problem. |

The initial shortfall and a second confirmed exhaustion do not add a
generic `verification_failed` reason. Other failures, such as provisioning,
comparison, retention or cleanup errors, remain independent. A successful
retry cannot clear earlier ordinary failures because the first Job failed.

With verification enabled, a warning without a successful retry keeps
verification due on every eligible backup. After a successful retry the
normal interval applies unless the intended size changes. A change while
the warning exists requests a test on the next backup. Only a distinct
backup that verifies on its first attempt at the intended size and finishes
all required work and cleanup can [clear the warning](DESIGN.md#capacity-warnings).
These rules leave the exporter's freshness formulas unchanged.

## Scans and metrics

The [exporter](../internal/metrics/exporter.go) lists enabled PVCs at startup
and then at the configured interval. Each list has a 30-second timeout.
Scans run serially. Scrapes read the latest complete scan from memory
without calling Kubernetes.

Before the first successful scan, only the scan timestamp is exposed, with
value zero. A successful empty list publishes zero counts. A failed list
preserves the preceding values and timestamp. One malformed PVC does not
hide other claims. Deleted and disabled claims disappear on the next
complete scan. Re-enabling the same PVC reveals any remaining markers.

The dedicated Prometheus registry exposes five gauges. `backup_instance`
identifies the installation and `pvc_namespace` identifies the source
namespace independently of the scrape target.

| Metric | Value |
| --- | --- |
| `restic_backup_enabled_pvcs` | Number of enabled PVCs in scope |
| `restic_backup_unhealthy_pvcs` | Number of distinct PVCs with one or more problems |
| `restic_backup_last_scan_timestamp_seconds` | Unix seconds of the last complete successful list and evaluation |
| `restic_backup_problem` | One series of value 1 per affected PVC and reason, omitted when resolved |
| `restic_backup_verified_capacity_bytes` | Bound bytes of a successful larger target while the verification warning exists, labeled by `backup_instance`, `pvc_namespace` and `pvc` only |

For example, after verification fails on one of twelve PVCs, the endpoint
includes these samples.

```prometheus
restic_backup_enabled_pvcs{backup_instance="demo"} 12
restic_backup_unhealthy_pvcs{backup_instance="demo"} 1
restic_backup_last_scan_timestamp_seconds{backup_instance="demo"} 1800000000
restic_backup_problem{backup_instance="demo",pvc_namespace="apps",pvc="data",reason="verification_failed"} 1
```

Each distinct reason appears once per PVC even if two annotations report
it. The unhealthy count includes each affected PVC once. The next complete
scan drops resolved series. Labels never contain run IDs, snapshot IDs,
UIDs, sizes, timestamps or diagnostic text. A healthy installation has
three series regardless of PVC count.

### Seven exporter-only conditions

The exporter derives these conditions at scan time. They are never stored
in `backup-problems`. Correcting malformed metadata can resolve
`invalid_state` while a stored `pvc_validation_failed` remains visible.

Let `wake(t)` be the first scheduled poll **at or after** time `t` in the
configured zone, `B` the backup interval and `G` the completion grace.
Allow time for queueing, provisioning, both verification attempts and
multiple worker waves when setting `G`.

- `backup_overdue` appears after `wake(lastBackup + B) + G`. The backup
  timestamp comes from the Restic snapshot. For example, a 02:05 snapshot
  with a daily 02:00 poll and a 24-hour interval first becomes eligible
  for the poll two mornings later.
- Verification and prune require a backup. For a component with interval
  `C`, `verification_overdue` or `prune_overdue` appears after
  `wake(lastComponent + C + B) + G`.
- With no backup milestone, `backup_missing` is the only freshness reason.
  Once a backup exists, a missing required component timestamp produces
  `verification_missing` or `prune_missing`. Allow an eligible backup window
  before alerting on missing milestones. PVC creation time does not show
  when backups were enabled.
- `invalid_state` covers malformed markers, invalid quantities, inconsistent
  milestones and invalid timestamps, including times more than five minutes
  in the future. Valid stored reasons remain visible.

Disabling verification suppresses its missing and overdue conditions.
Existing failures, capacity warnings and validation errors remain visible.

### Alert on the condition

Use a stable alert identity across exporter Pod changes. For example, the
following expression selects failures, invalid state and capacity warnings.
Evaluate missing and overdue reasons separately so an onboarding grace
period cannot delay failure alerts.

```promql
max by (backup_instance, pvc_namespace, pvc, reason) (
  restic_backup_problem{reason=~".*_failed|invalid_state|restore_target_enospc|restore_target_undersized|verification_larger_target_used"}
) == 1
```

Include the monitoring system's cluster label when querying multiple clusters.
Check target availability independently. An empty query result alone cannot
distinguish a healthy installation from a missing exporter.

A problem that arises and clears between scans can escape sampling.
Retain Job and log alerts for individual attempts. See the
[alert examples](IMPLEMENTATION.md#alert-examples) for availability,
scan freshness, coverage and parent Job checks.

## Verification

The [testing guide](TESTING.md#backup-health) covers policy evaluation,
failure persistence, conditional writes and HTTP exposition.
[Jsonnet assertions](../jsonnet/backup_test.jsonnet) check both namespace
scopes, optional monitoring, RBAC and policy changes.

The [backup-scheduling scenario](../jsonnet/environments/minikube/e2e/scenarios.py)
introduces an invalid retention override after a successful backup. It
checks that `pvc_validation_failed` survives an exporter restart and a
successful poll with no backup due. A distinct forced backup must finish
cleanup before the problem disappears on the next scan. Prometheus
discovery and alert delivery require separate checks.
