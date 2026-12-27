# Implementation plan for the optional backup health exporter

**Status** — Implemented. See the [operations guide](IMPLEMENTATION.md#backup-health-exporter)
for deployment and monitoring.
Read [AGENTS.md](../AGENTS.md) and the full [approved design](DESIGN.md) first.

## Outcome and decisions

Someone responsible for backups should be able to tell whether any enabled
PVC needs attention between scheduled runs. Deploy an optional, lightweight
exporter from this repository alongside the CronJob. Both containers must read
the same deployed backup policy from a ConfigMap. A ServiceMonitor should be
able to scrape a few installation-wide gauges and additional series only for
PVCs with problems.

The [error reference](ERRORS.md) explains the three capacity codes,
15 ordinary failure reasons and seven conditions calculated at scan time.

**Keep each ordinary failure visible until a later backup of the same PVC succeeds
at every step due for that run.** This is the agreed recovery rule. A fresh
snapshot alone is insufficient. A successful poll with nothing due cannot
resolve a failure.

For example, suppose a backup completes and verification fails. Record the
backup milestone as usual. Keep reporting `verification_failed` on every
scrape, including after the worker is deleted, the exporter restarts and a
later CronJob succeeds without taking a backup. If the next backup verifies
but retention fails, report both reasons. Clear both only after a subsequent
backup completes all required work for that PVC.

### Design boundary

[DESIGN.md](DESIGN.md) sections 1, 4, 8.4–8.5, 10 and 15 describe a finite
application and bounded PVC state, including the serial continuation
and stricter recovery rules for [capacity warnings](#capacity-warnings).
The optional server is a separate read-only process. Keep the CLI finite,
diagnostics in logs and repository evidence in Restic. Preserve scheduling,
retries, worker capacity, milestone meaning, restore safety and cleanup
ownership.

## 1. Deploy two independent workloads

- Add `cmd/backup-metrics-exporter` and a small `internal/metrics` package.
  Build the second executable in the [Dockerfile](../Dockerfile) and publish it
  in its own image. Pin it with `metrics.image` for the single-replica exporter
  Deployment. The CronJob Pod keeps its existing image entrypoint, has one
  container and exits normally.
- Extend [backup.libsonnet](../jsonnet/backup.libsonnet) with independent
  `metrics.enabled` and `metrics.serviceMonitor.enabled` options, both false
  by default. Merge nested defaults. Reject a monitor without an exporter.
  Preserve today's manifests and CLI invocation when disabled. Keep restore-only
  and cleanup renders standalone, without a dependency on monitoring resources.
- When enabled for normal backups, render the shared ConfigMap, Deployment,
  dedicated ServiceAccount and RBAC, and a ClusterIP Service with a named
  `metrics` port (suggested 8080). Optionally render a
  `monitoring.coreos.com/v1` ServiceMonitor for that Service, path `/metrics`,
  with configurable discovery labels and interval. No monitoring CRDs should
  be required for the exporter alone.
- Use stable installation labels plus a distinct exporter component selector.
  Never select orchestrator or worker Pods as scrape targets. Omit ephemeral
  run labels. Inventory and explicit cleanup must leave the exporter alone.
- Grant the exporter only `list` on PVCs. For one target namespace, put the Role and
  RoleBinding there and reference the exporter account in the deployment
  namespace. For all namespaces use a ClusterRole and ClusterRoleBinding
  and one all-namespace list. No Secret, Job, Pod, ConfigMap API or write
  permissions. No NFS mount, worker credentials or Restic calls.

## 2. Share the deployed policy

Build one normalized Jsonnet object from the final defaults and overrides.
Use it for the CronJob schedule and the ConfigMap. Keep the map in the
CronJob namespace. A proposed division of settings follows.

| Consumer | Values |
| --- | --- |
| Both processes | `clusterName`, `targetNamespace` (empty means all), `backupInterval`, `verificationInterval`, `pruneInterval`, `workerActiveDeadline` |
| CronJob spec and exporter | `schedule` and the effective scheduling time zone |
| Exporter only | `scanInterval` (suggested `1m`), `completionGrace` (default to the deployed worker deadline) |
| Orchestrator only | Existing image, storage, snapshot, concurrency, retention and Secret reference arguments. Keep these outside the shared map. |

Use required, explicit `configMapKeyRef` environment entries and Kubernetes
[argument expansion](https://kubernetes.io/docs/tasks/inject-data-application/define-command-argument-container/)
such as `--backup-interval=$(BACKUP_INTERVAL)` for both executables. Preserve
the direct CLI flags. No shell, duplicate literal overrides or Secret data.
Reuse [config validation](../internal/config/config.go) for the shared fields
without requiring the exporter to construct a valid backup or restore config.
Reject missing keys, invalid scopes, nonpositive durations and invalid schedules.
Allow zero verification interval to disable verification.

Render `spec.schedule` directly from the same value. Use the CronJob's
explicit `spec.timeZone` if set. Otherwise expose the controller's effective
zone as an exporter setting and document the assumption if defaulting to UTC.
Enabling monitoring must not move the backup window. See [CronJob time zones](https://kubernetes.io/docs/concepts/workloads/controllers/cron-jobs/#time-zones).

Use a content-versioned ConfigMap name referenced by both Pod templates.
Changing policy then rolls the exporter and affects future Jobs. Running
Jobs retain their original inputs. Keep old maps while referenced, including
during rollback. [ConfigMap environment variables](https://kubernetes.io/docs/concepts/configuration/configmap/)
are read at Pod startup. Do not add a config watcher or grant the exporter
permission to inspect the CronJob.

## 3. Persist unresolved failures on the source PVC

[Worker results](../internal/run/result.go) distinguish attempted and
successful components. [Terminal handling](../internal/orchestrator/terminal.go)
projects successful milestones and deletes resolved workers. There is no
retention timestamp. An exporter that only reads timestamps or watches Jobs
cannot reconstruct a failed attempt reliably.

### Annotation format

Add one optional `backup.restic.io/backup-problems` annotation in
[metadata.go](../internal/run/metadata.go). Store a bounded, canonical JSON
object with a sorted, unique `reasons` array and an optional `blockedRun`
identifying a run that cannot clear it. Validate run IDs with the existing
[run package](../internal/run/identity.go). An invalid retention override
before the first backup would produce `{"reasons":["pvc_validation_failed"]}`.
Omit the annotation when the set is empty. Never store error messages,
command output, a history of attempts or a general success flag. Never use
this state to dispatch work.

### Stored failure reasons

Define these 15 codes as typed Go constants in `internal/run`. Share one
explicit allowlist between the orchestrator and exporter. Reject unknown
codes on write. On read, report `invalid_state` for unrecognized values
and never pass them through as metric labels.

| Reason | When to record it |
| --- | --- |
| `pvc_validation_failed` | PVC-specific configuration or milestone metadata failed validation. |
| `repository_inspection_failed` | Read-only inspection failed to establish reliable repository facts. |
| `baseline_check_failed` | Reliable repository facts conflicted with the PVC's local baseline. |
| `snapshot_failed` | CSI snapshot creation, readiness or capacity resolution failed. |
| `clone_failed` | The snapshot clone PVC could not be created or bound. |
| `verification_volume_failed` | The temporary verification PVC could not be created or bound. |
| `repository_setup_failed` | The backup worker could not open, initialize or prepare the repository before backup. |
| `backup_failed` | Backup creation, completion tagging or snapshot readback and validation failed. |
| `verification_failed` | Verification restore, comparison, tagging or readback failed. |
| `retention_failed` | Applying the retention policy failed. |
| `prune_failed` | Repository pruning failed. |
| `worker_failed` | Backup worker creation, execution or termination failed with no more specific cause. |
| `worker_result_failed` | The exact terminal worker's result was missing, malformed, contradictory or lacked a required outcome. |
| `milestone_recording_failed` | The orchestrator could not persist an achieved milestone on the source PVC. |
| `cleanup_failed` | Cleanup of the worker or temporary backup resources failed. |

### Classification rules

- Classify failures at their source using typed outcomes. The orchestrator
  and exporter never parse error strings. Only the pinned [Restic subprocess
  adapter](../internal/restic/restore.go) may recognize a target write failure
  from strict restore JSON and corroborating filesystem evidence. The
  [worker result](../internal/run/result.go) carries a
  validated indication of [repository setup failure](../internal/restic/worker.go)
  before `Backup.Attempted` becomes true. An unattempted backup alone cannot
  establish the cause. Preserve the termination message size limit.
- Use `worker_failed` only as a fallback. A failed Job with a confirmed
  verification failure records `verification_failed` alone. Retention and
  prune skipped because of that failure are expected omissions. Reserve
  `worker_result_failed` for missing or unreliable evidence, including a
  purported success that omits a required step. Keep the existing recovery
  and evidence preservation rules.
- Record independent failures separately, such as a backup failure followed
  by a cleanup failure. Only attribute failures to a known source PVC and
  backup operation. Global configuration, discovery, namespace preparation
  and inventory failures surface through the parent Job.

Enable new failure recording in the monitoring-enabled CronJob template
with an explicit flag. Continue maintaining an existing marker through
recovery even if export is later switched off. Enabling export cannot
recreate past failures.

### Write and clear rules

1. **Record failures where they occur.** Cover the no-worker paths in
   [workset.go](../internal/orchestrator/workset.go),
   [pvc_lifecycle.go](../internal/orchestrator/pvc_lifecycle.go) and
   [backup.go](../internal/orchestrator/backup.go). Union new reasons with
   existing ones. Set `blockedRun` to the affected backup run when known,
   otherwise to the current or last finalized backup run if one exists.
   An inspection ID is never a backup run ID.
2. **Preserve evidence.** For a valid failed worker result, write the
   marker with all achieved milestones in one conditional PVC patch before
   deletion. Handle failures with no backup milestone too. Keep the existing
   `current-run` recovery semantics. If this write fails, preserve the exact
   worker and artifacts, block replacement and report failure. A separate
   guarded `milestone_recording_failed` write is appropriate only if the
   source and run are still certain. It cannot replace the milestone write.
   Never replace a readable result with repository inspection.
3. **Prove success for this run.** Require the exact backup Job to succeed,
   a valid matching structured result with no error, successful backup and
   retention, and successful verification and prune whenever requested by
   the validated worker inputs. Read the original `RESTIC_WORKER_VERIFY` and
   `RESTIC_WORKER_PRUNE` decisions, including on reattachment. Never recompute
   them using today's policy. Missing required outcomes cannot prove success.
   Preserve independently proven milestones even when the Job failed.
4. **Clear last.** Keep prior reasons through milestone projection. Only
   after the qualifying later run's required cleanup succeeds, remove the
   exact observed marker while still holding the PVC reservation. Require
   the same PVC UID, matching finalized backup run and timestamp, no current
   run, and a run distinct from `blockedRun`. A failed cleanup adds its own
   reason. A crash before clearing may conservatively leave the failure
   visible until another complete backup.
5. **Make retries safe.** Extend the conditional patch path in
   [client.go](../internal/kube/client.go) to check source UID on every fresh
   read as well as resource version, marker and relevant run/milestone
   preconditions. Revalidate on bounded conflict retries. Identical replay
   is idempotent. Never erase a changed marker or patch a recreated claim.
   Keep a failed clear visible and report the error. If the API cannot
   persist a failure, report it through logs and nonzero exit. No exporter
   can guarantee a PVC signal for a write that never reached Kubernetes.

No-op polls, force request acceptance, successful inspection, restore,
explicit cleanup, replay of the failed run, and repository-only recovery
never clear the marker. Recovery can prove `backup-complete` without proving
the later components. A distinct successful replacement in the same invocation
can clear it even if the aggregate invocation still reports an earlier error.

### Capacity warnings

Keep capacity issues separate from `backup-problems`. The orchestrator
maintains both capacity annotations regardless of monitoring. The exporter
checks the override, warning structure, quantities, identities and allowed
restore codes. Invalid data raises `invalid_state` alongside any independent
reasons and freshness signals. The temporary `verification-retry` record
does not provide metric labels or prove an outcome.

| Reason | Evidence and resolution |
| --- | --- |
| `restore_target_enospc` | A verification warning without proved larger success, an explicit restore capacity problem with this code, or both. A retry can change the verification reason. Explicit recovery must succeed to clear the separate restore problem. |
| `verification_larger_target_used` | The verification warning includes the actual larger bound size after independent verification and tag readback. The parent still reports the shortfall. |
| `restore_target_undersized` | Preflight confirmed the bound application target is below its explicit minimum. Successful explicit recovery clears this target problem. |

A first shortfall alone is provisional for `verification_failed`. Never
add that generic code for an otherwise successful continuation or a second
confirmed target exhaustion. A successful continuation cannot clear prior
ordinary failures, since its first Job failed. Keep other failures such as
provisioning, comparison, retention and cleanup independent. Both verification
capacity reasons require a distinct later backup that verifies on its first attempt
at the then-intended capacity, finishes all required work and cleanup and
meets the guarded clear conditions in [the design](DESIGN.md#capacity-warnings).
A backup without verification cannot clear them. Changing the override while
a warning exists requests an early test on the next backup with verification
enabled. This does not change the exporter's freshness formulas.

## 4. Scan and expose a small metric set

Scan immediately and then at the configured interval. Use the existing
[`ListEnabledPVCs`](../internal/kube/homelab.go) selector and the shared
namespace scope. Bound API calls, avoid overlapping scans and serve an
immutable snapshot from memory. Scrapes must never trigger Kubernetes I/O.
Reconstruct outstanding failures from PVCs on startup.

Publish only complete scans, including a valid empty list. On a list error,
keep the previous values and timestamp. Before the first successful list,
expose a zero scan timestamp and omit counts rather than reporting healthy
zeros. A malformed claim is an individual problem and must not hide other
claims. Drop deleted or opted-out claims on the next complete scan. Opting
out does not erase the marker. Re-enabling the same claim reveals it again.

Use a dedicated Prometheus registry. All five families are gauges. Use
`backup_instance` for the configured installation and `pvc_namespace` for
the source namespace to avoid collisions with scrape target labels.

| Metric | Value |
| --- | --- |
| `restic_backup_enabled_pvcs` | Number of enabled PVCs in scope |
| `restic_backup_unhealthy_pvcs` | Number of distinct PVCs with one or more problems |
| `restic_backup_last_scan_timestamp_seconds` | Unix seconds of the last complete successful list and evaluation |
| `restic_backup_problem` | One series of value 1 per affected PVC and reason, omitted when resolved |
| `restic_backup_verified_capacity_bytes` | Bound bytes of a successful larger target while the verification warning exists, labeled by `backup_instance`, `pvc_namespace` and `pvc` only |

For example, after verification fails on one of twelve PVCs, the endpoint
would include these samples.

```prometheus
restic_backup_enabled_pvcs{backup_instance="demo"} 12
restic_backup_unhealthy_pvcs{backup_instance="demo"} 1
restic_backup_last_scan_timestamp_seconds{backup_instance="demo"} 1800000000
restic_backup_problem{backup_instance="demo",pvc_namespace="apps",pvc="data",reason="verification_failed"} 1
```

Emit every unresolved reason on every scrape. Rebuild the set on each
complete scan so resolved series disappear. Never label by run, snapshot,
Job, Pod, UID, time, capacity or free-form error. A single PVC can report
the same reason through two markers. Emit it once and count the PVC once.
A healthy installation has three application series regardless of PVC count.

### Seven exporter-only conditions

Derive these seven conditions at scan time from the deployed policy and
PVC metadata. Never write them to `backup-problems`. A condition can
disappear when the underlying data changes without clearing any stored
failure. For example, fixing malformed milestone metadata can resolve
`invalid_state` while `pvc_validation_failed` persists until a later
successful backup.

- Let `wake(t)` be the first scheduled poll **at or after** time `t` in the
  configured zone. Use a compatible cron parser and test exact boundaries.
  Let `B` be the backup interval and `G` the completion grace. Allow for
  queueing, provisioning, both serial verification attempts and multiple
  worker waves when setting `G`. Each Job has its own deadline.
- Emit `backup_overdue` after `wake(lastBackup + B) + G`. Use the canonical
  Restic snapshot timestamp already recorded on the PVC. For example, a
  02:05 snapshot with a daily 02:00 poll and a 24-hour interval first becomes
  eligible for the poll two mornings later.
- Verification and prune can run only with a backup. For either component
  with interval `C`, use the conservative deadline
  `wake(lastComponent + C + B) + G`. Emit `verification_overdue` or
  `prune_overdue`. Skip verification freshness entirely when disabled.
- If no backup exists, emit `backup_missing` alone among freshness reasons.
  Once a backup exists, a missing required component timestamp produces
  `verification_missing` or `prune_missing`. Allow a first eligible backup
  window in the alert rule before notifying on missing milestones. PVC
  creation time does not establish when the user enabled backup.
- Report `invalid_state` for malformed markers, inconsistent milestone pairs
  or invalid timestamps, including times beyond a documented clock-skew
  allowance. Keep any independently valid failure reasons. Never copy raw
  annotation values into labels. Retention has no freshness timestamp.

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

## 5. Verification and delivery

1. **State and scheduling tests.** Use a fake clock and table tests for
   missing, future, malformed, disabled and overdue milestones, equality,
   irregular polling and time-zone changes. Cover the opening example,
   skipped steps, failed jobs before backup starts, required steps missing,
   repeated failures, no-op, restore, repository recovery, same-run replay,
   unrelated PVCs, cleanup failures and a later fully successful backup.
   Update success fixtures to include retention and the actual due flags.
   Exercise all 15 ordinary codes, three capacity codes and seven calculated
   conditions. Verify the larger capacity gauge with a rounded-up binding,
   restart, overlapping reasons and malformed markers. Test
   repository setup before backup, fallback precedence, deduplication and
   independent failures. Reject calculated conditions and arbitrary strings
   as stored reasons. Verify unknown input never becomes a metric label.
2. **Projection tests.** Extend [terminal tests](../internal/orchestrator/terminal_test.go)
   and [lifecycle tests](../internal/orchestrator/backup_lifecycle_test.go).
   Inject conflicts, changed markers, source replacement, failed writes and
   interruption before clear. Verify patch order, evidence preservation and
   no repository fallback after failed projection of a known result.
3. **Scrape and rendering tests.** Parse actual HTTP exposition. Check exact
   names, labels, unique counts, repeated scrapes, scan failure, process
   restart, opt-out, deletion and recovery. Extend [Jsonnet tests](../jsonnet/backup_test.jsonnet)
   for both scopes, disabled and enabled shapes, optional monitor, shared
   keys and policy changes, RBAC, selectors, unchanged restore and cleanup.
4. **Disposable integration.** Extend the existing [backup-scheduling scenario](../jsonnet/environments/minikube/e2e/scenarios.py)
   with the exporter enabled and the monitor off. After a successful backup,
   temporarily supply an invalid retention override on that PVC. Require a
   failed invocation and `pvc_validation_failed`. Restart the exporter. Correct
   the override and run a not-due poll. Verify the same series persists across
   scrapes. Force a new backup and require a distinct successful run, full
   cleanup and disappearance on the next complete scan. Verify the exporter
   stays outside worker accounting. Preserve the existing scenario assertions.
5. **Run the [testing guide](TESTING.md).** Include `go test ./...`,
   `go vet ./...`, `go test -race ./...`, Jsonnet assertions and rendering,
   `make restic-integration` and the dedicated Minikube workflow. Use only
   the explicit matching profile and context. Preserve the first failure.
   Run `make e2e` once for final acceptance.

Update the AI-written README sections, [operations guide](IMPLEMENTATION.md)
and [testing guide](TESTING.md) during implementation. Document enablement,
rollback, old ConfigMap retirement and the failure marker's lifetime. Include
example alert expressions grouped by `backup_instance`, `pvc_namespace`,
`pvc` and `reason`, plus separate checks for an absent target, failed
scrapes, stale scans, unexpected coverage loss and failed or missed parent
Jobs. A failure resolved between scans can escape sampling. Retain Job and
log alerts for individual attempts.

Keep notification routing, dashboards, consumer repository changes and live
deployment outside this task. Report separately what was verified through
unit tests, rendering, disposable Kubernetes and actual Prometheus scraping.
