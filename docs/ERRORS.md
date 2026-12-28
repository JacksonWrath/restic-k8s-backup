# Backup and restore problem codes

Find the PVC namespace and name in the parent Job log or
`restic_backup_problem`. Match the affected run to its worker logs, including
archived logs after cleanup. Check the PVC annotations under `backup.restic.io/`
and exact Restic snapshot tags before deciding which steps succeeded. A failed
parent can still have a complete backup, a verified snapshot, or both.

- [Capacity problems](#capacity-problems) are recorded even with monitoring off.
- [Backup failures](#backup-failures) accumulate in the optional `backup-problems` marker.
- [Scan conditions](#scan-conditions) are calculated by the exporter.

One PVC can have several problems. The exporter counts it once and emits
one sample per distinct reason on the next complete scan. Installation-wide
configuration, discovery and inventory failures may appear only in Job
status and logs. Preserve evidence while diagnosing uncertainty. Never use
a manual change to a milestone or warning to stand in for successful work.

## Capacity problems

The source's `verification-capacity-warning` and the application target's
`restore-capacity-problem` have separate lifetimes even on the same PVC.
Consult [recovery sizing](IMPLEMENTATION.md#recovery-sizing) and the
[restore-only procedure](IMPLEMENTATION.md#restore-only-recovery-workflow)
before requesting work.

### `restore_target_enospc`

A restore write failed and the pinned Linux Restic adapter corroborated
target block exhaustion. It requires exit 1, complete expected JSON output,
only recognized target write failures and a matching final error, plus zero
available blocks with free inodes on the destination. A progress summary
reporting all files restored does not prove success.

The orchestrator also checks the worker container's termination status.
The worker must exit with code 1 and no signal, with matching failed Job
and Pod evidence. An unexpected exit such as 137 or 143, an OOM kill or
a deadline failure contradicts a reported shortfall. Inspect the Job
conditions and container status before drawing conclusions about capacity.

- **Verification.** The first failure preserves the completed backup. The
  orchestrator can restore that same full ID once more into a fresh, larger
  temporary claim. Until larger success is proved, this reason stays on the
  source. If the retry fails or cannot start, verification does not advance
  and maintenance is skipped. Inspect both worker outcomes and provisioning
  events. Compare the first request and bound size with the larger request.
  A successful retry changes the reason to `verification_larger_target_used`.
  A distinct successful first-pass test and full cleanup resolve the warning
  under the conditions below.
- **Explicit recovery.** The target may contain partial data. No second
  Restore Job starts automatically. Keep workloads stopped, investigate,
  prepare an adequately sized target and explicitly invoke restore again.
  Non-empty recovery requires fresh one-shot consent. Only a successful
  explicit restore clears this target problem. A backup cannot clear it.

#### False negatives

A generic verification or restore failure does **not** rule out insufficient
space. Restic serializes errors as text. A different operation or message,
an ambiguous path, incomplete, oversized or mixed records, unavailable
filesystem statistics, or blocks becoming available before the sample can
all prevent confirmation. Inode exhaustion, quotas, repository lock writes
and backend storage limits can produce similar symptoms. Inconclusive
evidence proves neither a target shortfall nor adequate space. It cannot
authorize a larger automatic attempt.

1. Read the worker log in context, including the command, item, exit code,
   destination, and any other errors. The parent summary and diagnostic
   samples are bounded. The sample favors a contradictory record when one
   exists. Check `matched_write_errors` and `complete_evidence`. The latter
   reports whether both streams matched the expected progress, error items
   and final error envelope. It cannot establish block exhaustion by itself.
   Distinguish a write to the restore target from repository, metadata,
   read, comparison and tagging failures.
2. Inspect `target blocks`, `available`, `inodes` and `free_inodes`, or the
   error from `statfs`. While the mounts still exist, compare `df -k` and `df -i` for
   the source and target. Compare logical file sizes and allocated blocks.
   Do not write a probe to an application target.
3. Compare PVC requests and `status.capacity.storage`, resize conditions,
   provisioner events, filesystem overhead, quotas and backend free space.
   A volume of the same raw size can expose less usable space. Ordinary
   writes may allocate previously sparse regions.
4. Correct the identified cause. To test a different recovery size, set
   `restore-capacity` and use a scheduled or one-shot forced backup with
   verification enabled. A warning plus a changed first-attempt setting
   requests early verification. Without a warning, check the normal due
   time first. For application recovery use a separate explicit restore
   and repeat the target safety checks.

### `verification_larger_target_used`

The initial target ran out of blocks, then an independent comparison
succeeded on a larger bound claim. The changed full ID was read back with
`verified`. Verification time advances and maintenance can run. The parent
still exits nonzero so the original shortfall stays visible. Check for
independent retention, prune or cleanup failures.

Read `configured`, `initial`, `bound`, `retry` and `verified` in the source
warning. `restic_backup_verified_capacity_bytes` reports the last field as
bytes. This is a tested volume size. It does not establish a minimum, free
space, original allocation or application headroom. Keep an appropriate
recovery request in the configuration used to recreate the PVC.

An unchanged setting follows the ordinary verification interval. Adding,
removing or numerically changing the original override requests an early test
on the next eligible backup. Equivalent spellings compare equal. Clear either
verification capacity warning only after a **different** backup verifies on
the **first attempt** at the intended setting, finishes every required step,
records its milestones and completes cleanup with the same PVC, run, warning
and policy. A configuration edit alone, no-op, backup without verification,
further larger success, disabled verification, inspection or restore leaves
the warning unresolved.

### `restore_target_undersized`

Preflight confirmed a bound application target smaller than
`restore-capacity`. The parent reports required and actual sizes. No Restore
Job starts. Any non-empty consent remains present, so withdraw it if an
overwrite is no longer intended. An unbound target,
unconfirmed capacity or pending resize is a separate prerequisite failure.
Check the target UID, binding, storage request, bound status and filesystem
resize conditions. Prefer a fresh, empty target of adequate size or arrange
supported expansion outside this application. Recheck consent and mount safety
before explicitly running recovery. The target marker clears only after a
successful explicit restore.

## Backup failures

These 15 reasons describe normal backup processing. A stored failure remains
through exporter restarts, successful no-op polls, inspections, explicit
restores and partial successes. **All rows have the same clear rule.** A
distinct backup of the same PVC must complete backup, retention and every
originally due verification and prune step. Its successful result must be
recorded and exact cleanup must finish before removing the observed marker.
A larger success leaves prior ordinary failures in place because the first
Job failed. A failed clear leaves the issue visible. Enabling recording
cannot recreate past failures. Disabling it preserves existing markers
through resolution.

| Reason | Trigger and effect | What to inspect and how to recover |
| --- | --- | --- |
| `pvc_validation_failed` | Invalid per-claim configuration or milestones block processing. | Check annotations, quantities, retention counts, IDs and timestamps against the source of truth. Correct invalid configuration and preserve established milestones. |
| `repository_inspection_failed` | Inspection could not establish safe repository facts, or the orchestrator rejected a pending verification retry before starting an inspection. | Read the parent log first. If no inspection Pod was created, check `verification-retry` and the original worker image and deadline. For a failed inspection, check the Pod, read-only NFS access, Secret references and exact source and run tags. |
| `baseline_check_failed` | Repository facts conflict with local history. Backup is refused. | Check scope, path, PVC identity and prior backup or restore evidence. For a recreated PVC with complete backups use explicit recovery. Investigate missing repositories before initialization. |
| `snapshot_failed` | Snapshot creation, readiness or size resolution failed before cloning. | Inspect CSI controller events, class, ready status, restore size, bound PV and PVC capacity. Correct storage configuration or availability. |
| `clone_failed` | The source clone could not be prepared. Backup cannot read its source. | Check snapshot data source, binding, storage class, quota and provisioner events. Restore snapshot-clone support and capacity. |
| `verification_volume_failed` | A verification claim could not be provisioned or validated. No verification success can be recorded. | Inspect first and retry requests, actual binding, UID, provisioner events, quota and deadline. Correct provisioning. Preserve any completed backup. |
| `repository_setup_failed` | Repository setup failed before backup began. | Check worker logs, NFS reachability, access rights, credential references and competing writers. Restore access and confirm repository identity first. |
| `backup_failed` | Backup, completion tagging or exact readback failed. The result cannot prove a new backup milestone. | Inspect Restic exit status, source read errors and exact run tags. Resolve I/O or repository problems and allow ordinary run recovery. |
| `verification_failed` | Restore, comparison, tagging or readback failed. The completed backup remains and maintenance is skipped. | Identify the failing stage and exact snapshot. Check [possible missed capacity failures](#false-negatives), different tree entries and repository access. Correct the cause before the next eligible test. |
| `retention_failed` | Applying retention failed. The backup remains complete. | Check effective policy, source grouping, current snapshot protection, locks and repository write access. Resolve the failure before later maintenance. |
| `prune_failed` | Prune failed and its timestamp did not advance. | Check worker logs, locks, NFS space and permissions. Restore working space and allow the next eligible prune. |
| `worker_failed` | Worker creation, execution or termination failed without a more specific classification. | Inspect Job and Pod events, image availability, scheduling, deadline and container status. Resolve the execution failure and allow reconciliation. |
| `worker_result_failed` | Missing, malformed, incomplete or contradictory terminal evidence cannot prove every component. | Check exact owner UIDs, Pod count, termination message and run identity. Preserve uncertain evidence. Repository recovery can establish backup completion only. |
| `milestone_recording_failed` | The orchestrator could not save a milestone or update the verification retry record. Cleanup and replacement may be blocked. | Inspect API errors, RBAC, resource UIDs, resource versions and conflicting annotations. Restore write access and preserve worker and storage evidence for reconciliation. |
| `cleanup_failed` | Worker or temporary resource cleanup failed. This run cannot resolve prior failures. | Check ownership, active mounts, deletion events and finalizers. Resolve the obstruction and allow exact cleanup. Never force-delete uncertain resources. |

## Scan conditions

These seven conditions are recalculated at each complete scan. Fixing one
does not clear stored failures or capacity warnings. Check the scan timestamp,
scope, effective schedule, time zone and completion grace before interpreting
freshness. See the [alert examples](IMPLEMENTATION.md#alert-examples).

| Reason | Trigger and effect | Checks, recovery and resolution |
| --- | --- | --- |
| `backup_missing` | No backup milestone pair exists. Component freshness waits for the first backup. | Check opt-in, first eligible wake, baseline and parent errors. A valid completed backup resolves absence. |
| `backup_overdue` | Backup passed the first eligible wake plus grace. | Check suspension, scheduling, queues and worker failures. A fresh backup or corrected scheduling policy brings it inside the window. |
| `verification_missing` | A backup exists and enabled verification has no completion time. | Check the verification worker, warning and skipped work. Complete verification on an eligible backup. |
| `verification_overdue` | Verification passed its interval, backup allowance, scheduled wake and grace. | Check repeated failures and available scratch capacity. Finish a successful verification within the freshness window. |
| `prune_missing` | A backup exists without a prune time. | Check due decisions, skipped maintenance and prune logs. A completed prune supplies the missing time. |
| `prune_overdue` | Prune passed its interval, backup allowance, scheduled wake and grace. | Check failed verification, locks, storage and scheduling. Complete a fresh prune. |
| `invalid_state` | Malformed markers, quantity, IDs, inconsistent milestones or invalid times make part of the scan unreliable. | Compare metadata with trusted evidence, check clock skew and correct the inconsistency. Valid state resolves this reason while independent problems remain. |

Disabling verification suppresses its two freshness checks. It does not
resolve an existing failure or capacity warning. A failed list preserves the
previous scan and timestamp, so alert separately on exporter availability
and stale scans.
