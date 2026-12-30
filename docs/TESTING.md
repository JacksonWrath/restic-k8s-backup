# Local Verification Guide

Use these checks to verify the behavior defined in [DESIGN.md](DESIGN.md).
See [IMPLEMENTATION.md](IMPLEMENTATION.md) for deployment and operations.

## Go checks

Run the repository-wide checks from the repository root:

```sh
go test ./...
go vet ./...
go test -race ./...
```

Run `make build` to build both executables under `bin/`. Use focused package
checks while iterating on the corresponding boundary.

```sh
go test ./internal/config ./internal/metrics ./cmd/backup-metrics-exporter
go test ./internal/run ./internal/repository
go test ./internal/restic ./internal/kube
go test ./internal/orchestrator ./cmd/backup-orchestrator
```

The local suite covers configuration, repository paths and tags, full snapshot
IDs, bounded read-only inspection, and exact snapshot completion times. It
also checks restore safety, one-shot annotations, Kubernetes ownership, NFS
validation, managed cleanup, and the order in which snapshot, PV, and PVC
capacity determine temporary PVC size.

Cleanup tests inspect PV deletion requests for an empty namespace, the
claim's namespace and an all-namespace invocation. They cover mounted and
unmounted claims, prebound PVs without a PVC, and changes to ownership,
the namespace label or `spec.claimRef` between the list and the final read.
Check that a missing PV namespace label is added once, that conflicting
labels survive untouched and that a changed binding blocks the patch.

The comparison tests bind a Unix socket and retain its inode after close.
They reject missing regular files and FIFOs, socket substitutions, changed
bytes or link text, failed lookups and symlink reads, and extra target
paths. Socket binding must be allowed in the test's temporary directory.

### Orchestrator behavior

- A single invocation creates or reattaches an inspection, waits for its exact
  result, and continues to the corresponding worker.
- An exact non-terminal inspection or worker can briefly have zero Pods.
  A terminal Job with no Pod, duplicate Pods, or incorrect ownership fails
  closed.
- With `max-workers=1` and at least three due PVCs, the orchestrator reuses
  one slot until it records all results and completes cleanup.
- Backup, verification, retention, prune, and restore failures preserve all
  achieved milestones and allow independent PVCs to continue.
- A failed verification leaves the run ID and bounded worker error in the
  parent Job log after worker cleanup. The PVC receives no diagnostic text.
- Cancellation preserves active work for the next invocation.
- An unresolved result or failed milestone update preserves the evidence
  and its worker slot. With one slot, a malformed inspection blocks
  dispatch for the remaining PVCs. With two slots, an independent PVC can
  still run.
- A retained backup in restore-only mode requires a fresh inspection and
  restore. A retained restore of a different ID records the proved
  milestone, leaves the pending request and consent intact, and starts
  no writer. Newest selection is compared read-only, including after
  interruption.

Focused conflict regression checks:

```sh
go test ./internal/kube -run '^TestCompareAndPatchPVCAnnotations'
go test ./internal/orchestrator -run '^(TestBackupAuthorizationPreservesRequestsThatArriveAfterInspection|TestWorkerObservationFailureBlocksRepositoryFallback)$'
go test ./internal/orchestrator -run '^(TestTerminalBackupProjectionRaces|TestKnownBackupResultWithFailedProjectionBlocksRepositoryFallback)$'
```

These tests inject API conflicts with fake reactors because the ordinary fake
tracker does not enforce resourceVersion concurrency. They check fresh versions,
unchanged annotation preconditions, bounded retries, identical-result races
before and during projection, conflicting run/time changes, and durable
projection before cleanup. If recording a valid terminal result fails, the
invocation must preserve the worker and temporary resources even when a
repository inspection can confirm the backup. Manual and scheduled
invocations must still be serialized as described in the
[operations guide](IMPLEMENTATION.md#manual-invocations-and-overlap).

### Recovery capacity

Run the following packages together to cover sizing, worker recovery,
failure classification and monitoring. The tests also exercise scheduling,
storage identity and worker reservations.

```sh
go test ./internal/run ./internal/metrics ./internal/restic ./internal/kube ./internal/orchestrator
```

- Validate positive whole bytes, suffixes, numeric equivalence, overflow
  and rounding from the actual first binding. Check automatic sizing and
  explicit requests separately from clone sizing.
- Check when scheduled and forced backups verify. Cover disabled verification,
  missing and recent timestamps, changes to the override with and without a
  warning, mid-run edits and unchanged settings after a successful retry.
  A failed early capacity test must remain due on the next eligible backup.
  Disabling verification must still allow an accepted retry to finish.
- Check JSON framing, mixed errors, malformed records, oversized diagnostics,
  misleading filenames, filesystem statistics and bounded termination results.
  Check redaction of multiline passwords in plain and JSON diagnostics
  without altering the worker environment or classification.
  Exercise the pinned binary before changing the classifier.
- Pair a valid exhaustion result with worker exit 1, then vary the exit,
  signal, OOM status and Job deadline. Check the initial backup, continuation
  and explicit restore. Contradictory status must prevent retry dispatch.
- Inject interruptions at projection, claim replacement, Job creation and
  cleanup. Check original identities, changed full IDs after tagging,
  lost evidence, duplicate starts, deadline and worker-slot enforcement.
  A continuation must never repeat backup or recreate a pinned target.
- Interrupt the UID patch after creating the larger claim or retry Job.
  Restart before and after the preparation deadline. Check compatible
  reattachment, orphan Pods, lost management labels and denied reads.
  Distinguish a refused initial create from failure to observe existing
  work. Check that every surviving claim remains tracked.
- Replace the clone or scratch claim before either worker's first Pod.
  Inject a snapshot read error and a conflict on the initial handoff.
  Check that mismatches retain the original evidence and a valid handoff
  records the backup, warning and retry together.
- Inject a conflict while recording the retry result, then start source
  deletion, replace a volume or change a milestone. Verify that the result stays
  unconsumed. An unrelated edit must survive a successful retry of the
  write without another worker.
- Stall deletion during preparation and cleanup. Start a fresh
  orchestrator after the first Job disappears. Verify ordered cleanup,
  bounded waits, refusal of replacements, removal of temporary state
  and preservation of existing warnings and failure markers.
- Block retry projection or first-attempt cleanup on restart. Inject
  conflicting inspections, including an active-to-terminal transition.
  Check that one slot stays reserved and a second slot remains usable.
  After recovery, check ordered cleanup, slot release and a single due
  check. Cover forced and not-due backups after a retry or successful
  application restore.
- Check preflight refusal before consent, incomplete resize, explicit
  recovery after partial writes and no automatic restore replacement.
  Keep confirmed target problems independent of verification warnings.

### Backup health

The marker and orchestration tests cover typed failure classification, replay,
component omissions, atomic projection, source replacement and conditional
clearing after cleanup. The exporter tests use a fake clock and parse HTTP
exposition, including initial and stale scans, restart, opt-out, re-enabling
and removal. They check exact calendar boundaries, irregular schedules,
daylight-saving transitions and invalid metadata. Check all three capacity
codes, deduplication, coexistence with freshness and invalid state, and
the bound-byte gauge only during a proved larger success warning. These
tests run without a Prometheus server.

## Docker-backed Restic integration

Run the real-Restic integration target separately:

```sh
make restic-integration
```

The target builds the default orchestrator and worker image, verifies its
Restic 0.18.1 binary, and runs the Docker-backed `resticintegration` tests.
It fails if Docker, the image build, or Restic is unavailable.

This coverage exercises the boundaries that mocked argv tests cannot establish:
Restic exit status `3`, tag-induced snapshot-ID changes, exact snapshot time,
explicit parent selection, abandoned-candidate forgetting, retention filtering,
exact restore selection, content/tree comparison, and read-only repository
inspection.

`TestRealResticCapacityRetry` fills an 8 MiB source with mixed allocations.
Ordinary restore fails on an 8 MiB target. A fresh 16 MiB target allows
the continuation to verify the same snapshot and run maintenance. Reject
a duplicate continuation in the existing work directory. Check explicit
recovery independently on small and large targets.

`TestRealResticRetryStillTooSmall` uses a 58 MiB nonzero file and a 32 MiB
gap. Both 64 MiB and 77 MiB targets must fail on the same completed ID.
An independent 96 MiB first-attempt control verifies the tree, including
a symlink and a file under `lost+found`.

`TestRealResticReservedAndSparseZeros` compares a hole with a preallocated
zero file. Check allocation on fresh targets and an existing matching hole
on authorized overwrite. These are controlled filesystem observations,
not application reservation guarantees.

`TestRealResticSocketAndHardLinks` binds and closes a Unix socket in the
worker image before backup. It requires one counted omission alongside a
FIFO, dangling links, an empty file, regular `ipc-socket` and `ordinary.sock`
paths, hard links and `lost+found` contents. It checks shared inode identity,
mode and modification time.

`TestRealResticVerificationFailureDiagnostics` checks a read-only mount,
inode exhaustion and nonzero data exceeding the target limit. Only confirmed
target block exhaustion may carry the typed code. Require diagnostics, a
surviving completed backup and skipped maintenance. Check the exact final
snapshot ID and tags independently.

### SELinux regression check

Argument tests require ordinary writes without `--sparse`, JSON output and
the same SELinux filter on both verification attempts, empty-target recovery
and authorized overwrite. Only the last adds `--delete`.
To exercise the kernel denial, use an isolated Linux guest with SELinux
enforcing and disposable ext4 filesystems. Docker mounts on a host without
SELinux cannot establish this behavior.

1. Keep the source's filesystem-created `lost+found`. Add a payload, a
   symlink and a directory with a `user.*` attribute. Mount the source
   read-only, run a backup with verification due and record the final full ID.
2. Inspect `restic cat tree "$id:/source"`. Check that `lost+found` has no
   stored `security.selinux` attribute and that the unrelated attribute is
   present on its own entry. A displayed security context alone does not
   establish which attributes were stored.
3. Use a fresh empty target where the kernel labels new directories. Ensure
   Restic creates `lost+found` itself. An unfiltered Restic 0.18.1 restore of
   `"$id:/source"` should exit 1 with `xattr.LRemove` denied for
   `security.selinux`. A successful control leaves the denial untested.
4. Run the restore worker with the same full ID on another empty filesystem.
   Require success and check the reported ID. On both the verification and
   recovery mounts, check the destination label, unrelated attribute, payload
   and symlink. Require successful comparison and both snapshot tags.

## Deployment rendering

The Jsonnet tests cover normal, verification-enabled, restore-only and
cleanup modes, plus the optional exporter, both PVC scopes, least-privilege
RBAC, shared policy revisions and ServiceMonitor discovery. The Minikube
environments omit the API server address because the harness renders locally
and applies through the explicit profile context.
With the Jsonnet dependencies installed, run the assertions and render a local
manifest from the repository root.

```sh
jsonnet -J jsonnet/vendor -J jsonnet/lib jsonnet/backup_test.jsonnet
TANKA_DANGEROUS_ALLOW_REDIRECT=true tk show jsonnet/environments/minikube \
  --ext-str imageTag=local
TANKA_DANGEROUS_ALLOW_REDIRECT=true tk show \
  jsonnet/environments/minikube/e2e/fixtures/backup-scheduling --ext-str imageTag=local
python3 -m unittest discover -s jsonnet/environments/minikube -p 'test_*.py'
```

Review the rendered CronJob arguments, stable installation labels,
`concurrencyPolicy: Forbid`, `backoffLimit: 0`, `restartPolicy: Never` and
RBAC rules. The orchestrator creates the repository PV at runtime. Check
its `Retain` reclaim policy in
[`BuildManagedNFSInfrastructure`](../internal/kube/homelab.go) or on the
PV during a disposable Minikube run.

## Minikube E2E validation

The Minikube suite is a disposable, black-box check of the rendered runtime,
CSI snapshot and clone path, pinned in-profile NFS fixture, both images,
and the documented PVC and Restic outcomes. It uses the explicit
`MINIKUBE_PROFILE` value (default `restic-e2e-test`) for every Minikube command
and its matching explicit Kubernetes context; it never relies on the caller's
current context.

Use these focused debugging commands:

```sh
make e2e-infra-smoke
make e2e-scenario E2E_SCENARIO=backup-scheduling
make e2e-scenario E2E_SCENARIO=interrupted-recovery
make e2e-scenario E2E_SCENARIO=verification-restore
make e2e-scenario E2E_SCENARIO=cleanup-isolation
```

Each focused command recreates its dedicated profile. The infrastructure smoke
proves the shared fixtures and removes a successful profile. A focused scenario
then establishes those prerequisites and runs exactly the selected scenario.
The four workflows cover backup scheduling and a one-shot force request,
active-work recovery, verification plus explicit full-ID restore, and
independent-PVC progress with label-authorized cleanup and repository-data
preservation.

The backup-scheduling workflow must include more due PVCs than `max-workers`
and prove that one CronJob-derived orchestrator Job waits across worker waves,
projects every final result, cleans every safely resolved temporary resource,
and exits only after the invocation work set is drained. The exporter must
remain outside those slots. This fixture enables two-second scans without a
ServiceMonitor. It injects invalid daily retention, checks the failed parent
and durable marker, restarts the exporter, repairs the override and verifies
a not-due poll leaves the same problem visible. A distinct forced backup must
finish cleanup and resolve the marker and series. The harness reads the
Service through the Kubernetes API proxy and waits for new scan timestamps.
Prometheus Operator discovery and alert delivery require separate verification.

The verification/restore workflow requests 3 GiB for verification and checks
that the snapshot clone has a distinct request. On the recreated 2 GiB
target, require an expected refusal before consent consumption, with no
Restore worker or restore milestone and a durable `restore_target_undersized`
marker. Withdraw the unused consent and set a suitable minimum for the
known fixture. A separate explicit invocation must complete inspection and
empty-only restore, project the exact verified ID, clear the target marker
and finish cleanup. Check the restored tree. The CSI fixture tests requested
and bound sizes. Use the limited Docker filesystems for actual exhaustion.
The interrupted-recovery workflow must stop one exact in-flight orchestrator
after it has dispatched child work, then prove that one replacement invocation
reattaches and finishes that work without a duplicate. Cleanup isolation must
prove that its one expected-failing invocation still drains the independent
valid PVC; repeated successful progression polls are not acceptance evidence
for either workflow.

Cleanup isolation also removes the PV namespace label to simulate an upgrade.
The next normal poll must restore the label and preserve both PV and PVC UIDs.
Remove the label again before explicit cleanup and verify the pair is removed
and the repository remains readable.

Run the final clean-suite gate once only after focused verification is complete:

```sh
make e2e
```

This command recreates one profile, builds and loads both Dockerfile targets
(`backup-orchestrator` and `metrics-exporter`) once, completes
the infrastructure smoke assertions without tearing the successful smoke down,
then runs all four scenarios serially in that same profile. It performs one
successful-profile cleanup only after every scenario passes. A failed smoke,
scenario, diagnostic, or cleanup preserves its profile and scenario evidence
and prints explicit inspection commands; diagnose the first failure with the
focused command rather than rerunning the complete suite. The harness may make
one clean-profile retry only for an unambiguous infrastructure startup or
transport failure before assertions begin.

E2E intentionally samples only cross-component workflows. Configuration and
state-machine matrices remain in Go tests, while detailed Restic selection,
tag, retention, prune, and comparison semantics remain in
`make restic-integration`.
