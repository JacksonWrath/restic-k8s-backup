# Local and Minikube Testing Guide

**Pre-cutover notice:** This guide describes tests and a minikube suite for the
implementation being replaced. It is not an active acceptance guide. Do not
run the current E2E suite or use its failures to drive production changes.

The runtime documentation task S7 will rewrite the local verification sections
for the simplified implementation and leave E2E explicitly deferred. The
separate [homelab E2E simplification plan](HOMELAB_E2E_SIMPLIFICATION_PLAN.md)
then builds a side-by-side four-scenario replacement; its E4 cutover rewrites
the E2E sections of this guide before `make e2e` becomes authoritative again.

The historical material below remains only as a map of pre-cutover tests and
assets.

## 1. Local Verification

Run the Go checks from the repository root:

```bash
go test ./...
go vet ./...
go test -race ./...
```

The focused Go tests cover configuration, repository recovery schemas and
locators, repository-state crash boundaries, per-PVC retention validation,
typed state reconstruction, immutable runner contracts, UID-bound Job/Pod
observation and deletion, scheduler capacity preservation, transactional
finalization, and bounded explicit cleanup.

Test files follow their owning production concerns:

- `internal/pipeline/state_test.go` covers concrete state reconstruction,
  finalization, and cleanup-only behavior.
- `internal/restic/job_test.go` and `protocol_test.go` cover canonical runner
  rendering and structured outcomes.
- `internal/repository/records_test.go`, `maintenance_test.go`,
  `locator_test.go`, and `tags_test.go` cover canonical version-1 record round
  trips and rejection, stable commit and retention-intent hashes, HEAD
  cross-checking, collision-free v2 and per-attempt ledger paths, unsafe plan
  set rejection, obsolete fixed-record rejection, symlink rejection, and typed
  tag/filter validation.
- `internal/repositorystate/engine_test.go` and `request_test.go` cover strict
  canonical inputs, fixed-path enforcement, initialization interruption and
  resumption, all commit/HEAD publication crash points, fail-closed locks,
  exact Restic identity/tag validation, idempotency, contradictions, strict
  retention planning, exact sorted forget plus separate prune execution,
  empty-removal handling, immutable intent/result publication under the writer
  lock, attempt ordering, deterministic actionable-ledger discovery, and every
  destructive/publication/readback crash boundary.
- `internal/kube/jobs_test.go`, `discovery_test.go`, `volumes_test.go`,
  `credentials_test.go`, and `infrastructure_test.go` cover facade operations
  at their Kubernetes ownership boundary.
- `internal/orchestrator/run_test.go`, `backup_test.go`, `restore_test.go`,
  `runner_observation_test.go`, `infrastructure_test.go`,
  `explicit_cleanup_test.go`, `retention_test.go`, `inventory_test.go`,
  `scheduler_test.go`, and `state_test.go` cover finite workflow orchestration
  by concern. `internal/kube/annotation_patch_test.go` covers exact selective
  annotation comparison and mutation.

Phase 3 change detectors additionally prove that candidate scripts contain no
initialization, forget, prune, bootstrap, or raw-`latest` transition; typed
candidate results require full snapshot/source/pipeline identity; every
repository-state committed result carries the selected commit and HEAD
verification proof; each source-PVC/repository mismatch independently records
`NeedsAttention` without mutation, including exact repository source and
pre-commit resumption checks; clone creation failures remain covered through
`reconcileBackup`; repository commit stages reconstruct alongside
their candidate evidence; and PVC finalization projects the exact repository
scope, pipeline, commit, snapshot, acceptance, identity-version, and
verification facts.

The durable-recovery design-remediation detectors additionally prove that:

- old fixed `retention-<commit>.json` and `retention-planned` shapes are
  rejected directly;
- maintenance IDs and attempts resolve to distinct non-traversable paths;
- intent arrays contain sorted full IDs, exactly partition considered
  snapshots, and always keep exact HEAD;
- one-byte intent mutations change the durable SHA-256 authorization;
- the helper request binds policy, repository ID, HEAD proof, maintenance ID,
  attempt, and the prior failed-result hash;
- Restic dry-run uses one conjunctive typed source filter and no destructive
  flag;
- malformed, duplicate, mixed-source, grouped, or HEAD-removing plans publish
  no intent;
- crashes before/after intent and result publication/readback reconstruct as
  absent, incomplete, or terminal from file presence; and
- attempt 2 cannot start after success, incompleteness, or a missing/changed
  failed attempt-1 result.

Use package-scoped commands while iterating, for example:

```bash
go test ./internal/pipeline ./internal/restic
go test ./internal/repository ./internal/config
go test ./internal/kube
go test ./internal/orchestrator
```

The repository-wide commands remain the required final local verification.

Lint the complete sourced E2E harness as one Bash program:

```bash
cd jsonnet/environments/minikube
shellcheck -x run-e2e.sh
cd ../../..
```

Running the files independently loses their shared configuration context and
produces false unused/unassigned-variable findings.

To render the minikube Tanka environment without applying it:

```bash
cd jsonnet
jb install
cd ..
TANKA_DANGEROUS_ALLOW_REDIRECT=true tk show jsonnet/environments/minikube \
  --ext-str imageTag=local \
  --ext-str restoreVerificationInterval=1s \
  --ext-str forceVerificationFailure=false \
  --ext-str restoreOnly=false
```

Inspect the output for `CronJob.spec.concurrencyPolicy: Forbid`, the expected
RBAC verbs, the local combined orchestrator/Restic image, and the configured
flags and environment variables. Runner Jobs are created dynamically by Go and
are covered by the builder and integrated tests.

## 2. Automated E2E Run

Run the current default suite with:

```bash
make e2e
```

This invokes
[`jsonnet/environments/minikube/run-e2e.sh`](../jsonnet/environments/minikube/run-e2e.sh).
The script uses the `restic-e2e-test` profile by default, starts it when needed,
and mutates test resources in that profile. Override its profile and runtime
settings with the environment variables in
[`e2e/config.sh`](../jsonnet/environments/minikube/e2e/config.sh). Set
`E2E_PARALLEL_TESTS=0` to serialize every scenario while debugging.

The pre-exact-HEAD standalone, bootstrap, and declarative raw-`latest` restore
scenarios remain in the harness but are gated by `RUN_RESTORE_TEST=1`. They are
not part of the default suite while candidate backups write only the v2
repository and exact HEAD-based recovery remains assigned to Phase 5. Phase 5
must update those scenarios to resolve and restore the exact committed HEAD
before re-enabling them by default.

The remaining-phase design audit defines mandatory change detectors. Phase 4
now covers:

- deterministic automatic maintenance ID, exact explicit action discovery,
  zero-removal success, one exact-ID forget followed by separate prune,
  attempt-2 replanning under unchanged HEAD, disabled PVC observation,
  multiple-actionable rejection, projection conflicts, and every destructive/
  publication crash boundary.

The later phases still require:

- Phase 5 covers absent versus initialized versus incomplete versus committed
  repositories for empty and non-empty targets in both modes; exact HEAD and
  unique typed-prefix selection; resolve/validate helper proof and discovery;
  exact success/failure status mapping; canonical restore-request publication;
  partial request-matrix and replay rejection; active/terminating target Pod rejection;
  bootstrap emptiness recheck; post-restore HEAD revalidation; failed partial
  evidence preservation; and the first normal backup authorized by an exact
  successful restore baseline.
- Phase 6 runs these as default minikube scenarios, inspects canonical durable
  bytes and full IDs, and exercises the recovery runbook without relying on log
  text as the result oracle.

The entrypoint is intentionally small. Files under
[`jsonnet/environments/minikube/e2e`](../jsonnet/environments/minikube/e2e)
separate configuration, reusable Kubernetes/wait/debug helpers, cluster
setup/cleanup, core backup and reconstruction checks, restore checks, NFS
checks, and suite orchestration.

The default suite currently performs these checks:

1. Enables the CSI snapshot addons, installs Jsonnet dependencies, applies the
   fixtures, builds the combined image, proves it contains executable
   orchestrator and Restic binaries, force-loads it into minikube, and deploys
   the Tanka environment.
2. Runs a successful snapshot/clone backup with exact-ID restore verification,
   durable source-PVC annotations, namespace-local credentials, and normal
   ephemeral cleanup. It also verifies automatic retention uses the accepted
   commit as its action ID, projects an exact succeeded result, persists the
   canonical intent/result ledger, and removes the terminal retention Job.
   While live, it proves inspection, initialization, candidate, verification,
   commit, and retention Pods all use that exact loaded imageID.
3. Disables the source PVC and runs explicit retention-only maintenance,
   proving the mode still targets it, allocates a fresh action after resolving
   the automatic ledger, projects success, cleans its Jobs, and does not create
   a backup pipeline.
4. Corrupts the accepted source-PVC pipeline fact, proves the next run records
   `NeedsAttention`, creates no data-path or commit resource, preserves the
   inspection evidence and prior successful backup fields, and leaves
   `HEAD.json` byte-for-byte unchanged.
5. Reconstructs a partially cleaned, durably finalized pipeline as
   `cleanup-only`, removes its remaining snapshot, and proves that it creates
   no new runner or derived PVC.
6. Forces a candidate verification mismatch, expects Restic exit code `42`,
   records `VerificationFailed`, creates no repository-commit Job, proves HEAD
   still selects the prior accepted snapshot, and preserves candidate evidence
   for inspection.
7. In the isolated `restic-e2e-reconstruction` namespace, resumes a compatible
   pre-existing snapshot and rejects a metadata-correct snapshot whose
   immutable source PVC is wrong, leaving the incompatible resource untouched.
8. Concurrently with step 7, in the isolated `restic-e2e-inventory` namespace,
   reattaches an active Restore Job for a disabled PVC under a one-runner limit.
   A forced Pending observation returns `still-active`, preserves the Job and
   its capacity, and prevents a queued PVC from creating any resource.
9. Runs explicit NFS cleanup against a compatible managed pair, then proves an
    incompatibly configured same-named pair is rejected and preserved.

Steps 7 and 8 form one bounded parallel group. The baseline backup must create
the repository first, and explicit NFS cleanup deletes shared infrastructure,
so the remaining checks stay linear on one minikube cluster.

## 3. Minikube Fixtures

For manual debugging, the relevant files are:

- [`csi-hostpath-snapshotclass.yaml`](../jsonnet/environments/minikube/csi-hostpath-snapshotclass.yaml): CSI hostpath `VolumeSnapshotClass`.
- [`local-nfs-simulation.yaml`](../jsonnet/environments/minikube/local-nfs-simulation.yaml): static test storage rooted at `/tmp/restic-nfs-test` in the minikube node.
- [`restic-secret.yaml`](../jsonnet/environments/minikube/restic-secret.yaml): operator-owned source password Secret.
- [`mock-app.yaml`](../jsonnet/environments/minikube/mock-app.yaml): source PVC and application Pod with the `/data/configs/restore-check.txt` sentinel.
- [`local-restore-test.yaml`](../jsonnet/environments/minikube/local-restore-test.yaml): standalone Restic restore into a target PVC root.
- [`restore-validator.yaml`](../jsonnet/environments/minikube/restore-validator.yaml): Pod used to inspect restored data.

Enable the required addons when setting up a profile manually:

```bash
minikube addons enable volumesnapshots --profile=restic-e2e-test
minikube addons enable csi-hostpath-driver --profile=restic-e2e-test
kubectl apply -f jsonnet/environments/minikube/csi-hostpath-snapshotclass.yaml
```

## 4. Manual Resumption Checks

When debugging restart behavior, use the typed phase names emitted by the
current implementation:

- `backup-job-active`, `verification-job-active`, `restore-job-active`, and
  `bootstrap-probe-active` mean an exact Job UID is still active.
- `backup-job-completed`, `verification-job-completed`,
  `restore-job-completed`, and `bootstrap-probe-completed` mean the Job is
  terminal and its structured termination result is ready for finalization.
- `repository-inspect-active`, `repository-initialize-active`,
  `repository-commit-active`, and `retention-active` consume the same capacity
  and resume through the exact Job/controlled-Pod UID relationship. Their
  corresponding `-completed` phases retain terminal evidence for later durable
  lifecycle sequencing.
- `cleanup-only` means the source PVC already contains a matching durable
  finalization record; reconciliation may delete remaining validated evidence
  but must not create a runner.
- `needs-attention` means ownership, identity, immutable configuration, or
  resource relationships could not be proven. The resources remain untouched.

To test interruption, terminate only the orchestrator Pod after a runner Job
has been created. The runner must remain in Kubernetes. A subsequent
orchestrator run inventories active Jobs before PVC filtering, validates the
Job contract and controlled Pod UID, and reattaches. If observation ends while
the runner is still active or cannot be inspected, queued dispatch stops for
that run and the runner evidence remains available for the next restart.
