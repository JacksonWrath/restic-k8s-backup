# Local and Minikube Testing Guide

This guide describes the current local checks and integrated minikube suite for
`restic-k8s-backup`. The minikube assets live under
[`jsonnet/environments/minikube`](../jsonnet/environments/minikube).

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
- `internal/repository/records_test.go`, `locator_test.go`, and `tags_test.go`
  cover canonical version-1 record round trips and rejection, stable commit
  hashes, HEAD cross-checking, collision-free v2 paths, legacy collision
  detection, symlink rejection, and typed tag validation.
- `internal/repositorystate/engine_test.go` and `request_test.go` cover strict
  canonical inputs, fixed-path enforcement, initialization interruption and
  resumption, all commit/HEAD publication crash points, fail-closed locks,
  exact Restic identity/tag validation, idempotency, contradictions, and
  retention-plan publication.
- `internal/kube/jobs_test.go`, `discovery_test.go`, `volumes_test.go`,
  `credentials_test.go`, and `infrastructure_test.go` cover facade operations
  at their Kubernetes ownership boundary.
- `internal/orchestrator/run_test.go`, `backup_test.go`, `restore_test.go`,
  `runner_observation_test.go`, `infrastructure_test.go`,
  `explicit_cleanup_test.go`, `inventory_test.go`, `scheduler_test.go`, and
  `state_test.go` cover finite workflow orchestration by concern.

Use package-scoped commands while iterating, for example:

```bash
go test ./internal/pipeline ./internal/restic
go test ./internal/repository ./internal/config
go test ./internal/kube
go test ./internal/orchestrator
```

The repository-wide commands remain the required final local verification.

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

Run the complete suite with:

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

The entrypoint is intentionally small. Files under
[`jsonnet/environments/minikube/e2e`](../jsonnet/environments/minikube/e2e)
separate configuration, reusable Kubernetes/wait/debug helpers, cluster
setup/cleanup, core backup and reconstruction checks, restore checks, NFS
checks, and suite orchestration.

The suite currently performs these checks:

1. Enables the CSI snapshot addons, installs Jsonnet dependencies, applies the
   fixtures, builds the orchestrator image, loads it into minikube, and deploys
   the Tanka environment.
2. Runs a successful snapshot/clone backup with exact-ID restore verification,
   durable source-PVC annotations, namespace-local credentials, and normal
   ephemeral cleanup.
3. Reconstructs a partially cleaned, durably finalized pipeline as
   `cleanup-only`, removes its remaining snapshot, and proves that it creates
   no new runner or derived PVC. This runs concurrently with the standalone
   restore in step 6 because cleanup-only performs no Restic repository write.
4. In the isolated `restic-e2e-reconstruction` namespace, resumes a compatible
   pre-existing snapshot and rejects a metadata-correct snapshot whose
   immutable source PVC is wrong, leaving the incompatible resource untouched.
5. Concurrently with step 4, in the isolated `restic-e2e-inventory` namespace,
   reattaches an active Restore Job for a disabled PVC under a one-runner limit.
   A forced Pending observation returns `still-active`, preserves the Job and
   its capacity, and prevents a queued PVC from creating any resource.
6. Restores `latest:/data` into a standalone PVC root and verifies sentinel
   hashes and expected paths.
7. Exercises restore-only bootstrap probes: a missing repository remains
   uninitialized and records `RepositoryMissing`; an existing repository plus
   a non-empty PVC records `SafetyLockRejected` and starts no Restore Job.
8. Exercises bootstrap and explicit restores, verifies data at
   `/data/configs/...` rather than `/data/data/configs/...`, and proves each
   durably recorded exact Restic snapshot ID remains discoverable.
9. Forces a verification mismatch, expects Restic exit code `42`, records
   `VerificationFailed`, and preserves the snapshot, clone, verification PVC,
   backup Job, and verification Job for inspection.
10. Runs explicit NFS cleanup against a compatible managed pair, then proves an
    incompatibly configured same-named pair is rejected and preserved.

The suite has two bounded parallel groups: steps 3 and 6, followed by steps 4
and 5. The baseline backup must create the repository first; the remaining
restore checks delete or annotate `default/mock-app-pvc` and change the shared
CronJob mode; and explicit NFS cleanup deletes shared infrastructure. Those
dependencies require the other checks to stay linear on one minikube cluster.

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
