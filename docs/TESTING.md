# Local Verification Guide

This guide is the active local verification guide for the simplified runtime.
The behavioral contract is [DESIGN.md](DESIGN.md), and implementation and
operator details are in [IMPLEMENTATION.md](IMPLEMENTATION.md).

## Go checks

Run the repository-wide checks from the repository root:

```sh
go test ./...
go vet ./...
go test -race ./...
```

Use focused package checks while iterating on the corresponding boundary:

```sh
go test ./internal/config
go test ./internal/run ./internal/repository
go test ./internal/restic ./internal/kube
go test ./internal/orchestrator ./cmd/backup-orchestrator
```

The local suite covers final configuration and flags; repository paths and
tags; full snapshot-ID validation; bounded read-only inspection; worker results
and exact snapshot completion times; normal backup, verification, retention,
and prune outcomes; restore-only safety; one-shot annotations; active-work
capacity; Kubernetes ownership checks; NFS validation; and explicit
managed-resource cleanup.

## Docker-backed Restic integration

Run the real-Restic integration target separately:

```sh
make restic-integration
```

The target builds the combined image, verifies its Restic 0.18.1 binary, and
runs the Docker-backed `resticintegration` tests. It deliberately fails if
Docker, the image build, or Restic is unavailable; it never converts that
missing dependency into a skipped test.

This coverage exercises the boundaries that mocked argv tests cannot establish:
Restic exit status `3`, tag-induced snapshot-ID changes, exact snapshot time,
explicit parent selection, abandoned-candidate forgetting, retention filtering,
exact restore selection, content/tree comparison, and read-only repository
inspection.

## Deployment rendering

The Jsonnet tests cover normal, verification-enabled, restore-only, and
cleanup render shapes. Render a local manifest for inspection with:

```sh
TANKA_DANGEROUS_ALLOW_REDIRECT=true tk show jsonnet/environments/minikube \
  --ext-str imageTag=local
```

Review the final CronJob arguments and stable installation labels, the
`concurrencyPolicy: Forbid` setting, `backoffLimit: 0`, `restartPolicy: Never`,
retain-style NFS PV behavior, and the least-privilege RBAC rules. Rendering is
not an E2E acceptance run.

## Minikube E2E validation

The Minikube suite is a disposable, black-box check of the rendered runtime,
CSI snapshot and clone path, pinned in-profile NFS fixture, combined image,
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

Run the final clean-suite gate once only after focused verification is complete:

```sh
make e2e
```

This command recreates one profile, builds and loads the image once, completes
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
