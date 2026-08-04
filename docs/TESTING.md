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

## E2E validation is deferred

The existing minikube E2E harness describes the removed architecture. Do not
run it, repair it, or use it to validate production changes. Its replacement is
defined only by [HOMELAB_E2E_SIMPLIFICATION_PLAN.md](HOMELAB_E2E_SIMPLIFICATION_PLAN.md).
Until that separate workstream performs its final documentation cutover, this
warning is the authoritative E2E guidance.
