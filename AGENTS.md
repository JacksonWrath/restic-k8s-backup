# Working on restic-k8s-backup

A Kubernetes CronJob runs a finite Go CLI. A backup or restore invocation
discovers enabled PVCs once, processes that set, and exits. Backup workers
read CSI snapshot clones and write one Restic repository per PVC on NFS.
Restore and managed resource cleanup are separate, explicit modes.

## Public repository

This repository is public. Keep private and environment-specific information
out of code, examples, fixtures, documentation, logs, and commit messages.
Use synthetic names, `example.test` hosts, and placeholders. Never commit
credentials, Secret data, kubeconfigs, real cluster names, internal addresses,
NFS exports from a deployment, or personal filesystem paths.

Before committing, review `git status --short`, `git diff --cached`, and the
proposed message. Check new files and generated output too. Stage only intended
paths. If you find sensitive material, leave it out and flag its location
without repeating the value.

## Where to start

| Question | Start here |
| --- | --- |
| Which process runs? | `cmd/backup-orchestrator/main.go` dispatches the orchestrator and the `inspect`, `backup`, `verify-retry`, and `restore` workers in the same image. |
| How is work scheduled? | In `internal/orchestrator`, follow `service.go` → `workset.go` → `pvc_lifecycle.go`. `inventory.go` accounts for existing Jobs. |
| Why did a PVC run or stall? | In that package, check `backup.go`, `restore.go`, and `inspection.go` for decisions, then `terminal.go` for results and PVC milestones. |
| Who owns Kubernetes operations? | `internal/kube` builds and validates resources. See `job_wait.go` for Job and Pod identity and `client.go` for conditional PVC patches. |
| Where are worker contracts and commands? | `internal/run` defines IDs, metadata, and results. `internal/repository` handles paths, tags, and snapshot selection. `internal/restic` executes Restic and verifies restores. |
| How do settings reach the CLI? | Compare `jsonnet/backup.libsonnet` and `jsonnet/backup_test.jsonnet` with `internal/config` and the flag table in [the operations guide](docs/IMPLEMENTATION.md). |

Read [the approved design](docs/DESIGN.md) in full before changing runtime
structure, behavior, deployment, or tests. It governs when code and docs
disagree. Read any applicable approved plan. Flag conflicts and get approval
before changing an invariant. Keep the operator and testing guides in sync.

## Invariants

- Keep changes small and focused. Preserve the finite CLI. Avoid controllers,
  CRDs, generic workflow engines, client-go mirror interfaces, reflection,
  untyped resource frameworks, and one abstraction per Kubernetes kind.
- Kubernetes resources and PVC annotations hold durable workflow state.
  Restic tags prove repository outcomes. Tagging changes the snapshot ID.
  Validate the full ID and source and run tags after each change. Never infer
  identity from `latest`, creation time, or logs.
- Validate ownership and relevant immutable configuration before reusing or
  changing resources. Names alone never authorize deletion. Explicit cleanup
  requires both stable management labels and must preserve repository data.
- Count inspections and active backup and restore workers, including
  verification, against `max-workers`. Keep the slot through the handoff from
  inspection to worker, milestone recording, and cleanup.
- Record each achieved milestone before deleting evidence. If recording a
  valid worker result fails, preserve it for recovery. Do not fall back to
  repository inspection and lose the worker's separate component outcomes.
- Use validated environment variables or structured data for dynamic values
  and Secret references for credentials. Never interpolate annotations into
  shell source.

## Verification

Add focused regression tests and run at least these checks from the root.

```sh
go test ./...
go vet ./...
```

See [the testing guide](docs/TESTING.md) for race checks, Docker-backed
`make restic-integration`, rendering, and the four Minikube workflows.
`make test` includes Minikube and recreates a profile.

- Use only the dedicated `MINIKUBE_PROFILE` (default `restic-e2e-test`) and
  its explicit matching Kubernetes context. Never rely on or change the
  caller's current context.
- Diagnose with `make e2e-infra-smoke` or
  `make e2e-scenario E2E_SCENARIO=<scenario-name>`. Each recreates its
  profile. Preserve the first failure and its resources for inspection.
- Run `make e2e` once for final acceptance. It runs smoke and all four
  scenarios serially in one profile and cleans up only on success. The only
  automatic retry is one clean profile for an unambiguous startup or transport
  failure before infrastructure assertions begin.

## Documentation editing restrictions

Sections of documentation, including the README, which are labeled as being a "human comment" or otherwise written by the user should not be edited. If a discrepancy is observed, it should be flagged and the user notified of what changes are required.
