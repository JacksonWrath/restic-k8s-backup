# restic-k8s-backup - The Human's Comment

This is a CronJob-driven orchestrator that backs up PVCs to restic repos on an NFS share. It can also, at a specified interval, perform a cloned restore and verify the restore matches the snapshot it just backed up.

I wanted a straightforward utility that backs up my PVCs in my homelab and verifies they're actually valid (looking at you Kasten...), and I wanted it to back them up to an NFS share. Nothing great for that seemed to really exist, so I used Codex to make one. (Honestly, k8up could do what I want, but is over-complicated for my needs on scheduling, policies, and restoration.)

It explicitly does NOT back up any cluster state. I define that in another repo. It's also only crash-consistent, because that's all I need.

# AI Content Follows

`restic-k8s-backup` is a finite, CronJob-driven backup orchestrator for
Kubernetes PVCs. It snapshots selected volumes, mounts read-only clones in
temporary Restic Jobs, writes isolated repositories to an NFS share, and can
periodically restore and compare the exact snapshot it just created.

The approved target contract is
[docs/HOMELAB_DESIGN.md](docs/HOMELAB_DESIGN.md). The ordered runtime cutover is
in [docs/HOMELAB_SIMPLIFICATION_PLAN.md](docs/HOMELAB_SIMPLIFICATION_PLAN.md),
and the later E2E replacement is in
[docs/HOMELAB_E2E_SIMPLIFICATION_PLAN.md](docs/HOMELAB_E2E_SIMPLIFICATION_PLAN.md).
Until those cutovers refresh the public documentation, `docs/DESIGN.md`,
`docs/IMPLEMENTATION.md`, `docs/TESTING.md`, and the remaining AI-authored
content below describe the pre-cutover system and are not authoritative when
they conflict with the homelab documents.

## Scope

The orchestrator:

- discovers PVCs labeled `backup.restic.io/enabled: "true"`;
- creates a CSI `VolumeSnapshot` and temporary clone PVC;
- runs Restic backup and retention against a per-PVC repository on managed NFS
  storage;
- optionally restores the exact new snapshot into a temporary PVC and compares
  it with the clone;
- records durable results on the source PVC before cleaning up owned ephemeral
  resources;
- resumes interrupted backup, verification, restore, and cleanup work from
  Kubernetes resources and PVC metadata; and
- supports declarative restores, explicit retention-only maintenance, and
  explicit managed-resource cleanup.

It does not back up Kubernetes objects or coordinate application-specific
freeze/thaw hooks. Snapshots are crash-consistent unless the application and
storage system provide stronger guarantees.

## Quick start

### Prerequisites

You need:

- Kubernetes with the CSI snapshot controller and a compatible
  `VolumeSnapshotClass`;
- an NFS server and the NFS CSI driver (default `nfs.csi.k8s.io`);
- Jsonnet and Tanka to render and deploy the manifests; and
- an Opaque Restic password Secret in the orchestrator namespace.

Create the source password Secret:

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: restic-repository-password
  namespace: backup-system
type: Opaque
stringData:
  password: "replace-with-a-strong-password"
```

Label a PVC and optionally override its snapshot class or retention:

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: app-data
  namespace: apps
  labels:
    backup.restic.io/enabled: "true"
  annotations:
    backup.restic.io/snapshot-class: "rook-ceph-block"
    backup.restic.io/retention-keep-daily: "7"
    backup.restic.io/retention-keep-weekly: "4"
spec: ...
```

Import [jsonnet/backup.libsonnet](jsonnet/backup.libsonnet), call
`backupOrchestrator(config)`, and configure it for your environment. The NFS
server, export path, and `resticImage` are required; the image must be the
project's combined orchestrator/Restic image pinned by semantic-version tag or
digest. Review the default controller namespace and snapshot class. Render and
review the result with Tanka before applying it.

See [docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md) for every CLI option and
the [minikube environment](jsonnet/environments/minikube) for a complete local
example.

## Configuration

Common Jsonnet settings are:

| Setting | Default | Purpose |
| --- | --- | --- |
| `namespace` | `backup-system` | Namespace containing the CronJob and source password Secret |
| `targetNamespace` | all permitted | Restrict PVC discovery to one namespace |
| `schedule` | `0 2 * * *` | CronJob schedule |
| `snapshotClass` | `rook-ceph-block` | Default CSI snapshot class |
| `nfsServer` | required | NFS hostname or IP |
| `nfsPath` | required | NFS export path |
| `nfsSubpath` | empty | Optional subdirectory below the export |
| `nfsCsiDriver` | `nfs.csi.k8s.io` | Static NFS PV CSI driver |
| `maxConcurrentJobs` | `3` | Maximum active Restic runners |
| `restoreVerificationInterval` | disabled | Go duration such as `168h` |
| `restoreOnly` | `false` | Process restores and bootstrap probes without regular backups |
| `resticImage` | required | Immutable combined project runner image used by every runner stage |

The library contains the complete defaults and rendering contract. CLI flags,
environment variables, validation, and resource mechanics are documented in
[docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md).

## Common operations

Trigger the deployed CronJob immediately:

```sh
kubectl create job \
  --from=cronjob/backup-orchestrator \
  manual-backup-run \
  -n backup-system
```

For a declarative restore, first stop workloads that write to the PVC, then set
a validated selector:

```sh
kubectl annotate pvc app-data \
  -n apps \
  backup.restic.io/restore-trigger=latest
```

Run the orchestrator with `--restore-only` when you want to process restores
without scheduling regular backups. After a successful restore, restart the
application workloads.

Explicit cleanup is a separate maintenance operation. Run the orchestrator
image as a one-off Job with `--cleanup-managed-resources`, optionally
`--namespace=<target>`, and the same NFS server, path, subpath, and CSI-driver
settings used for deployment. Review its logs before resuming scheduled work.
The target safety and ordering rules are in
[docs/HOMELAB_DESIGN.md](docs/HOMELAB_DESIGN.md). The current flags described
below and in `docs/IMPLEMENTATION.md` are transitional until the runtime plan
completes.

To run retention without creating a backup, start the same image as a finite
one-off workload with
`--run-retention-maintenance=<namespace>/<pvc>`. This mode may target a
disabled PVC, resumes one exact actionable ledger before allocating a fresh
maintenance ID, and preserves the accepted `last-backup-*` fields.

For a manual Restic restore outside the orchestrator, follow the fallback
walkthrough in [docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md#5-restore-walkthrough).

## Development

Run the local checks from the repository root:

```sh
go test ./...
go vet ./...
go test -race ./...
```

Do not use the current `make e2e` suite as an acceptance gate; it describes the
obsolete architecture. Its side-by-side replacement and final cutover are
defined in
[docs/HOMELAB_E2E_SIMPLIFICATION_PLAN.md](docs/HOMELAB_E2E_SIMPLIFICATION_PLAN.md).

Additional references:

- [Approved target architecture and behavior](docs/HOMELAB_DESIGN.md)
- [Runtime simplification plan](docs/HOMELAB_SIMPLIFICATION_PLAN.md)
- [E2E simplification plan](docs/HOMELAB_E2E_SIMPLIFICATION_PLAN.md)
- [Pre-cutover implementation map](docs/IMPLEMENTATION.md)
