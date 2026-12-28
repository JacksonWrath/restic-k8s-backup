# restic-k8s-backup - The Human's Comment

This is a CronJob-driven orchestrator that backs up PVCs to restic repos on an NFS share. It can also, at a specified interval, perform a cloned restore and verify the restore matches the snapshot it just backed up.

I wanted a straightforward utility that backs up my PVCs in my homelab and verifies they're actually valid (looking at you Kasten...), and I wanted it to back them up to an NFS share. Nothing great for that seemed to really exist, so I used Codex to make one. (Honestly, k8up could do what I want, but is over-complicated for my needs on scheduling, policies, and restoration.)

It explicitly does NOT back up any cluster state. I define that in another repo. It's also only crash-consistent, because that's all I need.

# AI Content Follows

`restic-k8s-backup` is a finite, CronJob-driven backup orchestrator for
Kubernetes PVCs. It snapshots selected volumes, mounts read-only clones in
temporary Restic Jobs, writes isolated repositories to an NFS share, and can
periodically restore and compare the exact snapshot it just created.
An optional [Prometheus exporter](docs/IMPLEMENTATION.md#backup-health-exporter)
reports unresolved failures and overdue backups between scheduled runs.

The approved behavior is in [docs/DESIGN.md](docs/DESIGN.md). Deployment,
configuration, and recovery details are in
[docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md); local verification is in
[docs/TESTING.md](docs/TESTING.md). The [problem code reference](docs/ERRORS.md)
explains how to diagnose and resolve each problem.

## Scope

The orchestrator:

- discovers PVCs labeled `backup.restic.io/enabled: "true"`;
- creates a CSI `VolumeSnapshot` and temporary clone PVC;
- runs Restic backup and retention against a per-PVC repository on managed NFS
  storage;
- optionally restores the exact new snapshot into a temporary PVC and compares
  it with the clone;
- records achieved milestones and, when enabled, unresolved backup failures
  on the source PVC;
- resumes or replaces interrupted work using managed Kubernetes resources and
  exact Restic snapshot facts; and
- supports normal backup, explicit restore-only, and explicit managed-resource
  cleanup modes.

It does not back up Kubernetes objects or coordinate application-specific
freeze/thaw hooks. Snapshots are crash-consistent unless the application and
storage system provide stronger guarantees.

## Quick start

### Prerequisites

You need:

- Kubernetes with the CSI snapshot controller and a compatible
  `VolumeSnapshotClass`;
- filesystem PVCs whose storage class can bind temporary clones and
  verification claims before a worker Pod is scheduled;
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
`backupOrchestrator(config)`, and configure it for your environment. Normal
and restore-only modes require the NFS server/export, credential Secret, and
an immutable combined orchestrator/Restic image (semantic-version tag or
digest; the documented local minikube exception is only for development).
Review the rendered manifest before applying it.

See [docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md) for every CLI option and
the [minikube environment](jsonnet/environments/minikube) for a complete local
example.

## Repository storage layout

Each backed-up PVC gets one Restic repository. They are organized by the provided cluster name,
then namespace, then PVC name.

```text
<nfsExport>/<nfsSubpath>/<cluster-name>/<namespace>/<pvc>/
```

## Configuration

Common Jsonnet settings are:

| Setting | Default | Purpose |
| --- | --- | --- |
| `namespace` | `backup-system` | Namespace containing the CronJob and source password Secret |
| `targetNamespace` | all permitted | Restrict PVC discovery to one namespace |
| `schedule` | `0 2 * * *` | Cron wake-up cadence, not the per-PVC backup schedule |
| `timeZone` | unset | Explicit CronJob time zone, otherwise the controller's zone |
| `snapshotClass` | `rook-ceph-block` | Default CSI snapshot class |
| `nfsServer` | required | NFS hostname or IP |
| `nfsPath` | required | NFS export path |
| `nfsSubpath` | empty | Optional subdirectory below the export |
| `nfsCsiDriver` | `nfs.csi.k8s.io` | Static NFS PV CSI driver |
| `backupInterval` | `24h` | Per-PVC backup interval |
| `verificationInterval` | disabled | Go duration such as `168h` |
| `pruneInterval` | `168h` | Per-repository prune interval |
| `workerActiveDeadline` | `2h` | Active worker deadline |
| `maxWorkers` | `1` | Maximum active workers and read-only inspections |
| `defaultKeepDaily`, `defaultKeepWeekly` | `7`, `4` | Default retention policy |
| `restoreOnly` | `false` | Run only explicit restore processing |
| `cleanupManagedResources` | `false` | Delete application-managed Kubernetes resources only |
| `image` | required | Immutable combined project image used by the orchestrator and workers |
| `metrics.enabled` | `false` | Deploy the separate read-only exporter and record PVC failures |
| `metrics.image` | required when enabled | Separate image for the exporter Deployment |
| `metrics.serviceMonitor.enabled` | `false` | Discover the exporter through Prometheus Operator |

The library contains the complete defaults and rendering contract. CLI flags,
environment variables, validation, and resource mechanics are documented in
[docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md).

## Recovery capacity

An explicit restore requires a bound filesystem PVC with known capacity
and no pending resize. Set `backup.restic.io/restore-capacity: "120Gi"` on
the PVC to test that size during verification and require at least that
capacity for recovery. Without an override, verification uses the clone's
resolved size. Recovery writes can use more space than the source. The
orchestrator never resizes application PVCs.

On confirmed verification target exhaustion, the orchestrator tries the
same completed snapshot once on a fresh larger claim. A successful comparison
and tag readback advance verification, but the parent Job still reports the
initial shortfall.

With verification enabled, a warning without a successful retry keeps
verification due on every scheduled or forced backup. After a successful
retry, the normal interval applies unless the intended capacity changes
while the warning is present. That change requests a test on the next
backup. Only a later backup that verifies on its first attempt at the
intended size and finishes all required work and cleanup clears the warning.
See [recovery sizing](docs/IMPLEMENTATION.md#recovery-sizing).

## Backup health

Set `metrics.enabled` to `true` and supply `metrics.image` in the normal
Jsonnet configuration to serve `/metrics` on the `backup-metrics-exporter`
Service at port 8080. Pin the two images from the same release using their
respective digests or version tags.

| Jsonnet field | Container repository |
| --- | --- |
| `image` | `ghcr.io/jacksonwrath/restic-k8s-backup` |
| `metrics.image` | `ghcr.io/jacksonwrath/restic-k8s-backup-metrics-exporter` |

The CronJob and exporter share a versioned policy ConfigMap. Confirm the
controller's time zone and allow enough completion grace for provisioning,
both verification attempts and every worker wave.

A failed verification stays visible even after a fresh backup milestone and
successful no-op polls. A later backup must finish all due work and cleanup
before the failure clears. See the [operations guide](docs/IMPLEMENTATION.md#backup-health-exporter)
for ServiceMonitor discovery, alert examples, and rollback.

## Common operations

For an immediate manual run, suspend the CronJob first and wait for every
scheduled or manual orchestrator invocation for this installation to exit.
Suspension does not stop existing Jobs. Then trigger the deployed template:

```sh
kubectl create job \
  --from=cronjob/backup-orchestrator \
  manual-backup-run \
  -n backup-system
```

Wait for the manual Job to finish and inspect its outcome before resuming the
CronJob. `concurrencyPolicy: Forbid` covers CronJob-controller scheduling; it
does not serialize `kubectl create job --from=cronjob/...` with scheduled or
other manual invocations. Overlapping orchestrators are not a supported way to
increase throughput; use `maxWorkers`. See the
[operations guide](docs/IMPLEMENTATION.md#manual-invocations-and-overlap) for
conflict handling and recovery from a suspended schedule.

For recovery, keep scheduling suspended and review **every enabled PVC
in scope**. Stop workloads that mount the targets. To select a specific
complete backup, supply its full 64-character Restic snapshot ID.

```sh
kubectl annotate pvc app-data \
  -n apps \
  'backup.restic.io/restore-snapshot=<full-64-character-restic-snapshot-id>'
```

Run one orchestrator Job with `--restore-only`. Without the override it
selects the newest `backup-complete` snapshot. The target must be empty
apart from `lost+found` unless the PVC carries explicit overwrite consent
via `backup.restic.io/restore-allow-non-empty=true`. The orchestrator checks
binding and capacity before consuming consent. Once consumed, authorization
must be renewed for any further non-empty restore.

A failed application restore can leave partial data. The orchestrator never
retries it automatically. A scheduled restore-only CronJob can start a new
invocation, so return to normal mode before resuming the schedule. See the
[restore procedure](docs/IMPLEMENTATION.md#restore-only-recovery-workflow).

Explicit cleanup is a separate maintenance operation. Run the orchestrator
image as a one-off Job with `--cleanup-managed-resources` and, optionally,
`--namespace=<target>`. It deletes only Kubernetes resources carrying both
stable management labels; it never deletes Restic repository data. Review its
logs before resuming scheduled work.

Key run and milestone annotations include `current-run`, `last-backup-run`,
`last-backup-completed-at`, `last-verification-completed-at`,
`last-prune-completed-at`, `last-restore-snapshot`, and
`last-restore-completed-at`. The backup interval starts at the exact Restic
snapshot time recorded in `last-backup-completed-at`. See the
[PVC status reference](docs/IMPLEMENTATION.md#pvc-contract-and-status)
for pending verification work, capacity warnings and failure markers.

## Development

Run the local checks from the repository root:

```sh
go test ./...
go vet ./...
go test -race ./...
make restic-integration
```

The Docker-backed `make restic-integration` target builds the combined image
and runs real-Restic tests with Restic 0.18.1. It fails rather than skipping
when Docker, the image, or Restic is unavailable.

For end-to-end testing, follow the [Minikube guide](docs/TESTING.md#minikube-e2e-validation).
The focused checks and the full `make e2e` suite each recreate a dedicated
Minikube profile. Use a disposable profile and preserve failures for diagnosis.

Additional references:

- [Approved architecture and behavior](docs/DESIGN.md)
- [Implementation and recovery guide](docs/IMPLEMENTATION.md)
- [Problem codes and recovery](docs/ERRORS.md)
- [Backup health exporter and metric definitions](docs/METRICS_EXPORTER.md)
- [Local verification and Minikube E2E](docs/TESTING.md)
