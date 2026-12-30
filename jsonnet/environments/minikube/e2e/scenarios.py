"""Minikube scenarios for backup, recovery, verification and cleanup."""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from .commands import CommandRunner, Tools
from .config import HarnessConfig, validate_scenario
from .diagnostics import Diagnostics
from .errors import HarnessError
from .invocation import ExactInvocation, InvocationObservation
from .infrastructure import (
    COMBINED_IMAGE,
    EXPORTER_IMAGE,
    NFS_CSI_DRIVER,
    NFS_SERVER_DNS,
    NFS_SHARE,
    InfrastructureSmoke,
)
from .kubernetes import KubeReads, exactly_one
from .lifecycle import run_with_cleanup
from .polls import FinitePoller


CLUSTER_NAME = "minikube"
CONTROLLER_NAMESPACE = "default"
CRONJOB_NAME = "backup-orchestrator"
EXPORTER = "backup-metrics-exporter"
MANAGED_BY = "backup.restic.io/managed-by"
MANAGED_BY_VALUE = "restic-k8s-backup"
INSTANCE = "backup.restic.io/instance"
PV_NAMESPACE = "backup.restic.io/namespace"
RUN_ID = "backup.restic.io/run-id"
SOURCE_PVC = "backup.restic.io/source-pvc"
OPERATION = "backup.restic.io/operation"
ENABLED = "backup.restic.io/enabled"
FORCE_BACKUP = "backup.restic.io/force-backup"
BACKUP_PROBLEMS = "backup.restic.io/backup-problems"
RETENTION_DAILY = "backup.restic.io/retention-keep-daily"
CURRENT_RUN = "backup.restic.io/current-run"
LAST_BACKUP_RUN = "backup.restic.io/last-backup-run"
LAST_BACKUP_COMPLETED_AT = "backup.restic.io/last-backup-completed-at"
LAST_VERIFICATION_COMPLETED_AT = "backup.restic.io/last-verification-completed-at"
RESTORE_SNAPSHOT = "backup.restic.io/restore-snapshot"
RESTORE_CAPACITY = "backup.restic.io/restore-capacity"
RESTORE_CAPACITY_PROBLEM = "backup.restic.io/restore-capacity-problem"
ALLOW_NON_EMPTY = "backup.restic.io/restore-allow-non-empty"
VERIFICATION_REQUEST = "3Gi"
LAST_RESTORE_SNAPSHOT = "backup.restic.io/last-restore-snapshot"
LAST_RESTORE_COMPLETED_AT = "backup.restic.io/last-restore-completed-at"
BACKUP_COMPLETE = "backup-complete"
VERIFIED = "verified"
SOURCE_SECRET = "restic-repo-passwords"
SOURCE_SECRET_KEY = "default-password"
INSPECTOR_SECRET = "e2e-restic-reader"
NFS_CLAIM = "backup-nfs-pvc"
MAX_WORKERS = 2
_SNAPSHOT_ID = re.compile(r"^[0-9a-f]{64}$")
_RFC3339 = re.compile(
    r"^(?P<second>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})"
    r"(?:\.(?P<fraction>\d{1,9}))?(?P<offset>Z|[+-]\d{2}:\d{2})$"
)


@dataclass(frozen=True)
class ScenarioIdentity:
    """All names and repository facts owned by one isolated scenario."""

    name: str
    namespace: str
    source_pvc: str
    repository: str
    inspector_pod: str

    @classmethod
    def create(cls, name: str) -> "ScenarioIdentity":
        namespace = f"e2e-{name}"
        source_pvc = f"{name}-source"
        return cls(
            name=name,
            namespace=namespace,
            source_pvc=source_pvc,
            repository=f"{CLUSTER_NAME}/{namespace}/{source_pvc}",
            inspector_pod=f"{name}-restic-reader",
        )

    @property
    def nfs_pv_name(self) -> str:
        return f"backup-nfs-pv-{self.namespace}"


@dataclass(frozen=True)
class ResourceReference:
    """One observed Kubernetes object, retained only long enough to prove cleanup."""

    name: str
    uid: str


@dataclass(frozen=True)
class ObservedBackupRun:
    """The exact active resources that must disappear after projection."""

    snapshot: ResourceReference
    temporary_pvcs: tuple[ResourceReference, ...]
    worker: ResourceReference
    pod: ResourceReference


@dataclass(frozen=True)
class StableNFSPair:
    """The durable application storage pair, observed by UID and binding."""

    pv: ResourceReference
    pvc: ResourceReference


class WorkerCapacityTracker:
    """Record only public active Job capacity while one invocation runs."""

    def __init__(self, reads: KubeReads, namespace: str, source_pvcs: Iterable[str], maximum: int) -> None:
        self.reads = reads
        self.namespace = namespace
        self.source_pvcs = frozenset(source_pvcs)
        self.maximum = maximum
        self.high_water_mark = 0
        self.samples = 0

    def observe(self, _invocation: InvocationObservation) -> None:
        jobs = self.reads.list(
            "job",
            namespace=self.namespace,
            selector=f"{MANAGED_BY}={MANAGED_BY_VALUE},{INSTANCE}={CLUSTER_NAME}",
        )
        active = 0
        for job in jobs:
            job_labels = labels(job)
            if job_labels.get(SOURCE_PVC) not in self.source_pvcs:
                continue
            status = job.get("status")
            count = status.get("active", 0) if isinstance(status, dict) else 0
            if not isinstance(count, int):
                raise HarnessError("managed worker Job active count was not an integer")
            if count > 0:
                active += 1
        if active > self.maximum:
            raise HarnessError(f"orchestrator exceeded max-workers: observed {active}, configured {self.maximum}")
        self.high_water_mark = max(self.high_water_mark, active)
        self.samples += 1

    def assert_refilled_capacity(self) -> None:
        if self.samples == 0 or self.high_water_mark != self.maximum:
            raise HarnessError(
                "one orchestrator invocation did not fill the configured worker capacity across its work set"
            )


def assert_cronjob_invocation_contract(cronjob: dict[str, Any]) -> None:
    """Keep the longer finite work-set Job under the documented retry contract."""

    spec = cronjob.get("spec")
    if not isinstance(spec, dict) or spec.get("concurrencyPolicy") != "Forbid":
        raise HarnessError("rendered CronJob did not use concurrencyPolicy: Forbid")
    template = spec.get("jobTemplate")
    job_spec = template.get("spec") if isinstance(template, dict) else None
    pod_template = job_spec.get("template") if isinstance(job_spec, dict) else None
    pod_spec = pod_template.get("spec") if isinstance(pod_template, dict) else None
    if not isinstance(job_spec, dict) or job_spec.get("backoffLimit") != 0:
        raise HarnessError("rendered CronJob did not use backoffLimit: 0")
    if not isinstance(pod_spec, dict) or pod_spec.get("restartPolicy") != "Never":
        raise HarnessError("rendered CronJob did not use restartPolicy: Never")


def assert_cronjob_max_workers(cronjob: dict[str, Any], expected: int) -> None:
    spec = cronjob.get("spec")
    template = spec.get("jobTemplate") if isinstance(spec, dict) else None
    job_spec = template.get("spec") if isinstance(template, dict) else None
    pod_template = job_spec.get("template") if isinstance(job_spec, dict) else None
    pod_spec = pod_template.get("spec") if isinstance(pod_template, dict) else None
    containers = pod_spec.get("containers") if isinstance(pod_spec, dict) else None
    if not isinstance(containers, list) or len(containers) != 1 or not isinstance(containers[0], dict):
        raise HarnessError("rendered CronJob did not have exactly one orchestrator container")
    args = containers[0].get("args")
    if not isinstance(args, list) or not all(isinstance(arg, str) for arg in args):
        raise HarnessError("rendered CronJob did not have string orchestrator arguments")
    matches = [arg for arg in args if arg.startswith("--max-workers=")]
    if matches != [f"--max-workers={expected}"]:
        raise HarnessError(f"rendered CronJob did not configure max-workers={expected}")


def managed_selector(
    identity: ScenarioIdentity,
    run_id: str | None = None,
    *,
    operation: str = "backup",
    source_pvc: str | None = None,
) -> str:
    pairs = [
        f"{MANAGED_BY}={MANAGED_BY_VALUE}",
        f"{INSTANCE}={CLUSTER_NAME}",
        f"{SOURCE_PVC}={identity.source_pvc if source_pvc is None else source_pvc}",
        f"{OPERATION}={operation}",
    ]
    if run_id is not None:
        pairs.append(f"{RUN_ID}={run_id}")
    return ",".join(pairs)


def labels(resource: dict[str, Any]) -> dict[str, str]:
    metadata = resource.get("metadata")
    value = metadata.get("labels") if isinstance(metadata, dict) else None
    if not isinstance(value, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in value.items()):
        raise HarnessError("resource did not have a string metadata.labels object")
    return value


def optional_labels(resource: dict[str, Any]) -> dict[str, str]:
    """Read ordinary fixture labels without requiring Kubernetes to emit an empty map."""

    metadata = resource.get("metadata")
    value = metadata.get("labels", {}) if isinstance(metadata, dict) else {}
    if not isinstance(value, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in value.items()):
        raise HarnessError("resource did not have a string metadata.labels object")
    return value


def metadata_value(resource: dict[str, Any], field: str, description: str) -> str:
    metadata = resource.get("metadata")
    value = metadata.get(field) if isinstance(metadata, dict) else None
    if not isinstance(value, str) or not value:
        raise HarnessError(f"{description} did not have metadata.{field}")
    return value


def resource_reference(resource: dict[str, Any], description: str) -> ResourceReference:
    return ResourceReference(
        name=metadata_value(resource, "name", description),
        uid=metadata_value(resource, "uid", description),
    )


def stable_nfs_pair(pv: dict[str, Any], pvc: dict[str, Any], identity: ScenarioIdentity) -> StableNFSPair:
    """Validate the public stable-label and PV/PVC relationship before recording UIDs."""

    for resource, description in ((pv, "managed NFS PersistentVolume"), (pvc, "managed NFS PersistentVolumeClaim")):
        resource_labels = labels(resource)
        if resource_labels.get(MANAGED_BY) != MANAGED_BY_VALUE or resource_labels.get(INSTANCE) != CLUSTER_NAME:
            raise HarnessError(f"{description} did not have both stable installation labels")
    pv_name = metadata_value(pv, "name", "managed NFS PersistentVolume")
    if labels(pv).get(PV_NAMESPACE) != identity.namespace:
        raise HarnessError("managed NFS PersistentVolume has a missing or incorrect namespace label")
    if pv_name != identity.nfs_pv_name:
        raise HarnessError("managed NFS PersistentVolume did not have the scenario's configured identity")
    pvc_name = metadata_value(pvc, "name", "managed NFS PersistentVolumeClaim")
    if pvc_name != NFS_CLAIM:
        raise HarnessError("managed NFS PersistentVolumeClaim did not have the documented claim name")
    pvc_spec = pvc.get("spec")
    if not isinstance(pvc_spec, dict) or pvc_spec.get("volumeName") != pv_name:
        raise HarnessError("managed NFS PersistentVolumeClaim did not bind the observed PersistentVolume")
    pv_spec = pv.get("spec")
    claim_ref = pv_spec.get("claimRef") if isinstance(pv_spec, dict) else None
    if not isinstance(claim_ref, dict) or claim_ref.get("namespace") != identity.namespace or claim_ref.get("name") != pvc_name:
        raise HarnessError("managed NFS PersistentVolume did not claim the observed PersistentVolumeClaim")
    return StableNFSPair(
        pv=resource_reference(pv, "managed NFS PersistentVolume"),
        pvc=resource_reference(pvc, "managed NFS PersistentVolumeClaim"),
    )


def assert_reused_stable_nfs_pair(observed: StableNFSPair, current: StableNFSPair) -> None:
    if current != observed:
        raise HarnessError("managed NFS PV/PVC pair was replaced instead of being reused")


def assert_unmatched_cleanup_sentinel(resource: dict[str, Any], observed: ResourceReference) -> None:
    """A cleanup-scanned kind must survive when either stable label is absent."""

    if resource_reference(resource, "unmatched cleanup sentinel") != observed:
        raise HarnessError("unmatched cleanup sentinel did not retain its exact UID")
    resource_labels = labels(resource)
    if resource_labels.get(MANAGED_BY) == MANAGED_BY_VALUE and resource_labels.get(INSTANCE) == CLUSTER_NAME:
        raise HarnessError("cleanup sentinel unexpectedly carried both stable installation labels")


def assert_observed_resources_absent(
    resources: Iterable[dict[str, Any]], observed: Iterable[ResourceReference], description: str
) -> None:
    """Reject both a surviving object and a same-named replacement.

    The resource label selector proves no new managed resource exists for the
    run.  This independent name check proves the exact active object observed
    before projection was removed, without treating its UID as durable state.
    """

    observed_names = {resource.name for resource in observed}
    survivors = [
        metadata_value(resource, "name", description)
        for resource in resources
        if metadata_value(resource, "name", description) in observed_names
    ]
    if survivors:
        raise HarnessError(f"{description} remained after terminal result projection: {', '.join(survivors)}")


def canonical_snapshot_time(value: object) -> str:
    """Mirror Go's UTC RFC3339Nano projection without losing nanoseconds."""

    if not isinstance(value, str):
        raise HarnessError("Restic snapshot did not have a string time")
    match = _RFC3339.fullmatch(value)
    if match is None:
        raise HarnessError(f"Restic snapshot time was not RFC3339: {value!r}")
    offset = match.group("offset")
    if offset == "Z":
        zone = timezone.utc
    else:
        sign = 1 if offset[0] == "+" else -1
        zone = timezone(sign * timedelta(hours=int(offset[1:3]), minutes=int(offset[4:6])))
    moment = datetime.fromisoformat(match.group("second")).replace(tzinfo=zone).astimezone(timezone.utc)
    fraction = (match.group("fraction") or "").rstrip("0")
    suffix = f".{fraction}" if fraction else ""
    return moment.strftime("%Y-%m-%dT%H:%M:%S") + suffix + "Z"


def exact_complete_snapshot(
    snapshots: Iterable[dict[str, Any]], identity: ScenarioIdentity, run_id: str
) -> dict[str, Any]:
    expected_tags = {
        f"cluster:{CLUSTER_NAME}",
        f"namespace:{identity.namespace}",
        f"pvc:{identity.source_pvc}",
        f"run:{run_id}",
        BACKUP_COMPLETE,
    }
    matches: list[dict[str, Any]] = []
    for snapshot in snapshots:
        tags = snapshot.get("tags")
        if not isinstance(tags, list) or not all(isinstance(tag, str) for tag in tags):
            raise HarnessError("Restic snapshot did not have a string tags array")
        if expected_tags.issubset(set(tags)):
            matches.append(snapshot)
    selected = exactly_one(matches, f"backup-complete Restic snapshot for run {run_id}")
    snapshot_id = selected.get("id")
    if not isinstance(snapshot_id, str) or not _SNAPSHOT_ID.fullmatch(snapshot_id):
        raise HarnessError("backup-complete Restic snapshot did not have a full lowercase ID")
    canonical_snapshot_time(selected.get("time"))
    return selected


def assert_verified_snapshot(snapshot: dict[str, Any], identity: ScenarioIdentity, run_id: str) -> None:
    """Verify the final exact Restic identity retains all expected public tags."""

    exact_complete_snapshot((snapshot,), identity, run_id)
    tags = snapshot.get("tags")
    assert isinstance(tags, list)  # Established by exact_complete_snapshot.
    if VERIFIED not in tags:
        raise HarnessError("exact backup-complete Restic snapshot was not tagged verified")


def complete_snapshots(snapshots: Iterable[dict[str, Any]], identity: ScenarioIdentity) -> list[dict[str, Any]]:
    expected = {f"cluster:{CLUSTER_NAME}", f"namespace:{identity.namespace}", f"pvc:{identity.source_pvc}", BACKUP_COMPLETE}
    result: list[dict[str, Any]] = []
    for snapshot in snapshots:
        tags = snapshot.get("tags")
        if isinstance(tags, list) and all(isinstance(tag, str) for tag in tags) and expected.issubset(set(tags)):
            result.append(snapshot)
    return result


def snapshot_ids(snapshots: Iterable[dict[str, Any]]) -> frozenset[str]:
    ids: list[str] = []
    for snapshot in snapshots:
        snapshot_id = snapshot.get("id")
        if not isinstance(snapshot_id, str) or not _SNAPSHOT_ID.fullmatch(snapshot_id):
            raise HarnessError("Restic snapshot did not have a full lowercase ID")
        ids.append(snapshot_id)
    if len(ids) != len(set(ids)):
        raise HarnessError("Restic snapshot list contained a duplicate full ID")
    return frozenset(ids)


def inspector_snapshot_arguments(identity: ScenarioIdentity) -> tuple[str, ...]:
    return (
        "restic",
        "-r",
        f"/repository/{identity.repository}",
        "snapshots",
        "--json",
        "--no-lock",
    )


def assert_snapshot_clone_relationship(
    snapshot: dict[str, Any], clone: dict[str, Any], worker: dict[str, Any], source_pvc: str
) -> None:
    status = snapshot.get("status")
    if not isinstance(status, dict) or status.get("readyToUse") is not True:
        raise HarnessError("managed VolumeSnapshot was not readyToUse")
    snapshot_spec = snapshot.get("spec")
    source = snapshot_spec.get("source") if isinstance(snapshot_spec, dict) else None
    if not isinstance(source, dict) or source.get("persistentVolumeClaimName") != source_pvc:
        raise HarnessError("managed VolumeSnapshot did not identify the source PVC")
    snapshot_name = metadata_value(snapshot, "name", "managed VolumeSnapshot")
    clone_spec = clone.get("spec")
    data_source = clone_spec.get("dataSource") if isinstance(clone_spec, dict) else None
    if not isinstance(data_source, dict) or data_source != {
        "apiGroup": "snapshot.storage.k8s.io",
        "kind": "VolumeSnapshot",
        "name": snapshot_name,
    }:
        raise HarnessError("managed clone PVC was not sourced from the observed VolumeSnapshot")
    clone_name = metadata_value(clone, "name", "managed clone PVC")
    template = worker.get("spec", {}).get("template") if isinstance(worker.get("spec"), dict) else None
    pod_spec = template.get("spec") if isinstance(template, dict) else None
    volumes = pod_spec.get("volumes") if isinstance(pod_spec, dict) else None
    containers = pod_spec.get("containers") if isinstance(pod_spec, dict) else None
    if not isinstance(volumes, list) or not isinstance(containers, list):
        raise HarnessError("backup Job did not expose Pod volumes and containers")
    clone_volumes = [
        volume
        for volume in volumes
        if isinstance(volume, dict)
        and isinstance(volume.get("persistentVolumeClaim"), dict)
        and volume["persistentVolumeClaim"].get("claimName") == clone_name
        and volume["persistentVolumeClaim"].get("readOnly") is True
    ]
    clone_volume = exactly_one(clone_volumes, "read-only worker volume for the observed clone")
    volume_name = clone_volume.get("name")
    mounts = [
        mount
        for container in containers
        if isinstance(container, dict)
        for mount in (container.get("volumeMounts") if isinstance(container.get("volumeMounts"), list) else [])
        if isinstance(mount, dict) and mount.get("name") == volume_name and mount.get("readOnly") is True
    ]
    exactly_one(mounts, "read-only worker mount for the observed clone")


def assert_verification_capacity(clone: dict[str, Any], verification: dict[str, Any]) -> None:
    clone_request = clone["spec"].get("resources", {}).get("requests", {}).get("storage")
    target_request = verification["spec"].get("resources", {}).get("requests", {}).get("storage")
    if not clone_request or clone_request == VERIFICATION_REQUEST or target_request != VERIFICATION_REQUEST:
        raise HarnessError(
            f"expected only verification to request {VERIFICATION_REQUEST}, "
            f"observed clone {clone_request} and verification {target_request}"
        )


def assert_undersized_refusal(annotations: dict[str, str], snapshot_id: str) -> None:
    if annotations.get(RESTORE_CAPACITY_PROBLEM) != "restore_target_undersized":
        raise HarnessError("undersized restore did not record the expected capacity problem")
    if annotations.get(RESTORE_SNAPSHOT) != snapshot_id or annotations.get(ALLOW_NON_EMPTY) != "true":
        raise HarnessError("undersized restore consumed the snapshot request or overwrite authorization")
    if LAST_RESTORE_SNAPSHOT in annotations or LAST_RESTORE_COMPLETED_AT in annotations:
        raise HarnessError("undersized restore advanced a restore milestone")


def assert_same_active_run(
    jobs: Iterable[dict[str, Any]], current_run: str, original_uid: str
) -> dict[str, Any]:
    selected = exactly_one(jobs, "managed backup Job while the run is active")
    job_labels = labels(selected)
    if job_labels.get(RUN_ID) != current_run:
        raise HarnessError("active backup Job did not retain the PVC current-run identity")
    if metadata_value(selected, "uid", "active backup Job") != original_uid:
        raise HarnessError("ordinary poll replaced the active backup Job")
    return selected


def assert_restore_worker_relationship(worker: dict[str, Any], identity: ScenarioIdentity) -> None:
    """Check only the documented restore operation and its public PVC relationships."""

    worker_labels = labels(worker)
    if worker_labels.get(MANAGED_BY) != MANAGED_BY_VALUE or worker_labels.get(INSTANCE) != CLUSTER_NAME:
        raise HarnessError("Restore Job did not have the stable management labels")
    if worker_labels.get(OPERATION) != "restore":
        raise HarnessError("Restore Job did not identify the restore operation")
    if worker_labels.get(SOURCE_PVC) != identity.source_pvc:
        raise HarnessError("Restore Job did not identify the recreated target PVC")
    if not worker_labels.get(RUN_ID):
        raise HarnessError("Restore Job did not have a run identity")
    template = worker.get("spec", {}).get("template") if isinstance(worker.get("spec"), dict) else None
    pod_spec = template.get("spec") if isinstance(template, dict) else None
    volumes = pod_spec.get("volumes") if isinstance(pod_spec, dict) else None
    if not isinstance(volumes, list):
        raise HarnessError("Restore Job did not expose Pod volumes")

    def pvc_volumes(claim_name: str) -> list[dict[str, Any]]:
        return [
            volume
            for volume in volumes
            if isinstance(volume, dict)
            and isinstance(volume.get("persistentVolumeClaim"), dict)
            and volume["persistentVolumeClaim"].get("claimName") == claim_name
        ]

    target = exactly_one(pvc_volumes(identity.source_pvc), "Restore Job volume for the recreated target PVC")
    target_source = target.get("persistentVolumeClaim")
    assert isinstance(target_source, dict)  # Selected by pvc_volumes.
    if target_source.get("readOnly") is True:
        raise HarnessError("Restore Job mounted the recreated target PVC read-only")
    repository = exactly_one(pvc_volumes(NFS_CLAIM), "Restore Job volume for the managed NFS repository")
    repository_source = repository.get("persistentVolumeClaim")
    assert isinstance(repository_source, dict)  # Selected by pvc_volumes.
    if repository_source.get("readOnly") is True:
        raise HarnessError("Restore Job mounted the managed NFS repository read-only")


def restore_workers_mounting_target(
    jobs: Iterable[dict[str, Any]], identity: ScenarioIdentity
) -> list[dict[str, Any]]:
    """Select real restore workers by their documented target-PVC relationship.

    Read-only repository inspections intentionally share the restore operation
    label, but do not mount the restore target.  A job that mounts the target
    is selected here and then subjected to the complete relationship check.
    """

    selected: list[dict[str, Any]] = []
    for job in jobs:
        spec = job.get("spec")
        template = spec.get("template") if isinstance(spec, dict) else None
        pod_spec = template.get("spec") if isinstance(template, dict) else None
        volumes = pod_spec.get("volumes") if isinstance(pod_spec, dict) else None
        if not isinstance(volumes, list):
            continue
        if any(
            isinstance(volume, dict)
            and isinstance(volume.get("persistentVolumeClaim"), dict)
            and volume["persistentVolumeClaim"].get("claimName") == identity.source_pvc
            for volume in volumes
        ):
            selected.append(job)
    return selected


class BackupScenario:
    """Prepare test PVCs and observe backup outcomes through Kubernetes and Restic."""

    def __init__(
        self,
        config: HarnessConfig,
        name: str,
        *,
        payload_mebibytes: int,
        additional_source_pvcs: tuple[str, ...] = (),
        render_environment_name: str | None = None,
        infrastructure: InfrastructureSmoke | None = None,
    ) -> None:
        self.config = config
        self.identity = ScenarioIdentity.create(name)
        self.payload_mebibytes = payload_mebibytes
        self.additional_source_pvcs = additional_source_pvcs
        self.runner = CommandRunner()
        self.tools = Tools(self.runner, config.profile)
        self.reads = KubeReads(self.tools)
        self.poller = FinitePoller(self.reads, self.tools)
        self.infrastructure = infrastructure if infrastructure is not None else InfrastructureSmoke(config)
        self._owns_infrastructure = infrastructure is None
        self.render_environment = (
            self.infrastructure.environment
            if render_environment_name is None
            else self.infrastructure.environment / "e2e" / "fixtures" / render_environment_name
        )
        self.manifest = ""

    def run(self, scenario: Callable[[], None]) -> None:
        diagnostics = Diagnostics(self.reads)
        run_with_cleanup(
            lambda: self._run(scenario),
            self._cleanup_after_success,
            lambda error: diagnostics.preserve(error, self.identity.namespace),
        )

    def _run(self, scenario: Callable[[], None]) -> None:
        if self._owns_infrastructure:
            self.infrastructure.prepare_for_scenario()
        self.manifest = self.tools.render(self.render_environment, self.config.image_tag)
        self.tools.apply_rendered(self.manifest)
        assert_cronjob_invocation_contract(
            self.reads.get("cronjob", CRONJOB_NAME, CONTROLLER_NAMESPACE)
        )
        self._apply_source_fixture()
        scenario()

    def _cleanup_after_success(self) -> None:
        # Namespace deletion removes namespaced workers, PVCs, credentials, and
        # the independent reader.  The retained managed PV is selected by its
        # public stable labels and its claim relationship, never by its name.
        self._delete_namespace()
        self._delete_scenario_nfs_pv()
        if self.manifest:
            self.tools.kubectl("delete", "-f", "-", "--ignore-not-found", input_text=self.manifest)
        self.tools.kubectl("delete", "secret", SOURCE_SECRET, "--namespace", CONTROLLER_NAMESPACE, "--ignore-not-found")
        if self._owns_infrastructure:
            self.infrastructure.cleanup_after_scenario_success()

    def _apply_source_fixture(self) -> None:
        self.tools.kubectl(
            "apply",
            "-f",
            "-",
            input_text=json.dumps({"apiVersion": "v1", "kind": "List", "items": self._source_resources()}),
        )
        for source_pvc in self.source_pvc_names():
            self._wait_for_pvc(source_pvc)
        self._wait_for_ready_pod(self._writer_pod_name())
        self.tools.kubectl(
            "exec",
            self._writer_pod_name(),
            "--namespace",
            self.identity.namespace,
            "--",
            "/bin/sh",
            "-ec",
            "mkdir -p /data/nested/empty-directory; "
            "printf e2e-nested-file > /data/nested/regular.txt; "
            f"dd if=/dev/urandom of=/data/nested/payload.bin bs=1M count={self.payload_mebibytes} status=none",
        )
        self.tools.kubectl(
            "delete", "pod", self._writer_pod_name(), "--namespace", self.identity.namespace, "--wait=true"
        )

    def source_pvc_names(self) -> tuple[str, ...]:
        return (self.identity.source_pvc, *self.additional_source_pvcs)

    def assert_max_workers(self, expected: int) -> None:
        assert_cronjob_max_workers(
            self.reads.get("cronjob", CRONJOB_NAME, CONTROLLER_NAMESPACE), expected
        )

    def source_pvc(self) -> dict[str, Any]:
        return self.reads.get("pvc", self.identity.source_pvc, self.identity.namespace)

    def source_pvc_by_name(self, name: str) -> dict[str, Any]:
        return self.reads.get("pvc", name, self.identity.namespace)

    @staticmethod
    def annotations(pvc: dict[str, Any]) -> dict[str, str]:
        metadata = pvc.get("metadata")
        values = metadata.get("annotations", {}) if isinstance(metadata, dict) else {}
        if not isinstance(values, dict) or not all(isinstance(key, str) and isinstance(value, str) for key, value in values.items()):
            raise HarnessError("source PVC annotations were not a string object")
        return values

    def observe_active_path(self, run_id: str, *, expect_verification: bool = False) -> ObservedBackupRun:
        selector = managed_selector(self.identity, run_id)
        snapshot = exactly_one(
            self.reads.list("volumesnapshot", namespace=self.identity.namespace, selector=selector),
            "managed VolumeSnapshot for the current run",
        )
        temporary_pvcs = self.reads.list("pvc", namespace=self.identity.namespace, selector=selector)
        snapshot_name = metadata_value(snapshot, "name", "managed VolumeSnapshot")
        clone = exactly_one(
            [
                pvc
                for pvc in temporary_pvcs
                if isinstance(pvc.get("spec"), dict)
                and pvc["spec"].get("dataSource")
                == {"apiGroup": "snapshot.storage.k8s.io", "kind": "VolumeSnapshot", "name": snapshot_name}
            ],
            "managed clone PVC for the current run",
        )
        verification_pvcs = [pvc for pvc in temporary_pvcs if pvc is not clone]
        if expect_verification:
            verification = exactly_one(verification_pvcs, "managed verification PVC for the current run")
            verification_spec = verification.get("spec")
            if not isinstance(verification_spec, dict) or verification_spec.get("dataSource") is not None:
                raise HarnessError("managed verification PVC was not an empty temporary PVC")
            assert_verification_capacity(clone, verification)
        elif verification_pvcs:
            raise HarnessError("backup with verification disabled created an unexpected temporary PVC")
        worker = exactly_one(
            self.reads.list("job", namespace=self.identity.namespace, selector=selector),
            "managed backup Job for the current run",
        )
        status = worker.get("status")
        if not isinstance(status, dict) or not isinstance(status.get("active"), int) or status["active"] < 1:
            raise HarnessError("backup worker was not observable as active")
        assert_snapshot_clone_relationship(snapshot, clone, worker, self.identity.source_pvc)
        if expect_verification:
            verification_name = metadata_value(verification, "name", "managed verification PVC")
            template = worker.get("spec", {}).get("template") if isinstance(worker.get("spec"), dict) else None
            pod_spec = template.get("spec") if isinstance(template, dict) else None
            volumes = pod_spec.get("volumes") if isinstance(pod_spec, dict) else None
            if not isinstance(volumes, list):
                raise HarnessError("verification-enabled backup Job did not expose Pod volumes")
            verification_volume = exactly_one(
                [
                    volume
                    for volume in volumes
                    if isinstance(volume, dict)
                    and isinstance(volume.get("persistentVolumeClaim"), dict)
                    and volume["persistentVolumeClaim"].get("claimName") == verification_name
                ],
                "backup Job volume for the verification PVC",
            )
            verification_source = verification_volume.get("persistentVolumeClaim")
            assert isinstance(verification_source, dict)
            if verification_source.get("readOnly") is True:
                raise HarnessError("backup Job mounted the verification PVC read-only")
        worker_reference = resource_reference(worker, "active backup Job")
        pod = exactly_one(
            self.reads.list("pod", namespace=self.identity.namespace, selector=f"job-name={worker_reference.name}"),
            "Pod for the exact active backup Job",
        )
        pod_reference = resource_reference(pod, "Pod for the exact active backup Job")
        pod_labels = labels(pod)
        if pod_labels.get(RUN_ID) != run_id:
            raise HarnessError("active backup Pod did not retain the PVC current-run identity")
        return ObservedBackupRun(
            snapshot=resource_reference(snapshot, "managed VolumeSnapshot"),
            temporary_pvcs=tuple(resource_reference(item, "temporary backup PVC") for item in temporary_pvcs),
            worker=worker_reference,
            pod=pod_reference,
        )

    def wait_for_active_path(
        self,
        invocation: ExactInvocation,
        *,
        expect_verification: bool = False,
        on_observation: Callable[[InvocationObservation], None] | None = None,
    ) -> tuple[str, ObservedBackupRun]:
        """Observe one public backup data path while this exact Job remains live."""

        def observed(_invocation: InvocationObservation) -> tuple[str, ObservedBackupRun] | None:
            run_id = self.annotations(self.source_pvc()).get(CURRENT_RUN)
            if not isinstance(run_id, str) or not run_id:
                return None
            selector = managed_selector(self.identity, run_id)
            snapshots = self.reads.list("volumesnapshot", namespace=self.identity.namespace, selector=selector)
            if len(snapshots) != 1:
                return None
            snapshot_status = snapshots[0].get("status")
            if not isinstance(snapshot_status, dict) or snapshot_status.get("readyToUse") is not True:
                return None
            expected_temporary_pvcs = 2 if expect_verification else 1
            if len(self.reads.list("pvc", namespace=self.identity.namespace, selector=selector)) != expected_temporary_pvcs:
                return None
            jobs = self.reads.list("job", namespace=self.identity.namespace, selector=selector)
            if len(jobs) != 1:
                return None
            status = jobs[0].get("status")
            if not isinstance(status, dict) or not isinstance(status.get("active"), int) or status["active"] < 1:
                return None
            worker_name = metadata_value(jobs[0], "name", "managed backup Job for the current run")
            if len(self.reads.list("pod", namespace=self.identity.namespace, selector=f"job-name={worker_name}")) != 1:
                return None
            return run_id, self.observe_active_path(run_id, expect_verification=expect_verification)

        return invocation.wait_for(observed, on_observation=on_observation)

    def assert_exact_worker_reattached(
        self, invocation: ExactInvocation, run_id: str, observed: ObservedBackupRun
    ) -> None:
        """Require the replacement invocation to see the original child identity."""

        def reattached(_invocation: InvocationObservation) -> bool | None:
            jobs = self.reads.list("job", namespace=self.identity.namespace, selector=managed_selector(self.identity, run_id))
            if not jobs:
                return None
            worker = assert_same_active_run(jobs, run_id, observed.worker.uid)
            pods = self.reads.list(
                "pod",
                namespace=self.identity.namespace,
                selector=f"job-name={metadata_value(worker, 'name', 'active backup Job')}",
            )
            pod = exactly_one(pods, "Pod for the exact reattached backup Job")
            if resource_reference(pod, "Pod for the exact reattached backup Job") != observed.pod:
                raise HarnessError("replacement invocation did not reattach the exact backup Pod")
            return True

        invocation.wait_for(reattached)

    def assert_all_backup_results_projected(self) -> dict[str, str]:
        """Every captured source must be terminal after one successful invocation."""

        runs: dict[str, str] = {}
        for name in self.source_pvc_names():
            annotations = self.annotations(self.source_pvc_by_name(name))
            run_id = annotations.get(LAST_BACKUP_RUN)
            completed = annotations.get(LAST_BACKUP_COMPLETED_AT)
            if not isinstance(run_id, str) or not run_id or not isinstance(completed, str) or not completed:
                raise HarnessError(f"source PVC {name} did not receive a backup milestone in the invocation")
            if annotations.get(CURRENT_RUN):
                raise HarnessError(f"source PVC {name} retained current-run after invocation completion")
            canonical_snapshot_time(completed)
            runs[name] = run_id
        return runs

    def assert_force_backup_consumed(self) -> None:
        if FORCE_BACKUP in self.annotations(self.source_pvc()):
            raise HarnessError("force-backup remained after the forced invocation completed")

    def snapshots(self) -> list[dict[str, Any]]:
        self._ensure_inspector()
        output = self.tools.kubectl(
            "exec",
            self.identity.inspector_pod,
            "--namespace",
            self.identity.namespace,
            "--",
            *inspector_snapshot_arguments(self.identity),
        ).stdout
        try:
            result = json.loads(output)
        except json.JSONDecodeError as error:
            raise HarnessError("independent Restic inspector did not return JSON") from error
        if not isinstance(result, list) or not all(isinstance(item, dict) for item in result):
            raise HarnessError("independent Restic inspector did not return a snapshot array")
        return result

    def assert_projected_snapshot(self, run_id: str, pvc: dict[str, Any]) -> dict[str, Any]:
        snapshot = exact_complete_snapshot(self.snapshots(), self.identity, run_id)
        completion = self.annotations(pvc).get(LAST_BACKUP_COMPLETED_AT)
        if completion != canonical_snapshot_time(snapshot.get("time")):
            raise HarnessError("PVC backup completion milestone did not equal the exact Restic snapshot time")
        return snapshot

    def assert_verification_projected(self, run_id: str, pvc: dict[str, Any], snapshot: dict[str, Any]) -> None:
        assert_verified_snapshot(snapshot, self.identity, run_id)
        verification_completed = self.annotations(pvc).get(LAST_VERIFICATION_COMPLETED_AT)
        if not verification_completed:
            raise HarnessError("verified snapshot did not advance the source PVC verification milestone")
        canonical_snapshot_time(verification_completed)

    def assert_consumed_worker_and_temporary_cleanup(self, run_id: str, observed: ObservedBackupRun) -> None:
        selector = managed_selector(self.identity, run_id)
        snapshots = self.reads.list("volumesnapshot", namespace=self.identity.namespace, selector=selector)
        if snapshots:
            raise HarnessError("temporary VolumeSnapshot remained after terminal result projection")
        temporary_pvcs = self.reads.list("pvc", namespace=self.identity.namespace, selector=selector)
        if temporary_pvcs:
            raise HarnessError("temporary clone or verification PVC remained after terminal result projection")
        workers = self.reads.list("job", namespace=self.identity.namespace, selector=selector)
        if workers:
            raise HarnessError("consumed terminal backup Job remained after result projection")
        pods = self.reads.list("pod", namespace=self.identity.namespace, selector=selector)
        if pods:
            raise HarnessError("consumed terminal backup Pod remained after result projection")
        assert_observed_resources_absent(
            self.reads.list("volumesnapshot", namespace=self.identity.namespace),
            (observed.snapshot,),
            "exact managed VolumeSnapshot",
        )
        assert_observed_resources_absent(
            self.reads.list("pvc", namespace=self.identity.namespace),
            observed.temporary_pvcs,
            "exact temporary backup PVC",
        )
        assert_observed_resources_absent(
            self.reads.list("job", namespace=self.identity.namespace),
            (observed.worker,),
            "exact consumed backup Job",
        )
        assert_observed_resources_absent(
            self.reads.list("pod", namespace=self.identity.namespace),
            (observed.pod,),
            "exact consumed backup Pod",
        )

    def assert_all_safely_resolved_work_cleaned(self) -> None:
        for source_pvc in self.source_pvc_names():
            selector = managed_selector(self.identity, source_pvc=source_pvc)
            for kind in ("job", "pod", "pvc", "volumesnapshot"):
                resources = self.reads.list(kind, namespace=self.identity.namespace, selector=selector)
                if resources:
                    raise HarnessError(f"safely resolved {kind} resources remained for source PVC {source_pvc}")

    def assert_not_due_noop(self, prior_pvc: dict[str, Any], prior_snapshots: list[dict[str, Any]]) -> None:
        prior_annotations = self.annotations(prior_pvc)
        prior_run = prior_annotations.get(LAST_BACKUP_RUN)
        prior_completion = prior_annotations.get(LAST_BACKUP_COMPLETED_AT)
        if not prior_run or not prior_completion or prior_annotations.get(CURRENT_RUN):
            raise HarnessError("not-due baseline did not contain only a complete backup milestone")
        prior_ids = snapshot_ids(prior_snapshots)
        self.remove_normal_inspector()
        self.poller.run(CONTROLLER_NAMESPACE, CRONJOB_NAME)
        annotations = self.annotations(self.source_pvc())
        if annotations.get(CURRENT_RUN):
            raise HarnessError("ordinary not-due poll left a new current-run")
        if annotations.get(LAST_BACKUP_RUN) != prior_run or annotations.get(LAST_BACKUP_COMPLETED_AT) != prior_completion:
            raise HarnessError("ordinary not-due poll changed the durable backup milestone")
        selector = managed_selector(self.identity)
        if self.reads.list("job", namespace=self.identity.namespace, selector=selector):
            raise HarnessError("ordinary not-due poll created or retained a backup worker")
        if self.reads.list("pod", namespace=self.identity.namespace, selector=selector):
            raise HarnessError("ordinary not-due poll created or retained a backup worker Pod")
        if self.reads.list("volumesnapshot", namespace=self.identity.namespace, selector=selector):
            raise HarnessError("ordinary not-due poll created or retained a temporary VolumeSnapshot")
        if self.reads.list("pvc", namespace=self.identity.namespace, selector=selector):
            raise HarnessError("ordinary not-due poll created or retained a temporary backup PVC")
        current_ids = snapshot_ids(self.snapshots())
        if current_ids != prior_ids:
            raise HarnessError("ordinary not-due poll changed the repository snapshot set")

    def request_force_backup(self) -> None:
        self.tools.kubectl(
            "annotate",
            "pvc",
            self.identity.source_pvc,
            "--namespace",
            self.identity.namespace,
            f"{FORCE_BACKUP}=true",
            "--overwrite",
        )
        if self.annotations(self.source_pvc()).get(FORCE_BACKUP) != "true":
            raise HarnessError("force-backup request was not recorded on the source PVC")

    def recreate_empty_source_for_restore(self, snapshot_id: str) -> None:
        if not _SNAPSHOT_ID.fullmatch(snapshot_id):
            raise HarnessError("restore override must use the exact full snapshot ID")
        self.tools.kubectl(
            "delete", "pvc", self.identity.source_pvc, "--namespace", self.identity.namespace, "--wait=true"
        )
        while True:
            pvcs = self.reads.list("pvc", namespace=self.identity.namespace)
            if not any(metadata_value(pvc, "name", "source PVC") == self.identity.source_pvc for pvc in pvcs):
                break
            time.sleep(1)
        resource = self._empty_source_pvc_resource({RESTORE_SNAPSHOT: snapshot_id})
        self.tools.kubectl("apply", "-f", "-", input_text=json.dumps(resource))
        self._wait_for_pvc(self.identity.source_pvc)
        annotations = self.annotations(self.source_pvc())
        if annotations.get(RESTORE_SNAPSHOT) != snapshot_id:
            raise HarnessError("recreated empty source PVC did not retain the exact restore override")

    def deploy_restore_only_render(self) -> None:
        self.tools.kubectl("delete", "-f", "-", "--ignore-not-found", input_text=self.manifest)
        restore_environment = self.infrastructure.environment / "e2e" / "fixtures" / "verification-restore-only"
        self.manifest = self.tools.render(restore_environment, self.config.image_tag)
        self.tools.apply_rendered(self.manifest)
        cronjob = self.reads.get("cronjob", CRONJOB_NAME, CONTROLLER_NAMESPACE)
        template = cronjob.get("spec", {}).get("jobTemplate") if isinstance(cronjob.get("spec"), dict) else None
        pod_template = template.get("spec", {}).get("template") if isinstance(template, dict) and isinstance(template.get("spec"), dict) else None
        containers = pod_template.get("spec", {}).get("containers") if isinstance(pod_template, dict) and isinstance(pod_template.get("spec"), dict) else None
        if not isinstance(containers, list) or len(containers) != 1 or not isinstance(containers[0], dict):
            raise HarnessError("restore-only rendered CronJob did not have exactly one container")
        args = containers[0].get("args")
        if not isinstance(args, list) or "--restore-only" not in args:
            raise HarnessError("rendered CronJob did not use the supported restore-only mode")

    def maybe_restore_worker(self) -> tuple[dict[str, Any], dict[str, Any]] | None:
        operation_jobs = self.reads.list(
            "job", namespace=self.identity.namespace, selector=managed_selector(self.identity, operation="restore")
        )
        workers = restore_workers_mounting_target(operation_jobs, self.identity)
        if not workers:
            return None
        worker = exactly_one(workers, "target-mounting managed Restore Job")
        assert_restore_worker_relationship(worker, self.identity)
        worker_name = metadata_value(worker, "name", "managed Restore Job")
        pods = self.reads.list("pod", namespace=self.identity.namespace, selector=f"job-name={worker_name}")
        if not pods:
            return None
        pod = exactly_one(pods, "Pod for the exact Restore Job")
        return worker, pod

    def assert_consumed_restore_worker(self, worker: dict[str, Any], pod: dict[str, Any]) -> None:
        # A later ordinary restore-only poll can create a new read-only
        # operation=restore inspection.  It is not a Restore worker because it
        # does not mount the target PVC.  Continue to reject any such
        # target-mounting worker while allowing that documented preflight.
        operation_jobs = self.reads.list(
            "job",
            namespace=self.identity.namespace,
            selector=managed_selector(self.identity, operation="restore"),
        )
        if restore_workers_mounting_target(operation_jobs, self.identity):
            raise HarnessError("consumed terminal Restore Job remained after result projection")
        assert_observed_resources_absent(
            self.reads.list("job", namespace=self.identity.namespace),
            (resource_reference(worker, "exact Restore Job"),),
            "exact consumed Restore Job",
        )
        assert_observed_resources_absent(
            self.reads.list("pod", namespace=self.identity.namespace),
            (resource_reference(pod, "Pod for the exact Restore Job"),),
            "exact consumed Restore Job Pod",
        )

    def assert_restored_tree(self) -> None:
        pod_name = f"{self.identity.name}-restored-tree-reader"
        resource = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": pod_name, "namespace": self.identity.namespace, "labels": {"e2e.restic.io/fixture": "restored-tree-reader"}},
            "spec": {
                "restartPolicy": "Never",
                "containers": [{"name": "reader", "image": COMBINED_IMAGE, "imagePullPolicy": "IfNotPresent", "command": ["/bin/sh", "-ec", "sleep 3600"], "volumeMounts": [{"name": "source", "mountPath": "/data", "readOnly": True}]}],
                "volumes": [{"name": "source", "persistentVolumeClaim": {"claimName": self.identity.source_pvc, "readOnly": True}}],
            },
        }
        self.tools.kubectl("apply", "-f", "-", input_text=json.dumps(resource))
        self._wait_for_ready_pod(pod_name)
        self.tools.kubectl(
            "exec", pod_name, "--namespace", self.identity.namespace, "--", "/bin/sh", "-ec",
            "test -f /data/nested/regular.txt; "
            "test \"$(cat /data/nested/regular.txt)\" = e2e-nested-file; "
            "test -s /data/nested/payload.bin; "
            "test -d /data/nested; "
            "test -d /data/nested/empty-directory; "
            "test -z \"$(ls -A /data/nested/empty-directory)\"",
        )

    def _ensure_inspector(self) -> None:
        pods = self.reads.list("pod", namespace=self.identity.namespace, selector="e2e.restic.io/fixture=restic-reader")
        if not pods:
            self.tools.kubectl(
                "apply",
                "-f",
                "-",
                input_text=json.dumps({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": self.identity.inspector_pod, "namespace": self.identity.namespace, "labels": {"e2e.restic.io/fixture": "restic-reader"}}, "spec": {"restartPolicy": "Never", "containers": [{"name": "reader", "image": COMBINED_IMAGE, "imagePullPolicy": "IfNotPresent", "command": ["/bin/sh", "-ec", "sleep 3600"], "env": [{"name": "RESTIC_PASSWORD", "valueFrom": {"secretKeyRef": {"name": INSPECTOR_SECRET, "key": "password"}}}], "volumeMounts": [{"name": "repository", "mountPath": "/repository", "readOnly": True}]}], "volumes": [{"name": "repository", "persistentVolumeClaim": {"claimName": NFS_CLAIM, "readOnly": True}}]}}),
            )
        else:
            exactly_one(pods, "independent Restic inspector Pod")
        self._wait_for_ready_pod(self.identity.inspector_pod)

    def remove_normal_inspector(self) -> None:
        # A read-only NFS mount can retain stale directory entries across a
        # separate writer's invocation. Remount before comparing snapshot sets.
        self.tools.kubectl(
            "delete",
            "pod",
            self.identity.inspector_pod,
            "--namespace",
            self.identity.namespace,
            "--ignore-not-found",
            "--wait=true",
        )

    def _source_resources(self) -> list[dict[str, Any]]:
        return [
            {"apiVersion": "v1", "kind": "Secret", "metadata": {"name": SOURCE_SECRET, "namespace": CONTROLLER_NAMESPACE}, "type": "Opaque", "stringData": {SOURCE_SECRET_KEY: "minikube-local-test-secret"}},
            {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": self.identity.namespace}},
            {"apiVersion": "v1", "kind": "Secret", "metadata": {"name": INSPECTOR_SECRET, "namespace": self.identity.namespace}, "type": "Opaque", "stringData": {"password": "minikube-local-test-secret"}},
            self._empty_source_pvc_resource(),
            *(self._empty_source_pvc_resource_for(name) for name in self.additional_source_pvcs),
            {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": self._writer_pod_name(), "namespace": self.identity.namespace, "labels": {"e2e.restic.io/fixture": "source-writer"}}, "spec": {"restartPolicy": "Never", "containers": [{"name": "writer", "image": COMBINED_IMAGE, "imagePullPolicy": "IfNotPresent", "command": ["/bin/sh", "-ec", "sleep 3600"], "volumeMounts": [{"name": "source", "mountPath": "/data"}]}], "volumes": [{"name": "source", "persistentVolumeClaim": {"claimName": self.identity.source_pvc}}]}},
        ]

    def _empty_source_pvc_resource(self, annotations: dict[str, str] | None = None) -> dict[str, Any]:
        return self._empty_source_pvc_resource_for(self.identity.source_pvc, annotations)

    def _empty_source_pvc_resource_for(
        self, name: str, annotations: dict[str, str] | None = None
    ) -> dict[str, Any]:
        metadata: dict[str, Any] = {
            "name": name,
            "namespace": self.identity.namespace,
            "labels": {ENABLED: "true"},
        }
        if annotations:
            metadata["annotations"] = annotations
        return {
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaim",
            "metadata": metadata,
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "storageClassName": "csi-hostpath-sc",
                "resources": {"requests": {"storage": "2Gi"}},
            },
        }

    def _writer_pod_name(self) -> str:
        return f"{self.identity.name}-source-writer"

    def _wait_for_pvc(self, name: str) -> None:
        while True:
            pvc = self.reads.get("pvc", name, self.identity.namespace)
            status = pvc.get("status")
            if isinstance(status, dict) and status.get("phase") == "Bound":
                return
            time.sleep(1)

    def _wait_for_ready_pod(self, name: str) -> None:
        while True:
            pod = self.reads.get("pod", name, self.identity.namespace)
            status = pod.get("status")
            if isinstance(status, dict) and status.get("phase") == "Failed":
                raise HarnessError(f"fixture Pod {self.identity.namespace}/{name} failed")
            conditions = status.get("conditions") if isinstance(status, dict) else None
            if isinstance(conditions, list) and any(isinstance(item, dict) and item.get("type") == "Ready" and item.get("status") == "True" for item in conditions):
                return
            time.sleep(1)

    def _delete_namespace(self) -> None:
        self.tools.kubectl("delete", "namespace", self.identity.namespace, "--ignore-not-found", "--wait=true")

    def _delete_scenario_nfs_pv(self) -> None:
        pvs = self.reads.list("pv", selector=f"{MANAGED_BY}={MANAGED_BY_VALUE},{INSTANCE}={CLUSTER_NAME}")
        matches = []
        for pv in pvs:
            claim_ref = pv.get("spec", {}).get("claimRef") if isinstance(pv.get("spec"), dict) else None
            if isinstance(claim_ref, dict) and claim_ref.get("namespace") == self.identity.namespace and claim_ref.get("name") == NFS_CLAIM:
                matches.append(pv)
        if not matches:
            return
        pv = exactly_one(matches, "scenario-managed NFS PersistentVolume")
        self.tools.kubectl("delete", "pv", metadata_value(pv, "name", "scenario-managed NFS PersistentVolume"), "--wait=true")


def exporter_scan(text: str) -> tuple[float, dict[str, float]]:
    """Read only this fixture's simple, unescaped application samples."""
    samples: dict[str, float] = {}
    for line in text.splitlines():
        if not line.startswith("restic_backup_"):
            continue
        try:
            series, value = line.split("} ")
            name, pairs = series.split("{")
            key = name + "{" + ",".join(sorted(pairs.split(","))) + "}"
            if key in samples:
                raise HarnessError(f"duplicate exporter series {key}")
            samples[key] = float(value)
        except ValueError as error:
            raise HarnessError(f"malformed exporter sample {line!r}") from error
    timestamp = samples.pop(f'restic_backup_last_scan_timestamp_seconds{{backup_instance="{CLUSTER_NAME}"}}', None)
    if timestamp is None:
        raise HarnessError("exporter did not report its last complete scan timestamp")
    return timestamp, samples


class BackupSchedulingScenario(BackupScenario):
    def ready_exporter(self) -> ResourceReference:
        self.tools.kubectl(
            "rollout", "status", f"deployment/{EXPORTER}", "--namespace", CONTROLLER_NAMESPACE, "--timeout=2m"
        )
        pods = self.reads.list(
            "pod",
            namespace=CONTROLLER_NAMESPACE,
            selector=f"{MANAGED_BY}={MANAGED_BY_VALUE},{INSTANCE}={CLUSTER_NAME},app.kubernetes.io/component={EXPORTER}",
        )
        pod = exactly_one((p for p in pods if not p["metadata"].get("deletionTimestamp")), "exporter Pod")
        if pod["spec"]["containers"][0]["image"] != EXPORTER_IMAGE:
            raise HarnessError("exporter Pod did not use the dedicated metrics image")
        if {SOURCE_PVC, RUN_ID, OPERATION}.intersection(labels(pod)):
            raise HarnessError("exporter Pod carried ephemeral worker labels")
        return resource_reference(pod, "exporter Pod")

    def scrape(self) -> tuple[float, dict[str, float]]:
        path = f"/api/v1/namespaces/{CONTROLLER_NAMESPACE}/services/{EXPORTER}:metrics/proxy/metrics"
        response = self.tools.kubectl("get", "--raw", path, "--request-timeout=10s")
        return exporter_scan(response.stdout)

    def assert_next_scan(self, *, failed: bool) -> None:
        instance = f'backup_instance="{CLUSTER_NAME}"'
        expected = {
            f"restic_backup_enabled_pvcs{{{instance}}}": len(self.source_pvc_names()),
            f"restic_backup_unhealthy_pvcs{{{instance}}}": int(failed),
        }
        if failed:
            source = f'pvc="{self.identity.source_pvc}",pvc_namespace="{self.identity.namespace}"'
            expected[f'restic_backup_problem{{{instance},{source},reason="pvc_validation_failed"}}'] = 1
        # A cached response from before the transition cannot prove persistence or recovery.
        previous, _ = self.scrape()
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            time.sleep(1)
            timestamp, samples = self.scrape()
            if timestamp > previous:
                if samples != expected:
                    raise HarnessError(f"expected exporter samples {expected}, observed {samples}")
                return
        raise HarnessError(f"exporter did not publish a complete scan after {previous}")

    def invalid_retention_poll(self, first_run: str, exporter: ResourceReference) -> None:
        annotation = ("annotate", "pvc", self.identity.source_pvc, "--namespace", self.identity.namespace)
        self.tools.kubectl(*annotation, f"{RETENTION_DAILY}=not-a-number")
        self.poller.run(CONTROLLER_NAMESPACE, CRONJOB_NAME, expect_success=False)
        self.assert_validation_marker(first_run)
        self.assert_next_scan(failed=True)
        self.tools.kubectl("rollout", "restart", f"deployment/{EXPORTER}", "--namespace", CONTROLLER_NAMESPACE)
        if self.ready_exporter().uid == exporter.uid:
            raise HarnessError("exporter restart did not replace the original Pod")
        self.assert_next_scan(failed=True)
        self.tools.kubectl(*annotation, f"{RETENTION_DAILY}-")

    def assert_validation_marker(self, run_id: str) -> None:
        raw = self.annotations(self.source_pvc()).get(BACKUP_PROBLEMS, "null")
        try:
            marker = json.loads(raw)
        except json.JSONDecodeError as error:
            raise HarnessError("backup-problems annotation was not valid JSON") from error
        if marker != {"reasons": ["pvc_validation_failed"], "blockedRun": run_id}:
            raise HarnessError("invalid retention override did not leave the expected durable validation marker")


class CleanupIsolationScenario(BackupScenario):
    """Check independent PVC outcomes and cleanup authorized by management labels."""

    invalid_pvc_name = "cleanup-isolation-invalid"
    sentinel_name = "cleanup-isolation-unmatched-sentinel"
    post_cleanup_pv_name = "cleanup-isolation-post-cleanup-reader-pv"
    post_cleanup_pvc_name = "cleanup-isolation-post-cleanup-reader-pvc"
    post_cleanup_pod_name = "cleanup-isolation-post-cleanup-reader"

    def __init__(self, config: HarnessConfig, infrastructure: InfrastructureSmoke | None = None) -> None:
        super().__init__(
            config,
            "cleanup-isolation",
            payload_mebibytes=192,
            infrastructure=infrastructure,
        )

    def _source_resources(self) -> list[dict[str, Any]]:
        resources = super()._source_resources()
        resources.append(
            {
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaim",
                "metadata": {
                    "name": self.invalid_pvc_name,
                    "namespace": self.identity.namespace,
                    "labels": {ENABLED: "true"},
                    # This is a documented per-PVC setting, deliberately given
                    # an unsupported value.  It must fail only this PVC.
                    "annotations": {"backup.restic.io/retention-keep-daily": "not-a-number"},
                },
                "spec": {
                    "accessModes": ["ReadWriteOnce"],
                    "storageClassName": "csi-hostpath-sc",
                    "resources": {"requests": {"storage": "2Gi"}},
                },
            }
        )
        return resources

    def _apply_source_fixture(self) -> None:
        super()._apply_source_fixture()
        self._wait_for_pvc(self.invalid_pvc_name)

    def observed_stable_nfs_pair(self) -> StableNFSPair:
        pv = self.reads.get("pv", self.identity.nfs_pv_name)
        pvc = self.reads.get("pvc", NFS_CLAIM, self.identity.namespace)
        return stable_nfs_pair(pv, pvc, self.identity)

    def remove_pv_namespace_label(self, pair: StableNFSPair) -> None:
        path = "/metadata/labels/" + PV_NAMESPACE.replace("/", "~1")
        patch = [
            {"op": "test", "path": "/metadata/uid", "value": pair.pv.uid},
            {"op": "test", "path": path, "value": self.identity.namespace},
            {"op": "remove", "path": path},
        ]
        self.tools.kubectl("patch", "pv", pair.pv.name, "--type=json", "-p", json.dumps(patch))
        if PV_NAMESPACE in labels(self.reads.get("pv", pair.pv.name)):
            raise HarnessError("could not simulate an installation without PV namespace labels")

    def disable_invalid_pvc(self) -> None:
        self.tools.kubectl(
            "label",
            "pvc",
            self.invalid_pvc_name,
            "--namespace",
            self.identity.namespace,
            f"{ENABLED}-",
        )
        current_labels = optional_labels(
            self.reads.get("pvc", self.invalid_pvc_name, self.identity.namespace)
        )
        if ENABLED in current_labels:
            raise HarnessError("invalid PVC remained enabled after its supported opt-out")

    def assert_no_active_mount_of_managed_nfs(self) -> None:
        for pod in self.reads.list("pod", namespace=self.identity.namespace):
            status = pod.get("status")
            if isinstance(status, dict) and status.get("phase") in {"Succeeded", "Failed"}:
                continue
            spec = pod.get("spec")
            volumes = spec.get("volumes") if isinstance(spec, dict) else None
            if isinstance(volumes, list) and any(
                isinstance(volume, dict)
                and isinstance(volume.get("persistentVolumeClaim"), dict)
                and volume["persistentVolumeClaim"].get("claimName") == NFS_CLAIM
                for volume in volumes
            ):
                raise HarnessError("active Pod mounted the managed NFS PVC before explicit cleanup")

    def create_unmatched_sentinel(self) -> ResourceReference:
        resource = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {
                "name": self.sentinel_name,
                "namespace": self.identity.namespace,
                # Secret is scanned by explicit cleanup, but one label is not
                # sufficient cleanup authorization.
                "labels": {MANAGED_BY: MANAGED_BY_VALUE},
            },
            "type": "Opaque",
            "stringData": {"sentinel": "must-survive"},
        }
        self.tools.kubectl("apply", "-f", "-", input_text=json.dumps(resource))
        return resource_reference(
            self.reads.get("secret", self.sentinel_name, self.identity.namespace),
            "unmatched cleanup sentinel",
        )

    def deploy_cleanup_mode(self) -> None:
        self.tools.kubectl("delete", "-f", "-", "--ignore-not-found", input_text=self.manifest)
        cleanup_environment = self.infrastructure.environment / "e2e" / "fixtures" / "cleanup-isolation"
        self.manifest = self.tools.render(cleanup_environment, self.config.image_tag)
        self.tools.apply_rendered(self.manifest)
        cronjob = self.reads.get("cronjob", CRONJOB_NAME, CONTROLLER_NAMESPACE)
        template = cronjob.get("spec", {}).get("jobTemplate") if isinstance(cronjob.get("spec"), dict) else None
        pod_template = template.get("spec", {}).get("template") if isinstance(template, dict) and isinstance(template.get("spec"), dict) else None
        containers = pod_template.get("spec", {}).get("containers") if isinstance(pod_template, dict) and isinstance(pod_template.get("spec"), dict) else None
        if not isinstance(containers, list) or len(containers) != 1 or not isinstance(containers[0], dict):
            raise HarnessError("cleanup rendered CronJob did not have exactly one container")
        args = containers[0].get("args")
        if not isinstance(args, list) or "--cleanup-managed-resources" not in args:
            raise HarnessError("rendered CronJob did not use supported explicit cleanup mode")

    def assert_explicit_cleanup(self, stable_pair: StableNFSPair, sentinel: ResourceReference) -> None:
        self._wait_until_absent("pvc", stable_pair.pvc.name, self.identity.namespace)
        self._wait_until_absent("pv", stable_pair.pv.name)
        self._wait_until_absent("secret", "backup-restic-credentials", self.identity.namespace)
        for kind in ("job", "pod", "pvc", "volumesnapshot", "secret"):
            managed = self.reads.list(
                kind,
                namespace=self.identity.namespace,
                selector=f"{MANAGED_BY}={MANAGED_BY_VALUE},{INSTANCE}={CLUSTER_NAME}",
            )
            if managed:
                raise HarnessError(f"explicit cleanup left managed {kind} resources in its namespace scope")
        managed_pvs = self.reads.list(
            "pv", selector=f"{MANAGED_BY}={MANAGED_BY_VALUE},{INSTANCE}={CLUSTER_NAME}"
        )
        if any(metadata_value(item, "name", "managed PersistentVolume") == stable_pair.pv.name for item in managed_pvs):
            raise HarnessError("explicit cleanup left the managed NFS PersistentVolume")
        assert_unmatched_cleanup_sentinel(
            self.reads.get("secret", self.sentinel_name, self.identity.namespace), sentinel
        )

    def assert_repository_readable_after_cleanup(self, run_id: str, snapshot_id: str) -> None:
        self.tools.kubectl(
            "apply", "-f", "-", input_text=json.dumps(
                {"apiVersion": "v1", "kind": "List", "items": self._post_cleanup_reader_resources()}
            )
        )
        self._wait_for_pvc(self.post_cleanup_pvc_name)
        self._wait_for_ready_pod(self.post_cleanup_pod_name)
        output = self.tools.kubectl(
            "exec",
            self.post_cleanup_pod_name,
            "--namespace",
            self.identity.namespace,
            "--",
            *inspector_snapshot_arguments(self.identity),
        ).stdout
        try:
            snapshots = json.loads(output)
        except json.JSONDecodeError as error:
            raise HarnessError("post-cleanup independent inspector did not return JSON") from error
        if not isinstance(snapshots, list) or not all(isinstance(item, dict) for item in snapshots):
            raise HarnessError("post-cleanup independent inspector did not return a snapshot array")
        snapshot = exact_complete_snapshot(snapshots, self.identity, run_id)
        if snapshot.get("id") != snapshot_id:
            raise HarnessError("post-cleanup independent inspector did not read the exact completed snapshot")

    def _wait_until_absent(self, kind: str, name: str, namespace: str | None = None) -> None:
        while True:
            resources = self.reads.list(kind, namespace=namespace)
            if not any(metadata_value(resource, "name", kind) == name for resource in resources):
                return
            time.sleep(1)

    def _post_cleanup_reader_resources(self) -> list[dict[str, Any]]:
        fixture_labels = {"e2e.restic.io/fixture": "post-cleanup-restic-reader"}
        return [
            {
                "apiVersion": "v1",
                "kind": "PersistentVolume",
                "metadata": {"name": self.post_cleanup_pv_name, "labels": fixture_labels},
                "spec": {
                    "capacity": {"storage": "100Ti"},
                    "volumeMode": "Filesystem",
                    "accessModes": ["ReadWriteMany"],
                    "persistentVolumeReclaimPolicy": "Retain",
                    "storageClassName": "manual",
                    "claimRef": {"namespace": self.identity.namespace, "name": self.post_cleanup_pvc_name},
                    "csi": {
                        "driver": NFS_CSI_DRIVER,
                        "volumeHandle": f"{self.config.profile}-{self.identity.name}-post-cleanup-reader",
                        "volumeAttributes": {"server": NFS_SERVER_DNS, "share": NFS_SHARE},
                    },
                },
            },
            {
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaim",
                "metadata": {"name": self.post_cleanup_pvc_name, "namespace": self.identity.namespace, "labels": fixture_labels},
                "spec": {
                    "accessModes": ["ReadWriteMany"],
                    "storageClassName": "manual",
                    "volumeName": self.post_cleanup_pv_name,
                    "resources": {"requests": {"storage": "100Ti"}},
                },
            },
            {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {"name": self.post_cleanup_pod_name, "namespace": self.identity.namespace, "labels": fixture_labels},
                "spec": {
                    "restartPolicy": "Never",
                    "containers": [
                        {
                            "name": "reader",
                            "image": COMBINED_IMAGE,
                            "imagePullPolicy": "IfNotPresent",
                            "command": ["/bin/sh", "-ec", "sleep 3600"],
                            "env": [{"name": "RESTIC_PASSWORD", "valueFrom": {"secretKeyRef": {"name": INSPECTOR_SECRET, "key": "password"}}}],
                            "volumeMounts": [{"name": "repository", "mountPath": "/repository", "readOnly": True}],
                        }
                    ],
                    "volumes": [{"name": "repository", "persistentVolumeClaim": {"claimName": self.post_cleanup_pvc_name, "readOnly": True}}],
                },
            },
        ]

    def _cleanup_after_success(self) -> None:
        # The test owns the reader and its cluster-scoped PV. Deleting the
        # scenario namespace alone would leave the PV behind.
        self.tools.kubectl("delete", "pod", self.post_cleanup_pod_name, "--namespace", self.identity.namespace, "--ignore-not-found", "--wait=true")
        self.tools.kubectl("delete", "pvc", self.post_cleanup_pvc_name, "--namespace", self.identity.namespace, "--ignore-not-found", "--wait=true")
        self.tools.kubectl("delete", "pv", self.post_cleanup_pv_name, "--ignore-not-found", "--wait=true")
        super()._cleanup_after_success()


def backup_scheduling(config: HarnessConfig, infrastructure: InfrastructureSmoke | None = None) -> None:
    scenario = BackupSchedulingScenario(
        config,
        "backup-scheduling",
        render_environment_name="backup-scheduling",
        payload_mebibytes=192,
        additional_source_pvcs=("backup-scheduling-extra-a", "backup-scheduling-extra-b"),
        infrastructure=infrastructure,
    )

    def exercise() -> None:
        scenario.assert_max_workers(MAX_WORKERS)
        exporter = scenario.ready_exporter()
        first_invocation = scenario.poller.start(CONTROLLER_NAMESPACE, CRONJOB_NAME)
        capacity = WorkerCapacityTracker(
            scenario.reads, scenario.identity.namespace, scenario.source_pvc_names(), MAX_WORKERS
        )
        first_run, first_resources = scenario.wait_for_active_path(
            first_invocation, on_observation=capacity.observe
        )
        first_invocation.wait_for_terminal(on_observation=capacity.observe)
        capacity.assert_refilled_capacity()
        if scenario.ready_exporter() != exporter:
            raise HarnessError("exporter Pod did not survive the invocation that filled all worker slots")
        projected_runs = scenario.assert_all_backup_results_projected()
        if len(set(projected_runs.values())) != len(projected_runs):
            raise HarnessError("one invocation did not give each due PVC its own exact backup run")
        first_pvc = scenario.source_pvc()
        first_snapshot = scenario.assert_projected_snapshot(first_run, first_pvc)
        scenario.assert_consumed_worker_and_temporary_cleanup(first_run, first_resources)
        scenario.assert_all_safely_resolved_work_cleaned()
        first_snapshots = scenario.snapshots()
        if complete_snapshots(first_snapshots, scenario.identity) != [first_snapshot]:
            raise HarnessError("fresh backup did not produce exactly one complete Restic snapshot")
        scenario.assert_next_scan(failed=False)
        scenario.invalid_retention_poll(first_run, exporter)
        scenario.assert_not_due_noop(first_pvc, first_snapshots)
        scenario.assert_validation_marker(first_run)
        scenario.assert_next_scan(failed=True)
        scenario.remove_normal_inspector()
        scenario.request_force_backup()
        scenario.poller.run(CONTROLLER_NAMESPACE, CRONJOB_NAME)
        scenario.assert_force_backup_consumed()
        forced_pvc = scenario.source_pvc()
        forced_run = scenario.annotations(forced_pvc).get(LAST_BACKUP_RUN)
        if not isinstance(forced_run, str) or not forced_run or forced_run == first_run:
            raise HarnessError("forced invocation did not project one distinct backup run")
        forced_snapshot = scenario.assert_projected_snapshot(forced_run, forced_pvc)
        scenario.assert_all_safely_resolved_work_cleaned()
        if BACKUP_PROBLEMS in scenario.annotations(forced_pvc):
            raise HarnessError("a distinct successful backup retained the validation marker")
        scenario.assert_next_scan(failed=False)
        completed = complete_snapshots(scenario.snapshots(), scenario.identity)
        completed_ids = {snapshot.get("id") for snapshot in completed}
        if len(completed) != 2 or {first_snapshot.get("id"), forced_snapshot.get("id")} != completed_ids:
            raise HarnessError("force-backup did not produce exactly one additional complete snapshot")

    scenario.run(exercise)


def interrupted_recovery(config: HarnessConfig, infrastructure: InfrastructureSmoke | None = None) -> None:
    scenario = BackupScenario(
        config,
        "interrupted-recovery",
        payload_mebibytes=512,
        infrastructure=infrastructure,
    )

    def exercise() -> None:
        interrupted = scenario.poller.start(CONTROLLER_NAMESPACE, CRONJOB_NAME)
        run_id, resources = scenario.wait_for_active_path(interrupted)
        interrupted.interrupt()
        replacement = scenario.poller.start(CONTROLLER_NAMESPACE, CRONJOB_NAME)
        scenario.assert_exact_worker_reattached(replacement, run_id, resources)
        replacement.wait_for_terminal()
        projected = scenario.source_pvc()
        if scenario.annotations(projected).get(LAST_BACKUP_RUN) != run_id:
            raise HarnessError("replacement invocation did not project the interrupted exact backup run")
        scenario.assert_projected_snapshot(run_id, projected)
        scenario.assert_consumed_worker_and_temporary_cleanup(run_id, resources)
        scenario.assert_not_due_noop(projected, scenario.snapshots())

    scenario.run(exercise)


def verification_restore(config: HarnessConfig, infrastructure: InfrastructureSmoke | None = None) -> None:
    scenario = BackupScenario(
        config,
        "verification-restore",
        payload_mebibytes=192,
        render_environment_name="verification-restore-normal",
        infrastructure=infrastructure,
    )

    def exercise() -> None:
        annotate = ("annotate", "pvc", scenario.identity.source_pvc, "--namespace", scenario.identity.namespace)
        scenario.tools.kubectl(*annotate, f"{RESTORE_CAPACITY}={VERIFICATION_REQUEST}")
        backup_invocation = scenario.poller.start(CONTROLLER_NAMESPACE, CRONJOB_NAME)
        backup_run, backup_resources = scenario.wait_for_active_path(
            backup_invocation, expect_verification=True
        )
        backup_invocation.wait_for_terminal()
        projected_backup = scenario.source_pvc()
        if scenario.annotations(projected_backup).get(LAST_BACKUP_RUN) != backup_run:
            raise HarnessError("one normal invocation did not project its verification backup result")
        backup_snapshot = scenario.assert_projected_snapshot(backup_run, projected_backup)
        scenario.assert_verification_projected(backup_run, projected_backup, backup_snapshot)
        scenario.assert_consumed_worker_and_temporary_cleanup(backup_run, backup_resources)

        snapshot_id = backup_snapshot.get("id")
        if not isinstance(snapshot_id, str) or not _SNAPSHOT_ID.fullmatch(snapshot_id):
            raise HarnessError("verified backup did not provide a full snapshot ID for explicit restore")
        scenario.recreate_empty_source_for_restore(snapshot_id)
        scenario.deploy_restore_only_render()

        def reject_restore_dispatch(_observation: InvocationObservation) -> None:
            jobs = scenario.reads.list(
                "job", namespace=scenario.identity.namespace, selector=managed_selector(scenario.identity, operation="restore")
            )
            if restore_workers_mounting_target(jobs, scenario.identity):
                raise HarnessError("undersized preflight dispatched a target-mounting Restore Job")

        scenario.tools.kubectl(*annotate, f"{RESTORE_CAPACITY}={VERIFICATION_REQUEST}", f"{ALLOW_NON_EMPTY}=true")
        refused = scenario.poller.start(CONTROLLER_NAMESPACE, CRONJOB_NAME)
        refused.wait_for_terminal(expect_success=False, on_observation=reject_restore_dispatch)
        assert_undersized_refusal(scenario.annotations(scenario.source_pvc()), snapshot_id)

        # The verified payload fits the original 2Gi target. Withdraw unused
        # overwrite permission so the worker must still check for an empty PVC.
        scenario.tools.kubectl(*annotate, f"{RESTORE_CAPACITY}=2Gi", f"{ALLOW_NON_EMPTY}-", "--overwrite")
        restore_invocation = scenario.poller.start(CONTROLLER_NAMESPACE, CRONJOB_NAME)
        restore_worker, restore_pod = restore_invocation.wait_for(
            lambda _invocation: scenario.maybe_restore_worker()
        )
        restore_invocation.wait_for_terminal()
        projected_restore = scenario.source_pvc()
        if scenario.annotations(projected_restore).get(LAST_RESTORE_SNAPSHOT) != snapshot_id:
            raise HarnessError("one restore-only invocation did not project the exact verified snapshot ID")
        if RESTORE_SNAPSHOT in scenario.annotations(projected_restore):
            raise HarnessError("one restore-only invocation did not clear the exact restore override")
        if RESTORE_CAPACITY_PROBLEM in scenario.annotations(projected_restore):
            raise HarnessError("successful explicit restore did not clear the target capacity problem")
        scenario.assert_consumed_restore_worker(restore_worker, restore_pod)
        scenario.assert_restored_tree()

    scenario.run(exercise)


def cleanup_isolation(config: HarnessConfig, infrastructure: InfrastructureSmoke | None = None) -> None:
    scenario = CleanupIsolationScenario(config, infrastructure)

    def exercise() -> None:
        # The invalid sibling remains enabled throughout the first backup.  The
        # finite orchestrator invocation must report failure, while the valid
        # PVC independently reaches its durable public milestone.
        failing_invocation = scenario.poller.start(CONTROLLER_NAMESPACE, CRONJOB_NAME)
        run_id, observed_path = scenario.wait_for_active_path(failing_invocation)
        observed_pair = scenario.observed_stable_nfs_pair()
        failing_invocation.wait_for_terminal(expect_success=False)
        projected = scenario.source_pvc()
        if scenario.annotations(projected).get(LAST_BACKUP_RUN) != run_id:
            raise HarnessError("expected-failing invocation did not drain the independent valid PVC")
        snapshot = scenario.assert_projected_snapshot(run_id, projected)
        scenario.assert_consumed_worker_and_temporary_cleanup(run_id, observed_path)
        snapshot_id = snapshot.get("id")
        if not isinstance(snapshot_id, str) or not _SNAPSHOT_ID.fullmatch(snapshot_id):
            raise HarnessError("valid PVC backup did not produce a full completed snapshot ID")

        # Simulate upgrading an existing pair. The next poll must restore
        # the label while retaining both original UIDs.
        scenario.remove_normal_inspector()
        scenario.disable_invalid_pvc()
        scenario.remove_pv_namespace_label(observed_pair)
        scenario.poller.run(CONTROLLER_NAMESPACE, CRONJOB_NAME)
        assert_reused_stable_nfs_pair(observed_pair, scenario.observed_stable_nfs_pair())

        sentinel = scenario.create_unmatched_sentinel()
        scenario.assert_no_active_mount_of_managed_nfs()
        scenario.deploy_cleanup_mode()
        # Cleanup can also be the first invocation after an upgrade.
        scenario.remove_pv_namespace_label(observed_pair)
        scenario.poller.run(CONTROLLER_NAMESPACE, CRONJOB_NAME)
        scenario.assert_explicit_cleanup(observed_pair, sentinel)
        # The reader uses an independent static fixture PV/PVC after the
        # product-owned pair is gone; it never repairs or recreates the pair.
        scenario.assert_repository_readable_after_cleanup(run_id, snapshot_id)

    scenario.run(exercise)


_DISPATCH: dict[str, Callable[[HarnessConfig, InfrastructureSmoke | None], None]] = {
    "backup-scheduling": backup_scheduling,
    "interrupted-recovery": interrupted_recovery,
    "verification-restore": verification_restore,
    "cleanup-isolation": cleanup_isolation,
}


def run_scenario(
    name: str, config: HarnessConfig, infrastructure: InfrastructureSmoke | None = None
) -> None:
    validate_scenario(name)
    _DISPATCH[name](config, infrastructure)


def run_complete_suite(config: HarnessConfig) -> None:
    """Run one smoke-asserted clean profile through all isolated scenarios."""

    infrastructure = InfrastructureSmoke(config)
    diagnostics = Diagnostics(infrastructure.reads)

    def run_all() -> None:
        infrastructure.prepare_for_complete_suite()
        for scenario_name in (
            "backup-scheduling",
            "interrupted-recovery",
            "verification-restore",
            "cleanup-isolation",
        ):
            run_scenario(scenario_name, config, infrastructure)

    run_with_cleanup(
        run_all,
        infrastructure.cleanup_after_scenario_success,
        lambda error: diagnostics.preserve(error, "e2e-infra"),
    )


def run_infrastructure_smoke(config: HarnessConfig) -> None:
    InfrastructureSmoke(config).run()
