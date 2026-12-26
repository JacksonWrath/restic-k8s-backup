"""Dedicated-profile infrastructure smoke, kept independent from product scenarios."""

from __future__ import annotations

import json
import re
import sys
import time
from pathlib import Path
from typing import Any

from .commands import CommandRunner, Tools
from .config import HarnessConfig
from .diagnostics import Diagnostics
from .errors import HarnessError
from .kubernetes import KubeReads
from .lifecycle import CleanupPlan, CleanProfile, retry_startup_once, run_with_cleanup


INFRA_NAMESPACE = "e2e-infra"
NFS_SERVER_NAME = "e2e-nfs-server"
NFS_SERVER_DNS = f"{NFS_SERVER_NAME}.{INFRA_NAMESPACE}.svc.cluster.local"
NFS_SHARE = "/"
NFS_CSI_DRIVER = "nfs.csi.k8s.io"
NFS_CSI_RELEASE = "v4.13.2"
NFS_CSI_MANIFESTS = (
    "https://raw.githubusercontent.com/kubernetes-csi/csi-driver-nfs/"
    "v4.13.2/deploy/v4.13.2/rbac-csi-nfs.yaml",
    "https://raw.githubusercontent.com/kubernetes-csi/csi-driver-nfs/"
    "v4.13.2/deploy/v4.13.2/csi-nfs-driverinfo.yaml",
    "https://raw.githubusercontent.com/kubernetes-csi/csi-driver-nfs/"
    "v4.13.2/deploy/v4.13.2/csi-nfs-controller.yaml",
    "https://raw.githubusercontent.com/kubernetes-csi/csi-driver-nfs/"
    "v4.13.2/deploy/v4.13.2/csi-nfs-node.yaml",
)
NFS_SERVER_IMAGE = (
    "docker.io/sharedvolume/nfs-server@"
    "sha256:299f82e2b7c0fd135d5deb5c09f111482400118c008cfd500d25a506b7455684"
)
NFS_SERVER_IMAGE_DIGEST = "sha256:299f82e2b7c0fd135d5deb5c09f111482400118c008cfd500d25a506b7455684"
COMBINED_IMAGE = "homelab/backup-orchestrator:local"
EXPORTER_IMAGE = "homelab/backup-metrics-exporter:local"
BUILD_TARGETS = {"backup-orchestrator": COMBINED_IMAGE, "metrics-exporter": EXPORTER_IMAGE}
SOURCE_PVC = "e2e-infra-source"
SOURCE_POD = "e2e-infra-source-writer"
SOURCE_SNAPSHOT = "e2e-infra-source-snapshot"
SOURCE_CLONE = "e2e-infra-source-clone"
REPOSITORY_PV = "e2e-infra-repository-pv"
REPOSITORY_PVC = "e2e-infra-repository-pvc"
WRITER_POD = "e2e-infra-repository-writer"
READER_POD = "e2e-infra-repository-reader"
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")


class InfrastructureSmoke:
    def __init__(self, config: HarnessConfig) -> None:
        self.config = config
        self.runner = CommandRunner()
        self.tools = Tools(self.runner, config.profile)
        self.reads = KubeReads(self.tools)
        self.profile = CleanProfile(self.tools)
        self.cleanup = CleanupPlan()
        self.cleanup.register("dedicated minikube profile", self.profile.delete_after_success)
        self.repository_root = Path(__file__).resolve().parents[4]
        self.environment = self.repository_root / "jsonnet" / "environments" / "minikube"

    def run(self) -> None:
        diagnostics = Diagnostics(self.reads)
        run_with_cleanup(
            self._run,
            self.cleanup.run,
            lambda error: diagnostics.preserve(error, INFRA_NAMESPACE),
        )

    def prepare_for_scenario(self) -> None:
        """Establish the E1-proven shared fixture for one focused scenario.

        Scenario code deliberately reuses the pinned driver, NFS server, image
        build/load, and rendered-endpoint checks.  Repository persistence is
        the E1 smoke assertion, rather than a prerequisite each product
        scenario has to reimplement.
        """

        self._build_images_once()
        retry_startup_once(self._prepare_profile_before_assertions)
        self._assert_render_uses_test_nfs_fixture()
        self._assert_csi_snapshot_and_clone_support()
        self._assert_loaded_image_digest()

    def prepare_for_complete_suite(self) -> None:
        """Prepare one profile and complete smoke assertions before all scenarios."""

        self._build_images_once()
        retry_startup_once(self._prepare_profile_before_assertions)
        self._assert_render_uses_test_nfs_fixture()
        self._assert_csi_snapshot_and_clone_support()
        self._assert_loaded_image_digest()
        self._assert_repository_persistence()

    def cleanup_after_scenario_success(self) -> None:
        self.cleanup.run()

    def _run(self) -> None:
        self._build_images_once()
        retry_startup_once(self._prepare_profile_before_assertions)
        self._assert_render_uses_test_nfs_fixture()
        self._assert_csi_snapshot_and_clone_support()
        self._assert_loaded_image_digest()
        self._assert_repository_persistence()

    def _build_images_once(self) -> None:
        for target, image in BUILD_TARGETS.items():
            self._progress(f"building {image}")
            self.runner.run(
                ("docker", "build", "--provenance=false", "--target", target, "--tag", image, "."),
                cwd=self.repository_root,
            )

    def _prepare_profile_before_assertions(self) -> None:
        self._progress(f"recreating dedicated minikube profile {self.config.profile}")
        self.profile.recreate()
        self.tools.minikube("addons", "enable", "volumesnapshots")
        self.tools.minikube("addons", "enable", "csi-hostpath-driver")
        self._progress(f"installing pinned NFS CSI driver {NFS_CSI_RELEASE}")
        for manifest in NFS_CSI_MANIFESTS:
            self.tools.kubectl("apply", "-f", manifest)
        self.tools.kubectl(
            "apply",
            "-f",
            str(self.environment / "csi-hostpath-snapshotclass.yaml"),
        )
        self._apply(self._nfs_server_resources())
        self.cleanup.register("NFS server fixture namespace", self._cleanup_nfs_fixture_namespace)
        for image in BUILD_TARGETS.values():
            self._progress(f"loading {image} into the dedicated profile")
            self.tools.minikube("image", "load", "--overwrite=true", image)

    def _assert_render_uses_test_nfs_fixture(self) -> None:
        self._progress("checking the minikube render uses the stable NFS CSI endpoint")
        manifest = self.tools.render(self.environment, self.config.image_tag)
        for value in (
            f"--nfs-server={NFS_SERVER_DNS}",
            f"--nfs-path={NFS_SHARE}",
            f"--nfs-csi-driver={NFS_CSI_DRIVER}",
        ):
            if value not in manifest:
                raise HarnessError(f"minikube render did not contain required argument {value}")

    def _assert_csi_snapshot_and_clone_support(self) -> None:
        self._progress("proving source PVC CSI snapshot and clone support")
        self._wait_for_named("csidriver", NFS_CSI_DRIVER)
        self._wait_for_deployment("kube-system", "csi-nfs-controller")
        self._wait_for_daemonset("kube-system", "csi-nfs-node")
        self._wait_for_one_labelled_pod("e2e.restic.io/fixture=nfs-server")
        self._apply(self._source_resources())
        self.cleanup.register("source CSI snapshot fixtures", self._cleanup_source_resources)
        self._wait_for_pvc(SOURCE_PVC)
        self._wait_for_pod(SOURCE_POD, INFRA_NAMESPACE)
        self.tools.kubectl(
            "exec",
            SOURCE_POD,
            "--namespace",
            INFRA_NAMESPACE,
            "--",
            "/bin/sh",
            "-ec",
            "mkdir -p /source/nested-empty && printf source > /source/nested-empty/marker",
        )
        self._apply(self._snapshot_resource())
        self._wait_for_snapshot(SOURCE_SNAPSHOT)
        self._apply(self._clone_resource())
        self._wait_for_pvc(SOURCE_CLONE)

    def _assert_loaded_image_digest(self) -> None:
        self._progress("checking a live smoke Pod imageID against the loaded image digest")
        loaded = self.tools.minikube(
            "ssh",
            "--",
            "sudo",
            "crictl",
            "inspecti",
            "-o",
            "go-template",
            "--template",
            "{{.status.id}}",
            COMBINED_IMAGE,
        ).stdout.strip()
        loaded_digest = self._exact_digest(loaded, "loaded combined image")
        self._apply(self._smoke_pod_resource())
        self.cleanup.register("image digest smoke client", self._cleanup_image_smoke_client)
        smoke = self._wait_for_pod("e2e-infra-image-smoke", INFRA_NAMESPACE)
        statuses = smoke.get("status", {}).get("containerStatuses")
        if not isinstance(statuses, list) or len(statuses) != 1 or not isinstance(statuses[0], dict):
            raise HarnessError("live smoke Pod did not report exactly one container status")
        image_id = statuses[0].get("imageID")
        if not isinstance(image_id, str):
            raise HarnessError("live smoke Pod did not report a container imageID")
        if self._exact_digest(image_id, "live smoke Pod imageID") != loaded_digest:
            raise HarnessError(
                f"live smoke Pod imageID {image_id!r} did not match loaded digest {loaded_digest}"
            )

    def _assert_repository_persistence(self) -> None:
        self._progress("proving the exact static 100Ti RWX Retain NFS repository mount")
        self._apply(self._repository_resources())
        self.cleanup.register("repository mount objects", self._cleanup_repository_mount_objects)
        self._wait_for_pvc(REPOSITORY_PVC)
        self._apply(self._repository_client(WRITER_POD, read_only=False))
        self.cleanup.register("repository writer client", self._cleanup_repository_writer)
        self._wait_for_pod(WRITER_POD, INFRA_NAMESPACE)
        self.tools.kubectl(
            "exec",
            WRITER_POD,
            "--namespace",
            INFRA_NAMESPACE,
            "--",
            "/bin/sh",
            "-ec",
            "mkdir -p /repository/sentinel/nested /repository/sentinel/empty-directory; "
            "printf persistent-sentinel > /repository/sentinel/nested/file",
        )
        self._cleanup_repository_writer()
        self._cleanup_repository_mount_objects()
        self._progress("recreating the same static mount shape to prove retained repository data")
        self._apply(self._repository_resources())
        self._wait_for_pvc(REPOSITORY_PVC)
        # Keep the completed smoke Pod as evidence without pinning a shared
        # read-only NFS directory cache across the scenarios' repository writes.
        reader = self._repository_client(READER_POD, read_only=True)
        reader[0]["spec"]["containers"][0]["command"] = [
            "/bin/sh",
            "-ec",
            "test -f /repository/sentinel/nested/file; "
            "test -d /repository/sentinel/empty-directory; "
            "test \"$(cat /repository/sentinel/nested/file)\" = persistent-sentinel; "
            "if printf refused > /repository/sentinel/write-must-fail; then "
            "echo 'read-only remount unexpectedly allowed a repository write' > /dev/termination-log; "
            "exit 1; fi",
        ]
        self._apply(reader)
        self.cleanup.register("repository read-only client", self._cleanup_repository_reader)
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            pod = self.reads.get("pod", READER_POD, INFRA_NAMESPACE)
            phase = pod.get("status", {}).get("phase")
            if phase == "Succeeded":
                return
            if phase == "Failed":
                raise HarnessError(f"repository persistence or read-only check failed in {INFRA_NAMESPACE}/{READER_POD}")
            time.sleep(1)
        raise HarnessError(f"timed out waiting for repository checks in {INFRA_NAMESPACE}/{READER_POD}")

    def _apply(self, resources: list[dict[str, Any]]) -> None:
        self.tools.kubectl(
            "apply",
            "-f",
            "-",
            input_text=json.dumps({"apiVersion": "v1", "kind": "List", "items": resources}),
        )

    def _wait_for_named(self, kind: str, name: str, namespace: str | None = None) -> dict[str, Any]:
        while True:
            items = self.reads.list(kind, namespace=namespace)
            matches = [item for item in items if self._name(item) == name]
            if len(matches) == 1:
                return matches[0]
            if len(matches) > 1:
                raise HarnessError(f"expected one {kind}/{name}, found {len(matches)}")
            time.sleep(1)

    def _wait_for_deployment(self, namespace: str, name: str) -> None:
        while True:
            deployment = self._wait_for_named("deployment", name, namespace)
            status = deployment.get("status")
            if isinstance(status, dict) and status.get("availableReplicas", 0) >= 1:
                return
            time.sleep(1)

    def _wait_for_daemonset(self, namespace: str, name: str) -> None:
        while True:
            daemonset = self._wait_for_named("daemonset", name, namespace)
            status = daemonset.get("status")
            if isinstance(status, dict):
                desired = status.get("desiredNumberScheduled", 0)
                ready = status.get("numberReady", 0)
                if isinstance(desired, int) and desired > 0 and ready == desired:
                    return
            time.sleep(1)

    def _wait_for_pod(self, name: str, namespace: str) -> dict[str, Any]:
        while True:
            pod = self._wait_for_named("pod", name, namespace)
            ready = self._ready_pod(pod, namespace, name)
            if ready:
                return pod
            time.sleep(1)

    def _wait_for_one_labelled_pod(self, selector: str) -> dict[str, Any]:
        while True:
            pods = self.reads.list("pod", namespace=INFRA_NAMESPACE, selector=selector)
            if len(pods) > 1:
                raise HarnessError(f"expected one Pod selected by {selector}, found {len(pods)}")
            if len(pods) == 1:
                pod = pods[0]
                name = self._name(pod) or "unnamed"
                if self._ready_pod(pod, INFRA_NAMESPACE, name):
                    return pod
            time.sleep(1)

    @staticmethod
    def _ready_pod(pod: dict[str, Any], namespace: str, name: str) -> bool:
        status = pod.get("status")
        if not isinstance(status, dict):
            return False
        phase = status.get("phase")
        if phase == "Failed":
            raise HarnessError(f"Pod {namespace}/{name} failed")
        conditions = status.get("conditions")
        return isinstance(conditions, list) and any(
            isinstance(condition, dict)
            and condition.get("type") == "Ready"
            and condition.get("status") == "True"
            for condition in conditions
        )

    def _wait_for_pvc(self, name: str) -> None:
        while True:
            pvc = self._wait_for_named("pvc", name, INFRA_NAMESPACE)
            status = pvc.get("status")
            if isinstance(status, dict) and status.get("phase") == "Bound":
                return
            time.sleep(1)

    def _wait_for_snapshot(self, name: str) -> None:
        while True:
            snapshot = self._wait_for_named("volumesnapshot", name, INFRA_NAMESPACE)
            status = snapshot.get("status")
            if isinstance(status, dict) and status.get("readyToUse") is True:
                return
            time.sleep(1)

    def _cleanup_repository_reader(self) -> None:
        self._delete_and_wait("pod", READER_POD, INFRA_NAMESPACE)

    def _cleanup_repository_writer(self) -> None:
        self._delete_and_wait("pod", WRITER_POD, INFRA_NAMESPACE)

    def _cleanup_repository_mount_objects(self) -> None:
        self._delete_and_wait("pvc", REPOSITORY_PVC, INFRA_NAMESPACE)
        self._delete_and_wait("pv", REPOSITORY_PV)

    def _cleanup_image_smoke_client(self) -> None:
        self._delete_and_wait("pod", "e2e-infra-image-smoke", INFRA_NAMESPACE)

    def _cleanup_source_resources(self) -> None:
        self._delete_and_wait("pod", SOURCE_POD, INFRA_NAMESPACE)
        self._delete_and_wait("pvc", SOURCE_CLONE, INFRA_NAMESPACE)
        self._delete_and_wait("volumesnapshot", SOURCE_SNAPSHOT, INFRA_NAMESPACE)
        self._delete_and_wait("pvc", SOURCE_PVC, INFRA_NAMESPACE)

    def _cleanup_nfs_fixture_namespace(self) -> None:
        self._delete_and_wait("namespace", INFRA_NAMESPACE)

    def _delete_and_wait(self, kind: str, name: str, namespace: str | None = None) -> None:
        arguments = ["delete", kind, name]
        if namespace is not None:
            arguments.extend(("--namespace", namespace))
        arguments.extend(("--ignore-not-found", "--wait=true"))
        self.tools.kubectl(*arguments)
        self._wait_until_absent(kind, name, namespace)

    def _wait_until_absent(self, kind: str, name: str, namespace: str | None = None) -> None:
        while True:
            items = self.reads.list(kind, namespace=namespace)
            if not any(self._name(item) == name for item in items):
                return
            time.sleep(1)

    @staticmethod
    def _name(resource: dict[str, Any]) -> str | None:
        metadata = resource.get("metadata")
        return metadata.get("name") if isinstance(metadata, dict) else None

    @staticmethod
    def _exact_digest(value: str, description: str) -> str:
        matches = _DIGEST.findall(value)
        if len(matches) != 1:
            raise HarnessError(f"{description} did not contain exactly one sha256 digest: {value!r}")
        return matches[0]

    @staticmethod
    def _progress(message: str) -> None:
        print(f"e2e infra: {message}", flush=True)

    def _nfs_server_resources(self) -> list[dict[str, Any]]:
        backing_directory = f"/var/lib/restic-e2e/{self.config.profile}/nfs-export"
        fixture_labels = {"e2e.restic.io/fixture": "nfs-server"}
        return [
            {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": INFRA_NAMESPACE}},
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": NFS_SERVER_NAME, "namespace": INFRA_NAMESPACE, "labels": fixture_labels},
                "spec": {
                    "replicas": 1,
                    "selector": {"matchLabels": fixture_labels},
                    "template": {
                        "metadata": {"labels": fixture_labels},
                        "spec": {
                            "containers": [
                                {
                                    "name": "nfs-server",
                                    "image": NFS_SERVER_IMAGE,
                                    "imagePullPolicy": "IfNotPresent",
                                    "env": [
                                        {"name": "SHARED_DIRECTORY", "value": "/nfs"},
                                        {"name": "PERMITTED", "value": "*"},
                                        {"name": "SYNC", "value": "true"},
                                    ],
                                    "ports": [{"name": "nfs", "containerPort": 2049}],
                                    "securityContext": {"privileged": True},
                                    "readinessProbe": {
                                        "exec": {"command": ["/bin/sh", "-ec", "pgrep rpc.mountd >/dev/null"]},
                                        "periodSeconds": 2,
                                    },
                                    "volumeMounts": [{"name": "nfs-export", "mountPath": "/nfs"}],
                                }
                            ],
                            "volumes": [
                                {
                                    "name": "nfs-export",
                                    "hostPath": {"path": backing_directory, "type": "DirectoryOrCreate"},
                                }
                            ],
                        },
                    },
                },
            },
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {"name": NFS_SERVER_NAME, "namespace": INFRA_NAMESPACE, "labels": fixture_labels},
                "spec": {
                    "selector": fixture_labels,
                    "ports": [{"name": "nfs", "port": 2049, "targetPort": 2049}],
                },
            },
        ]

    def _source_resources(self) -> list[dict[str, Any]]:
        return [
            {
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaim",
                "metadata": {"name": SOURCE_PVC, "namespace": INFRA_NAMESPACE},
                "spec": {
                    "accessModes": ["ReadWriteOnce"],
                    "storageClassName": "csi-hostpath-sc",
                    "resources": {"requests": {"storage": "1Gi"}},
                },
            },
            self._pod_with_pvc(SOURCE_POD, SOURCE_PVC, read_only=False, mount_path="/source"),
        ]

    def _snapshot_resource(self) -> list[dict[str, Any]]:
        return [
            {
                "apiVersion": "snapshot.storage.k8s.io/v1",
                "kind": "VolumeSnapshot",
                "metadata": {"name": SOURCE_SNAPSHOT, "namespace": INFRA_NAMESPACE},
                "spec": {
                    "volumeSnapshotClassName": "csi-hostpath-snapclass",
                    "source": {"persistentVolumeClaimName": SOURCE_PVC},
                },
            }
        ]

    def _clone_resource(self) -> list[dict[str, Any]]:
        return [
            {
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaim",
                "metadata": {"name": SOURCE_CLONE, "namespace": INFRA_NAMESPACE},
                "spec": {
                    "accessModes": ["ReadWriteOnce"],
                    "storageClassName": "csi-hostpath-sc",
                    "resources": {"requests": {"storage": "1Gi"}},
                    "dataSource": {
                        "apiGroup": "snapshot.storage.k8s.io",
                        "kind": "VolumeSnapshot",
                        "name": SOURCE_SNAPSHOT,
                    },
                },
            }
        ]

    def _smoke_pod_resource(self) -> list[dict[str, Any]]:
        return [self._pod("e2e-infra-image-smoke", [])]

    def _repository_resources(self) -> list[dict[str, Any]]:
        volume_handle = f"{self.config.profile}-e2e-infra-repository"
        return [
            {
                "apiVersion": "v1",
                "kind": "PersistentVolume",
                "metadata": {"name": REPOSITORY_PV, "labels": {"e2e.restic.io/fixture": "repository-storage"}},
                "spec": {
                    "capacity": {"storage": "100Ti"},
                    "volumeMode": "Filesystem",
                    "accessModes": ["ReadWriteMany"],
                    "persistentVolumeReclaimPolicy": "Retain",
                    "storageClassName": "manual",
                    "claimRef": {"namespace": INFRA_NAMESPACE, "name": REPOSITORY_PVC},
                    "csi": {
                        "driver": NFS_CSI_DRIVER,
                        "volumeHandle": volume_handle,
                        "volumeAttributes": {"server": NFS_SERVER_DNS, "share": NFS_SHARE},
                    },
                },
            },
            {
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaim",
                "metadata": {"name": REPOSITORY_PVC, "namespace": INFRA_NAMESPACE, "labels": {"e2e.restic.io/fixture": "repository-storage"}},
                "spec": {
                    "accessModes": ["ReadWriteMany"],
                    "storageClassName": "manual",
                    "volumeName": REPOSITORY_PV,
                    "resources": {"requests": {"storage": "100Ti"}},
                },
            },
        ]

    def _repository_client(self, name: str, *, read_only: bool) -> list[dict[str, Any]]:
        return [self._pod_with_pvc(name, REPOSITORY_PVC, read_only=read_only, mount_path="/repository")]

    @staticmethod
    def _pod_with_pvc(name: str, claim_name: str, *, read_only: bool, mount_path: str) -> dict[str, Any]:
        return InfrastructureSmoke._pod(
            name,
            [
                {
                    "name": "data",
                    "persistentVolumeClaim": {"claimName": claim_name, "readOnly": read_only},
                    "mountPath": mount_path,
                    "readOnly": read_only,
                }
            ],
        )

    @staticmethod
    def _pod(name: str, mounts: list[dict[str, Any]]) -> dict[str, Any]:
        volumes = []
        volume_mounts = []
        for mount in mounts:
            volume_name = mount["name"]
            volumes.append({"name": volume_name, "persistentVolumeClaim": mount["persistentVolumeClaim"]})
            volume_mounts.append(
                {"name": volume_name, "mountPath": mount["mountPath"], "readOnly": mount["readOnly"]}
            )
        return {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": name, "namespace": INFRA_NAMESPACE, "labels": {"e2e.restic.io/fixture": "smoke-client"}},
            "spec": {
                "restartPolicy": "Never",
                "containers": [
                    {
                        "name": "smoke",
                        "image": COMBINED_IMAGE,
                        "imagePullPolicy": "IfNotPresent",
                        "command": ["/bin/sh", "-ec", "sleep 3600"],
                        "volumeMounts": volume_mounts,
                    }
                ],
                "volumes": volumes,
            },
        }


def run_infrastructure_smoke(config: HarnessConfig) -> None:
    InfrastructureSmoke(config).run()
