from __future__ import annotations

import unittest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from e2e_next.infrastructure import (
    INFRA_NAMESPACE,
    NFS_CSI_DRIVER,
    NFS_CSI_MANIFESTS,
    NFS_CSI_RELEASE,
    NFS_SERVER_IMAGE,
    NFS_SERVER_IMAGE_DIGEST,
    REPOSITORY_PV,
    REPOSITORY_PVC,
    InfrastructureSmoke,
)


class InfrastructureFixtureTests(unittest.TestCase):
    def test_pinned_nfs_fixture_identity(self) -> None:
        self.assertEqual("v4.13.2", NFS_CSI_RELEASE)
        self.assertEqual(4, len(NFS_CSI_MANIFESTS))
        self.assertTrue(all("/v4.13.2/" in manifest for manifest in NFS_CSI_MANIFESTS))
        self.assertIn("nfs-server@" + NFS_SERVER_IMAGE_DIGEST, NFS_SERVER_IMAGE)
        self.assertEqual("nfs.csi.k8s.io", NFS_CSI_DRIVER)

    def test_repository_cleanup_deletes_clients_before_mount_objects(self) -> None:
        calls: list[tuple[str, ...]] = []
        waits: list[tuple[str, str, str | None]] = []

        class RecordingTools:
            def kubectl(self, *args: str) -> None:
                calls.append(args)

        smoke = object.__new__(InfrastructureSmoke)
        smoke.tools = RecordingTools()
        smoke._wait_until_absent = lambda kind, name, namespace=None: waits.append(
            (kind, name, namespace)
        )

        smoke._cleanup_repository_reader()
        smoke._cleanup_repository_mount_objects()

        self.assertEqual(
            [
                (
                    "delete", "pod", "e2e-infra-repository-reader", "--namespace", INFRA_NAMESPACE,
                    "--ignore-not-found", "--wait=true",
                ),
                (
                    "delete", "pvc", REPOSITORY_PVC, "--namespace", INFRA_NAMESPACE,
                    "--ignore-not-found", "--wait=true",
                ),
                ("delete", "pv", REPOSITORY_PV, "--ignore-not-found", "--wait=true"),
            ],
            calls,
        )
        self.assertEqual(
            [
                ("pod", "e2e-infra-repository-reader", INFRA_NAMESPACE),
                ("pvc", REPOSITORY_PVC, INFRA_NAMESPACE),
                ("pv", REPOSITORY_PV, None),
            ],
            waits,
        )


if __name__ == "__main__":
    unittest.main()
