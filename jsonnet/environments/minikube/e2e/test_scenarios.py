from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from e2e.errors import HarnessError
from e2e.kubernetes import exactly_one
from e2e.scenarios import (
    ALLOW_NON_EMPTY,
    BACKUP_COMPLETE,
    LAST_RESTORE_SNAPSHOT,
    LAST_RESTORE_COMPLETED_AT,
    RESTORE_CAPACITY_PROBLEM,
    RESTORE_SNAPSHOT,
    BackupSchedulingScenario,
    RUN_ID,
    ResourceReference,
    ScenarioIdentity,
    StableNFSPair,
    assert_observed_resources_absent,
    assert_reused_stable_nfs_pair,
    assert_restore_worker_relationship,
    assert_same_active_run,
    assert_snapshot_clone_relationship,
    assert_unmatched_cleanup_sentinel,
    assert_undersized_refusal,
    assert_verification_capacity,
    assert_verified_snapshot,
    assert_cronjob_invocation_contract,
    assert_cronjob_max_workers,
    canonical_snapshot_time,
    exact_complete_snapshot,
    exporter_scan,
    inspector_snapshot_arguments,
    managed_selector,
    optional_labels,
    restore_workers_mounting_target,
    snapshot_ids,
    stable_nfs_pair,
    WorkerCapacityTracker,
)


class ScenarioFactsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.identity = ScenarioIdentity.create("backup-scheduling")
        self.run_id = "0123456789abcdef"

    def test_isolated_identity_and_public_selector(self) -> None:
        self.assertEqual("e2e-backup-scheduling", self.identity.namespace)
        self.assertEqual("backup-scheduling-source", self.identity.source_pvc)
        self.assertEqual(
            "minikube/e2e-backup-scheduling/backup-scheduling-source",
            self.identity.repository,
        )
        selector = managed_selector(self.identity, self.run_id)
        self.assertIn("backup.restic.io/managed-by=restic-k8s-backup", selector)
        self.assertIn("backup.restic.io/run-id=0123456789abcdef", selector)

    def test_snapshot_time_is_canonical_utc_without_losing_nanoseconds(self) -> None:
        self.assertEqual(
            "2026-08-05T12:34:56.123456789Z",
            canonical_snapshot_time("2026-08-05T05:34:56.123456789-07:00"),
        )
        self.assertEqual("2026-08-05T12:34:56Z", canonical_snapshot_time("2026-08-05T12:34:56.000Z"))

    def test_exact_complete_snapshot_refuses_ambiguity(self) -> None:
        tags = [
            "cluster:minikube",
            "namespace:e2e-backup-scheduling",
            "pvc:backup-scheduling-source",
            "run:" + self.run_id,
            BACKUP_COMPLETE,
        ]
        snapshot = {"id": "a" * 64, "time": "2026-08-05T12:34:56.1Z", "tags": tags}
        self.assertIs(snapshot, exact_complete_snapshot([snapshot], self.identity, self.run_id))
        with self.assertRaisesRegex(HarnessError, "exactly one"):
            exact_complete_snapshot([snapshot, dict(snapshot, id="b" * 64)], self.identity, self.run_id)

    def test_verified_snapshot_requires_the_final_tag(self) -> None:
        snapshot = {
            "id": "a" * 64,
            "time": "2026-08-05T12:34:56.1Z",
            "tags": [
                "cluster:minikube",
                "namespace:e2e-backup-scheduling",
                "pvc:backup-scheduling-source",
                "run:" + self.run_id,
                BACKUP_COMPLETE,
            ],
        }
        with self.assertRaisesRegex(HarnessError, "verified"):
            assert_verified_snapshot(snapshot, self.identity, self.run_id)
        snapshot["tags"].append("verified")
        assert_verified_snapshot(snapshot, self.identity, self.run_id)

    def test_independent_inspector_disables_repository_locking(self) -> None:
        self.assertEqual(
            (
                "restic",
                "-r",
                "/repository/minikube/e2e-backup-scheduling/backup-scheduling-source",
                "snapshots",
                "--json",
                "--no-lock",
            ),
            inspector_snapshot_arguments(self.identity),
        )

    def test_snapshot_clone_and_read_only_worker_relationships(self) -> None:
        snapshot = {
            "metadata": {"name": "snapshot-observed"},
            "status": {"readyToUse": True},
            "spec": {"source": {"persistentVolumeClaimName": self.identity.source_pvc}},
        }
        clone = {
            "metadata": {"name": "clone-observed"},
            "spec": {"dataSource": {"apiGroup": "snapshot.storage.k8s.io", "kind": "VolumeSnapshot", "name": "snapshot-observed"}},
        }
        worker = {
            "spec": {
                "template": {
                    "spec": {
                        "volumes": [{"name": "clone", "persistentVolumeClaim": {"claimName": "clone-observed", "readOnly": True}}],
                        "containers": [{"volumeMounts": [{"name": "clone", "readOnly": True}]}],
                    }
                }
            }
        }
        assert_snapshot_clone_relationship(snapshot, clone, worker, self.identity.source_pvc)

    def test_same_active_run_requires_the_original_job_uid(self) -> None:
        job = {"metadata": {"uid": "worker-uid", "labels": {RUN_ID: self.run_id}}}
        self.assertIs(job, assert_same_active_run([job], self.run_id, "worker-uid"))
        with self.assertRaisesRegex(HarnessError, "replaced"):
            assert_same_active_run([job], self.run_id, "another-uid")

    def test_observed_resource_absence_rejects_a_survivor_or_replacement(self) -> None:
        observed = ResourceReference(name="backup-observed", uid="original-uid")
        assert_observed_resources_absent([], (observed,), "exact consumed backup Job")
        with self.assertRaisesRegex(HarnessError, "backup-observed"):
            assert_observed_resources_absent(
                [{"metadata": {"name": "backup-observed", "uid": "replacement-uid"}}],
                (observed,),
                "exact consumed backup Job",
            )

    def test_stable_nfs_pair_requires_exact_binding_and_reuse_by_uid(self) -> None:
        pv = {
            "metadata": {
                "name": self.identity.nfs_pv_name,
                "uid": "pv-uid",
                "labels": {
                    "backup.restic.io/managed-by": "restic-k8s-backup",
                    "backup.restic.io/instance": "minikube",
                    "backup.restic.io/namespace": self.identity.namespace,
                },
            },
            "spec": {"claimRef": {"namespace": self.identity.namespace, "name": "backup-nfs-pvc"}},
        }
        pvc = {
            "metadata": {
                "name": "backup-nfs-pvc",
                "uid": "pvc-uid",
                "labels": {
                    "backup.restic.io/managed-by": "restic-k8s-backup",
                    "backup.restic.io/instance": "minikube",
                },
            },
            "spec": {"volumeName": self.identity.nfs_pv_name},
        }
        observed = stable_nfs_pair(pv, pvc, self.identity)
        self.assertEqual(StableNFSPair(ResourceReference(self.identity.nfs_pv_name, "pv-uid"), ResourceReference("backup-nfs-pvc", "pvc-uid")), observed)
        assert_reused_stable_nfs_pair(observed, stable_nfs_pair(pv, pvc, self.identity))
        with self.assertRaisesRegex(HarnessError, "replaced"):
            assert_reused_stable_nfs_pair(
                observed,
                StableNFSPair(ResourceReference(self.identity.nfs_pv_name, "new-pv"), observed.pvc),
            )
        del pv["metadata"]["labels"]["backup.restic.io/namespace"]
        with self.assertRaisesRegex(HarnessError, "namespace label"):
            stable_nfs_pair(pv, pvc, self.identity)
        pv["metadata"]["labels"]["backup.restic.io/namespace"] = self.identity.namespace
        pvc["spec"]["volumeName"] = "other"
        with self.assertRaisesRegex(HarnessError, "did not bind"):
            stable_nfs_pair(pv, pvc, self.identity)

    def test_cleanup_sentinel_requires_less_than_both_stable_labels_and_same_uid(self) -> None:
        sentinel = {
            "metadata": {
                "name": "sentinel",
                "uid": "sentinel-uid",
                "labels": {"backup.restic.io/managed-by": "restic-k8s-backup"},
            }
        }
        observed = ResourceReference("sentinel", "sentinel-uid")
        assert_unmatched_cleanup_sentinel(sentinel, observed)
        sentinel["metadata"]["labels"]["backup.restic.io/instance"] = "minikube"
        with self.assertRaisesRegex(HarnessError, "both stable"):
            assert_unmatched_cleanup_sentinel(sentinel, observed)

    def test_optional_labels_accepts_a_resource_after_its_only_label_is_removed(self) -> None:
        self.assertEqual({}, optional_labels({"metadata": {}}))
        with self.assertRaisesRegex(HarnessError, "string metadata.labels"):
            optional_labels({"metadata": {"labels": {"bad": 1}}})

    def test_snapshot_id_set_requires_full_unique_ids(self) -> None:
        snapshot = {"id": "a" * 64}
        self.assertEqual(frozenset({"a" * 64}), snapshot_ids([snapshot]))
        with self.assertRaisesRegex(HarnessError, "duplicate"):
            snapshot_ids([snapshot, dict(snapshot)])
        with self.assertRaisesRegex(HarnessError, "full lowercase"):
            snapshot_ids([{"id": "short"}])

    def test_capacity_override_applies_only_to_verification(self) -> None:
        def pvc(size):
            return {"spec": {"resources": {"requests": {"storage": size}}}}

        assert_verification_capacity(pvc("2Gi"), pvc("3Gi"))
        for clone, verification in (("2Gi", "2Gi"), ("3Gi", "3Gi"), ("3Gi", "2Gi")):
            with self.subTest(clone=clone, verification=verification), self.assertRaises(HarnessError):
                assert_verification_capacity(pvc(clone), pvc(verification))

    def test_undersized_restore_keeps_consent_and_snapshot_without_milestones(self) -> None:
        snapshot = "b" * 64
        expected = {
            RESTORE_CAPACITY_PROBLEM: "restore_target_undersized",
            RESTORE_SNAPSHOT: snapshot,
            ALLOW_NON_EMPTY: "true",
        }
        assert_undersized_refusal(expected, snapshot)
        for key in expected:
            partial = expected.copy()
            del partial[key]
            with self.subTest(missing=key), self.assertRaises(HarnessError):
                assert_undersized_refusal(partial, snapshot)
        for key in (LAST_RESTORE_SNAPSHOT, LAST_RESTORE_COMPLETED_AT):
            with self.subTest(milestone=key), self.assertRaises(HarnessError):
                assert_undersized_refusal({**expected, key: "unexpected"}, snapshot)

    def test_restore_worker_uses_public_operation_and_target_relationships(self) -> None:
        worker = {
            "metadata": {
                "labels": {
                    "backup.restic.io/managed-by": "restic-k8s-backup",
                    "backup.restic.io/instance": "minikube",
                    "backup.restic.io/operation": "restore",
                    "backup.restic.io/run-id": self.run_id,
                    "backup.restic.io/source-pvc": self.identity.source_pvc,
                }
            },
            "spec": {
                "template": {
                    "spec": {
                        "volumes": [
                            {"name": "repository", "persistentVolumeClaim": {"claimName": "backup-nfs-pvc"}},
                            {"name": "target", "persistentVolumeClaim": {"claimName": self.identity.source_pvc}},
                        ]
                    }
                }
            },
        }
        assert_restore_worker_relationship(worker, self.identity)
        worker["spec"]["template"]["spec"]["volumes"][1]["persistentVolumeClaim"]["readOnly"] = True
        with self.assertRaisesRegex(HarnessError, "read-only"):
            assert_restore_worker_relationship(worker, self.identity)

    def test_restore_worker_locator_ignores_read_only_restore_inspections(self) -> None:
        inspection = {
            "metadata": {"name": "inspect", "labels": {"backup.restic.io/operation": "restore"}},
            "spec": {
                "template": {
                    "spec": {
                        "volumes": [
                            {"name": "repository", "persistentVolumeClaim": {"claimName": "backup-nfs-pvc", "readOnly": True}}
                        ]
                    }
                }
            },
        }
        worker = {
            "metadata": {"name": "restore"},
            "spec": {
                "template": {
                    "spec": {
                        "volumes": [
                            {"name": "target", "persistentVolumeClaim": {"claimName": self.identity.source_pvc}}
                        ]
                    }
                }
            },
        }
        self.assertEqual([], restore_workers_mounting_target([inspection], self.identity))
        self.assertEqual([worker], restore_workers_mounting_target([inspection, worker], self.identity))

    def test_restore_worker_locator_preserves_target_worker_ambiguity(self) -> None:
        target_volume = {"name": "target", "persistentVolumeClaim": {"claimName": self.identity.source_pvc}}
        first = {"metadata": {"name": "restore-one"}, "spec": {"template": {"spec": {"volumes": [target_volume]}}}}
        second = {"metadata": {"name": "restore-two"}, "spec": {"template": {"spec": {"volumes": [target_volume]}}}}
        with self.assertRaisesRegex(HarnessError, "exactly one"):
            exactly_one(
                restore_workers_mounting_target([first, second], self.identity),
                "target-mounting managed Restore Job",
            )

    def test_cronjob_contract_retains_forbid_zero_backoff_and_never_restart(self) -> None:
        cronjob = {
            "spec": {
                "concurrencyPolicy": "Forbid",
                "jobTemplate": {"spec": {"backoffLimit": 0, "template": {"spec": {"restartPolicy": "Never"}}}},
            }
        }
        assert_cronjob_invocation_contract(cronjob)
        cronjob["spec"]["jobTemplate"]["spec"]["backoffLimit"] = 1
        with self.assertRaisesRegex(HarnessError, "backoffLimit"):
            assert_cronjob_invocation_contract(cronjob)

    def test_cronjob_max_workers_is_read_from_the_rendered_argument(self) -> None:
        cronjob = {
            "spec": {
                "jobTemplate": {
                    "spec": {
                        "template": {"spec": {"containers": [{"args": ["--max-workers=2"]}]}}
                    }
                }
            }
        }
        assert_cronjob_max_workers(cronjob, 2)
        with self.assertRaisesRegex(HarnessError, "max-workers=3"):
            assert_cronjob_max_workers(cronjob, 3)

    def test_exporter_requires_a_fresh_complete_scan_with_the_exact_series(self) -> None:
        stamp = 'restic_backup_last_scan_timestamp_seconds{backup_instance="minikube"} '
        failure = (
            '# TYPE restic_backup_problem gauge\n'
            'restic_backup_enabled_pvcs{backup_instance="minikube"} 3\n'
            'restic_backup_unhealthy_pvcs{backup_instance="minikube"} 1\n'
            'restic_backup_problem{reason="pvc_validation_failed",backup_instance="minikube",'
            'pvc_namespace="e2e-backup-scheduling",pvc="backup-scheduling-source"} 1\n'
        )
        stale = exporter_scan(stamp + '1.8e9\n' + failure)
        fresh = exporter_scan(stamp + '1800000002\n' + failure)
        scenario = object.__new__(BackupSchedulingScenario)
        scenario.identity = self.identity
        scenario.additional_source_pvcs = ("extra-a", "extra-b")
        scenario.scrape = Mock(side_effect=[stale, stale, fresh, stale, fresh])
        with patch("e2e.scenarios.time.sleep"):
            scenario.assert_next_scan(failed=True)
            self.assertEqual(scenario.scrape.call_count, 3)
            with self.assertRaisesRegex(HarnessError, "expected exporter samples"):
                scenario.assert_next_scan(failed=False)
        with self.assertRaisesRegex(HarnessError, "timestamp"):
            exporter_scan(failure)
        with self.assertRaisesRegex(HarnessError, "duplicate"):
            exporter_scan(failure + failure)

    def test_capacity_tracker_rejects_oversubscription_and_requires_full_capacity(self) -> None:
        jobs = [
            {
                "metadata": {
                    "labels": {
                        "backup.restic.io/managed-by": "restic-k8s-backup",
                        "backup.restic.io/instance": "minikube",
                        "backup.restic.io/source-pvc": name,
                    }
                },
                "status": {"active": 1},
            }
            for name in ("first", "second")
        ]

        class Reads:
            def list(self, *_args, **_kwargs):
                return jobs

        tracker = WorkerCapacityTracker(Reads(), "scenario", ("first", "second", "third"), 2)
        tracker.observe(None)
        tracker.assert_refilled_capacity()
        jobs.append(dict(jobs[0], metadata={"labels": dict(jobs[0]["metadata"]["labels"], **{"backup.restic.io/source-pvc": "third"})}))
        with self.assertRaisesRegex(HarnessError, "exceeded"):
            tracker.observe(None)


if __name__ == "__main__":
    unittest.main()
