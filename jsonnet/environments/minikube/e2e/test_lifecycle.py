from __future__ import annotations

import unittest
import sys
import io
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from e2e.errors import CommandFailure
from e2e.config import HarnessConfig
from e2e.lifecycle import CleanupPlan, is_infrastructure_startup_failure, run_with_cleanup
from e2e import scenarios


class LifecycleTests(unittest.TestCase):
    def test_cleanup_plan_is_lifo_and_logs_each_action(self) -> None:
        events: list[str] = []
        logs: list[str] = []
        cleanup = CleanupPlan(log=logs.append)
        cleanup.register("first resource", lambda: events.append("first"))
        cleanup.register("second resource", lambda: events.append("second"))

        cleanup.run()

        self.assertEqual(["second", "first"], events)
        self.assertEqual(
            [
                "e2e cleanup: reached successful cleanup; cleaning registered resources",
                "e2e cleanup: starting second resource",
                "e2e cleanup: completed second resource",
                "e2e cleanup: starting first resource",
                "e2e cleanup: completed first resource",
            ],
            logs,
        )

    def test_cleanup_plan_stops_after_first_failure_and_preserves_evidence(self) -> None:
        first = RuntimeError("first cleanup failure")
        events: list[str] = []
        logs: list[str] = []
        cleanup = CleanupPlan(log=logs.append)
        cleanup.register("dedicated profile", lambda: events.append("profile"))
        cleanup.register("later cleanup", lambda: events.append("later"))

        def fail_first() -> None:
            events.append("first")
            raise first

        cleanup.register("first cleanup", fail_first)

        with self.assertRaises(RuntimeError) as raised:
            cleanup.run()

        self.assertIs(first, raised.exception)
        self.assertEqual(["first"], events)
        self.assertIn("e2e cleanup: failed first cleanup: first cleanup failure", logs)
        self.assertNotIn("e2e cleanup: starting later cleanup", logs)
        self.assertNotIn("e2e cleanup: starting dedicated profile", logs)

    def test_cleanup_plan_replaces_a_reregistered_action(self) -> None:
        events: list[str] = []
        cleanup = CleanupPlan(log=lambda _message: None)
        cleanup.register("profile fixture", lambda: events.append("old"))
        cleanup.register("profile fixture", lambda: events.append("new"))

        cleanup.run()

        self.assertEqual(["new"], events)

    def test_first_error_survives_failed_preservation(self) -> None:
        first = RuntimeError("first failure")

        def action() -> None:
            raise first

        def preserve(_error: BaseException) -> None:
            raise RuntimeError("diagnostics failed")

        with redirect_stderr(io.StringIO()):
            with self.assertRaisesRegex(RuntimeError, "first failure"):
                run_with_cleanup(action, lambda: None, preserve)

    def test_retry_classifier_accepts_only_startup_transport_commands(self) -> None:
        start = CommandFailure(("minikube", "--profile=e2e", "start"), 1, "", "transport")
        addon = CommandFailure(("minikube", "--profile=e2e", "addons", "enable", "volumesnapshots"), 1, "", "connection reset")
        image_load = CommandFailure(("minikube", "--profile=e2e", "image", "load", "image"), 1, "", "i/o timeout")
        configuration = CommandFailure(("minikube", "--profile=e2e", "start"), 1, "", "unsupported Kubernetes version")
        assertion = RuntimeError("image digest mismatch")
        kubectl = CommandFailure(("kubectl", "--context=e2e", "get", "pods"), 1, "", "transport")

        self.assertTrue(is_infrastructure_startup_failure(start))
        self.assertTrue(is_infrastructure_startup_failure(addon))
        self.assertTrue(is_infrastructure_startup_failure(image_load))
        self.assertFalse(is_infrastructure_startup_failure(configuration))
        self.assertFalse(is_infrastructure_startup_failure(assertion))
        self.assertFalse(is_infrastructure_startup_failure(kubectl))

    def test_complete_suite_prepares_once_runs_serially_and_cleans_once(self) -> None:
        events: list[str] = []

        class SharedInfrastructure:
            def __init__(self, _config: HarnessConfig) -> None:
                self.reads = object()

            def prepare_for_complete_suite(self) -> None:
                events.append("prepare")

            def cleanup_after_scenario_success(self) -> None:
                events.append("cleanup")

        def run_scenario(name: str, _config: HarnessConfig, infrastructure: SharedInfrastructure) -> None:
            self.assertEqual("prepare", events[0])
            self.assertIsInstance(infrastructure, SharedInfrastructure)
            events.append(name)

        with patch("e2e.scenarios.InfrastructureSmoke", SharedInfrastructure), patch(
            "e2e.scenarios.run_scenario", side_effect=run_scenario
        ):
            scenarios.run_complete_suite(HarnessConfig(profile="e2e-test"))

        self.assertEqual(
            [
                "prepare",
                "backup-scheduling",
                "interrupted-recovery",
                "verification-restore",
                "cleanup-isolation",
                "cleanup",
            ],
            events,
        )


if __name__ == "__main__":
    unittest.main()
