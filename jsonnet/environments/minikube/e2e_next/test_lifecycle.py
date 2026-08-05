from __future__ import annotations

import unittest
import sys
import io
from contextlib import redirect_stderr
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from e2e_next.errors import CommandFailure
from e2e_next.lifecycle import CleanupPlan, is_infrastructure_startup_failure, run_with_cleanup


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
                "e2e-next cleanup: starting",
                "e2e-next cleanup: starting second resource",
                "e2e-next cleanup: completed second resource",
                "e2e-next cleanup: starting first resource",
                "e2e-next cleanup: completed first resource",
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
        self.assertIn("e2e-next cleanup: failed first cleanup: first cleanup failure", logs)
        self.assertNotIn("e2e-next cleanup: starting later cleanup", logs)
        self.assertNotIn("e2e-next cleanup: starting dedicated profile", logs)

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


if __name__ == "__main__":
    unittest.main()
