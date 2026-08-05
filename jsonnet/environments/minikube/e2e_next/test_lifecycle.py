from __future__ import annotations

import unittest
import sys
import io
from contextlib import redirect_stderr
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from e2e_next.errors import CommandFailure
from e2e_next.lifecycle import is_infrastructure_startup_failure, run_with_cleanup


class LifecycleTests(unittest.TestCase):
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
        addon = CommandFailure(("minikube", "--profile=e2e", "addons", "enable", "volumesnapshots"), 1, "", "transport")
        image_load = CommandFailure(("minikube", "--profile=e2e", "image", "load", "image"), 1, "", "transport")
        assertion = RuntimeError("image digest mismatch")
        kubectl = CommandFailure(("kubectl", "--context=e2e", "get", "pods"), 1, "", "transport")

        self.assertTrue(is_infrastructure_startup_failure(start))
        self.assertTrue(is_infrastructure_startup_failure(addon))
        self.assertTrue(is_infrastructure_startup_failure(image_load))
        self.assertFalse(is_infrastructure_startup_failure(assertion))
        self.assertFalse(is_infrastructure_startup_failure(kubectl))


if __name__ == "__main__":
    unittest.main()
