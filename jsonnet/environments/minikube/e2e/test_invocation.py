from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from e2e.errors import HarnessError
from e2e.invocation import InvocationFactory


class ExactInvocationTests(unittest.TestCase):
    def _job(self, *, succeeded: int = 0, failed: int = 0) -> dict:
        return {"metadata": {"name": "e2e-poll-exact", "uid": "job-uid"}, "status": {"succeeded": succeeded, "failed": failed}}

    def _pod(self, phase: str) -> dict:
        return {
            "metadata": {
                "name": "e2e-poll-exact-pod",
                "uid": "pod-uid",
                "ownerReferences": [
                    {"kind": "Job", "name": "e2e-poll-exact", "uid": "job-uid", "controller": True}
                ],
            },
            "status": {"phase": phase},
        }

    def test_terminal_result_remains_bound_to_the_created_job_and_pod(self) -> None:
        class Tools:
            def kubectl_json(self, *args: str) -> dict:
                self.args = args
                return {"metadata": {"name": "e2e-poll-exact", "uid": "job-uid"}}

        class Reads:
            def get(self, *_args: str) -> dict:
                return self_test._job(succeeded=1)

            def list(self, *_args: str, **_kwargs: str) -> list[dict]:
                return [self_test._pod("Succeeded")]

        self_test = self
        tools = Tools()
        invocation = InvocationFactory(Reads(), tools, interval_seconds=0).start("default", "backup-orchestrator")
        result = invocation.wait_for_terminal()

        self.assertTrue(result.succeeded)
        self.assertEqual(("create", "job", tools.args[2], "--from=cronjob/backup-orchestrator", "--namespace", "default"), tools.args)

    def test_interrupt_deletes_only_the_exact_active_orchestrator_job(self) -> None:
        class Tools:
            def __init__(self) -> None:
                self.deleted: tuple[str, ...] | None = None

            def kubectl(self, *args: str) -> None:
                self.deleted = args

        class Reads:
            def get(self, *_args: str) -> dict:
                return self_test._job()

            def list(self, *_args: str, **_kwargs: str) -> list[dict]:
                return [self_test._pod("Running")]

        self_test = self
        tools = Tools()
        # Construct directly so this test concentrates on exact interruption,
        # not random name generation in the create boundary.
        from e2e.invocation import ExactInvocation

        exact = ExactInvocation(Reads(), tools, "default", self._job(), interval_seconds=0)
        exact.interrupt()

        self.assertEqual(
            ("delete", "job", "e2e-poll-exact", "--namespace", "default", "--cascade=foreground", "--wait=true"),
            tools.deleted,
        )

    def test_exact_job_rejects_a_selected_pod_with_the_wrong_controller_uid(self) -> None:
        class Reads:
            def get(self, *_args: str) -> dict:
                return self_test._job()

            def list(self, *_args: str, **_kwargs: str) -> list[dict]:
                pod = self_test._pod("Running")
                pod["metadata"]["ownerReferences"][0]["uid"] = "other-job-uid"
                return [pod]

        self_test = self
        from e2e.invocation import ExactInvocation

        exact = ExactInvocation(Reads(), object(), "default", self._job(), interval_seconds=0)
        with self.assertRaisesRegex(HarnessError, "uncertain controller"):
            exact.observe()

    def test_nonterminal_zero_pod_interval_does_not_be_mistaken_for_completion(self) -> None:
        class Reads:
            def __init__(self) -> None:
                self.calls = 0

            def get(self, *_args: str) -> dict:
                self.calls += 1
                return self_test._job(succeeded=1 if self.calls > 1 else 0)

            def list(self, *_args: str, **_kwargs: str) -> list[dict]:
                return [] if self.calls == 1 else [self_test._pod("Succeeded")]

        self_test = self
        from e2e.invocation import ExactInvocation

        result = ExactInvocation(Reads(), object(), "default", self._job(), interval_seconds=0).wait_for_terminal()
        self.assertTrue(result.succeeded)

    def test_required_in_flight_observation_cannot_be_satisfied_by_a_later_invocation(self) -> None:
        class Reads:
            def get(self, *_args: str) -> dict:
                return self_test._job(succeeded=1)

            def list(self, *_args: str, **_kwargs: str) -> list[dict]:
                return [self_test._pod("Succeeded")]

        self_test = self
        from e2e.invocation import ExactInvocation

        exact = ExactInvocation(Reads(), object(), "default", self._job(), interval_seconds=0)
        with self.assertRaisesRegex(HarnessError, "before the required in-flight observation"):
            exact.wait_for(lambda _observation: None)


if __name__ == "__main__":
    unittest.main()
