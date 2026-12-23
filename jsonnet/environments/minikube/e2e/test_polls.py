from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from e2e.polls import FinitePoller


class FinitePollerTests(unittest.TestCase):
    def test_run_delegates_one_whole_invocation_to_the_exact_handle(self) -> None:
        events: list[tuple[str, object]] = []

        class Invocation:
            def wait_for_terminal(self, *, expect_success: bool):
                events.append(("terminal", expect_success))
                return "result"

        class Factory:
            def start(self, namespace: str, cronjob: str):
                events.append(("start", (namespace, cronjob)))
                return Invocation()

        poller = object.__new__(FinitePoller)
        poller.factory = Factory()

        self.assertEqual("result", poller.run("default", "backup-orchestrator", expect_success=False))
        self.assertEqual(
            [("start", ("default", "backup-orchestrator")), ("terminal", False)], events
        )

    def test_start_returns_the_exact_handle_without_waiting_for_another_poll(self) -> None:
        handle = object()

        class Factory:
            def start(self, namespace: str, cronjob: str):
                self.args = namespace, cronjob
                return handle

        poller = object.__new__(FinitePoller)
        poller.factory = Factory()

        self.assertIs(handle, poller.start("default", "backup-orchestrator"))
        self.assertEqual(("default", "backup-orchestrator"), poller.factory.args)


if __name__ == "__main__":
    unittest.main()
