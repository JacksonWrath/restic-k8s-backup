"""Finite whole-invocation polling without private-phase knowledge or deadlines."""

from __future__ import annotations

from .commands import Tools
from .invocation import ExactInvocation, InvocationFactory, InvocationResult
from .kubernetes import KubeReads


class FinitePoller:
    """Run one exact CronJob-derived Job through its own terminal result.

    Scenarios must assert the required public milestone after this returns.
    They may not call another ordinary poll to finish the first invocation's
    inspection, worker, projection, or cleanup.
    """

    def __init__(self, reads: KubeReads, tools: Tools, *, interval_seconds: float = 1.0) -> None:
        self.factory = InvocationFactory(reads, tools, interval_seconds=interval_seconds)

    def start(self, namespace: str, cronjob: str) -> ExactInvocation:
        return self.factory.start(namespace, cronjob)

    def run(
        self, namespace: str, cronjob: str, *, expect_success: bool = True
    ) -> InvocationResult:
        return self.start(namespace, cronjob).wait_for_terminal(expect_success=expect_success)
