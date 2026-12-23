"""Exact CronJob-derived invocation handles for black-box E2E scenarios.

This module deliberately knows only the public Kubernetes Job/Pod lifecycle.
It does not model orchestrator phases: scenarios supply their own public
milestone predicate when they need to observe child resources in flight.
"""

from __future__ import annotations

import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, TypeVar

from .commands import Tools
from .errors import HarnessError
from .kubernetes import KubeReads, exactly_one


T = TypeVar("T")


@dataclass(frozen=True)
class InvocationResult:
    job: dict[str, Any]
    pod: dict[str, Any]
    succeeded: bool


@dataclass(frozen=True)
class InvocationObservation:
    job: dict[str, Any]
    pod: dict[str, Any] | None


class ExactInvocation:
    """One named CronJob-derived Job, observed by its exact UID-owned Pod."""

    def __init__(
        self,
        reads: KubeReads,
        tools: Tools,
        namespace: str,
        job: dict[str, Any],
        *,
        interval_seconds: float,
    ) -> None:
        self.reads = reads
        self.tools = tools
        self.namespace = namespace
        self.name = _metadata_value(job, "name", "created CronJob-derived Job")
        self.uid = _metadata_value(job, "uid", "created CronJob-derived Job")
        self.interval_seconds = interval_seconds
        self._pod_uid: str | None = None

    def observe(self) -> InvocationObservation:
        job = self.reads.get("job", self.name, self.namespace)
        if _metadata_value(job, "uid", "exact CronJob-derived Job") != self.uid:
            raise HarnessError("exact CronJob-derived Job was replaced")
        pods = self.reads.list("pod", namespace=self.namespace, selector=f"job-name={self.name}")
        if not pods:
            return InvocationObservation(job=job, pod=None)
        pod = exactly_one(pods, f"Pod for exact CronJob-derived Job {self.name}")
        _assert_controlled_pod(pod, self.name, self.uid)
        pod_uid = _metadata_value(pod, "uid", f"Pod for exact CronJob-derived Job {self.name}")
        if self._pod_uid is None:
            self._pod_uid = pod_uid
        elif self._pod_uid != pod_uid:
            raise HarnessError("exact CronJob-derived Job Pod was replaced")
        return InvocationObservation(job=job, pod=pod)

    def wait_for(
        self,
        predicate: Callable[[InvocationObservation], T | None],
        *,
        on_observation: Callable[[InvocationObservation], None] | None = None,
    ) -> T:
        """Wait for one public in-flight observation without hiding completion."""

        while True:
            observation = self.observe()
            if on_observation is not None:
                on_observation(observation)
            terminal = _terminal_outcome(observation.job)
            if terminal is not None:
                raise HarnessError(
                    f"CronJob-derived Job {self.name} completed before the required in-flight observation"
                )
            value = predicate(observation)
            if value is not None:
                return value
            time.sleep(self.interval_seconds)

    def wait_for_terminal(
        self,
        *,
        expect_success: bool = True,
        on_observation: Callable[[InvocationObservation], None] | None = None,
    ) -> InvocationResult:
        """Wait for this invocation alone; a later Job cannot finish its work."""

        while True:
            observation = self.observe()
            if on_observation is not None:
                on_observation(observation)
            terminal = _terminal_outcome(observation.job)
            phase = _pod_phase(observation.pod)
            if terminal is None or phase not in {"Succeeded", "Failed"}:
                time.sleep(self.interval_seconds)
                continue
            if terminal != expect_success:
                wanted = "success" if expect_success else "expected failure"
                actual = "success" if terminal else "failure"
                raise HarnessError(f"CronJob-derived Job {self.name} had {actual}, wanted {wanted}")
            assert observation.pod is not None
            return InvocationResult(job=observation.job, pod=observation.pod, succeeded=terminal)

    def interrupt(self) -> None:
        """Delete only this exact active invocation after child work is observed."""

        observation = self.observe()
        if _terminal_outcome(observation.job) is not None:
            raise HarnessError("cannot interrupt a terminal CronJob-derived Job")
        if observation.pod is None:
            raise HarnessError("cannot interrupt a CronJob-derived Job before its exact Pod exists")
        # Removing the Job foreground is deterministic: deleting only its Pod
        # could authorize the Job controller to create a replacement Pod. The
        # managed inspection/worker Jobs are independently owned and remain as
        # durable evidence for the replacement orchestrator invocation.
        self.tools.kubectl(
            "delete",
            "job",
            self.name,
            "--namespace",
            self.namespace,
            "--cascade=foreground",
            "--wait=true",
        )


class InvocationFactory:
    """Create exact invocation handles using the existing explicit-context boundary."""

    def __init__(self, reads: KubeReads, tools: Tools, *, interval_seconds: float = 1.0) -> None:
        self.reads = reads
        self.tools = tools
        self.interval_seconds = interval_seconds

    def start(self, namespace: str, cronjob: str) -> ExactInvocation:
        requested_name = f"e2e-poll-{secrets.token_hex(8)}"
        created = self.tools.kubectl_json(
            "create",
            "job",
            requested_name,
            f"--from=cronjob/{cronjob}",
            "--namespace",
            namespace,
        )
        return ExactInvocation(
            self.reads,
            self.tools,
            namespace,
            created,
            interval_seconds=self.interval_seconds,
        )


def _metadata_value(resource: dict[str, Any], field: str, description: str) -> str:
    metadata = resource.get("metadata")
    value = metadata.get(field) if isinstance(metadata, dict) else None
    if not isinstance(value, str) or not value:
        raise HarnessError(f"{description} did not provide metadata.{field}")
    return value


def _pod_phase(pod: dict[str, Any] | None) -> str | None:
    if pod is None:
        return None
    status = pod.get("status")
    return status.get("phase") if isinstance(status, dict) and isinstance(status.get("phase"), str) else None


def _assert_controlled_pod(pod: dict[str, Any], job_name: str, job_uid: str) -> None:
    metadata = pod.get("metadata")
    owners = metadata.get("ownerReferences") if isinstance(metadata, dict) else None
    if not isinstance(owners, list):
        raise HarnessError("Pod for exact CronJob-derived Job had no ownerReferences")
    controllers = [
        owner
        for owner in owners
        if isinstance(owner, dict) and owner.get("controller") is True
    ]
    if len(controllers) != 1 or controllers[0].get("kind") != "Job" or controllers[0].get("name") != job_name or controllers[0].get("uid") != job_uid:
        raise HarnessError("Pod for exact CronJob-derived Job had an uncertain controller")


def _terminal_outcome(job: dict[str, Any]) -> bool | None:
    status = job.get("status")
    if not isinstance(status, dict):
        raise HarnessError("CronJob-derived Job status was not an object")
    succeeded = status.get("succeeded", 0)
    failed = status.get("failed", 0)
    if not isinstance(succeeded, int) or not isinstance(failed, int):
        raise HarnessError("CronJob-derived Job terminal counters were not integers")
    if succeeded > 0 and failed > 0:
        raise HarnessError("CronJob-derived Job reported contradictory terminal counters")
    if succeeded > 0:
        return True
    if failed > 0:
        return False
    return None
