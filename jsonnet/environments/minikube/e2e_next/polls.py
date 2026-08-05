"""Finite CronJob-derived polling without private-phase knowledge or deadlines."""

from __future__ import annotations

import secrets
import time
from dataclasses import dataclass
from typing import Any

from .commands import Tools
from .errors import HarnessError
from .kubernetes import KubeReads, exactly_one


@dataclass(frozen=True)
class PollResult:
    job: dict[str, Any]
    pod: dict[str, Any]
    succeeded: bool


class FinitePoller:
    """Create one exact Job from the rendered CronJob and wait for its terminal Pod."""

    def __init__(self, reads: KubeReads, tools: Tools, *, interval_seconds: float = 1.0) -> None:
        self.reads = reads
        self.tools = tools
        self.interval_seconds = interval_seconds

    def run(
        self, namespace: str, cronjob: str, *, expect_success: bool = True
    ) -> PollResult:
        requested_name = f"e2e-poll-{secrets.token_hex(8)}"
        created = self.tools.kubectl_json(
            "create",
            "job",
            requested_name,
            f"--from=cronjob/{cronjob}",
            "--namespace",
            namespace,
        )
        job_name = _metadata_name(created, "created CronJob-derived Job")
        while True:
            job = self.reads.get("job", job_name, namespace)
            pods = self.reads.list("pods", namespace=namespace, selector=f"job-name={job_name}")
            status = job.get("status", {})
            if not isinstance(status, dict):
                raise HarnessError(f"job/{job_name} status was not an object")
            succeeded = status.get("succeeded", 0) > 0
            failed = status.get("failed", 0) > 0
            if succeeded or failed:
                pod = exactly_one(pods, f"Pod for exact Job {job_name}")
                phase = pod.get("status", {}).get("phase") if isinstance(pod.get("status"), dict) else None
                if phase not in {"Succeeded", "Failed"}:
                    time.sleep(self.interval_seconds)
                    continue
                if succeeded != expect_success:
                    wanted = "success" if expect_success else "expected failure"
                    actual = "success" if succeeded else "failure"
                    raise HarnessError(f"CronJob-derived Job {job_name} had {actual}, wanted {wanted}")
                return PollResult(job=job, pod=pod, succeeded=succeeded)
            time.sleep(self.interval_seconds)


def _metadata_name(resource: dict[str, Any], description: str) -> str:
    metadata = resource.get("metadata")
    name = metadata.get("name") if isinstance(metadata, dict) else None
    if not isinstance(name, str) or not name:
        raise HarnessError(f"{description} did not provide metadata.name")
    return name
