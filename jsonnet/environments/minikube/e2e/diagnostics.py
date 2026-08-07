"""Focused read-only diagnostics for a preserved failed profile or namespace."""

from __future__ import annotations

import json
import sys
from typing import Any

from .kubernetes import KubeReads


def inspection_commands(profile: str, namespace: str) -> tuple[str, ...]:
    prefix = f"kubectl --context={profile} --namespace={namespace}"
    return (
        f"{prefix} get jobs,pods,pvc,volumesnapshots -o wide",
        f"{prefix} get events --sort-by=.metadata.creationTimestamp",
        f"{prefix} get pods -o json",
    )


class Diagnostics:
    def __init__(self, reads: KubeReads) -> None:
        self.reads = reads

    def collect(self, namespace: str, selector: str | None = None) -> dict[str, Any]:
        """Collect only public Kubernetes state; individual read errors are evidence."""

        collected: dict[str, Any] = {}
        for kind in ("jobs", "pods", "pvc", "volumesnapshots", "events"):
            try:
                collected[kind] = self.reads.list(
                    kind, namespace=namespace, selector=selector if kind != "events" else None
                )
            except BaseException as error:
                collected[kind] = {"diagnosticError": str(error)}
        return collected

    def preserve(self, error: BaseException, namespace: str) -> None:
        details = self.collect(namespace)
        print("E2E failure preserved; profile and namespace were not deleted.", file=sys.stderr)
        print(str(error), file=sys.stderr)
        print(json.dumps(details, sort_keys=True), file=sys.stderr)
        print("Inspect with:", file=sys.stderr)
        for command in inspection_commands(self.reads.tools.profile, namespace):
            print(command, file=sys.stderr)
