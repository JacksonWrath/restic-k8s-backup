"""Validate Minikube test inputs before modifying the profile."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Mapping, Sequence

from .errors import InputError


SCENARIOS = frozenset(
    {
        "backup-scheduling",
        "interrupted-recovery",
        "verification-restore",
        "cleanup-isolation",
    }
)
DEFAULT_PROFILE = "restic-e2e-test"
_PROFILE = re.compile(r"^[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?$")


@dataclass(frozen=True)
class HarnessConfig:
    profile: str
    image_tag: str = "local"

    @classmethod
    def from_environ(cls, environ: Mapping[str, str] | None = None) -> "HarnessConfig":
        values = os.environ if environ is None else environ
        profile = values.get("MINIKUBE_PROFILE", DEFAULT_PROFILE)
        if not _PROFILE.fullmatch(profile):
            raise InputError(
                "MINIKUBE_PROFILE must be a non-empty lowercase profile/context name"
            )
        return cls(profile=profile)


@dataclass(frozen=True)
class Invocation:
    command: str
    scenario: str | None = None


def validate_scenario(name: str | None) -> str:
    if not name:
        raise InputError("scenario name is required")
    if name not in SCENARIOS:
        supported = ", ".join(sorted(SCENARIOS))
        raise InputError(f"unknown scenario {name!r}; supported scenarios: {supported}")
    return name


def parse_invocation(argv: Sequence[str]) -> Invocation:
    """Parse an infrastructure smoke check, a single scenario or the full suite."""

    if list(argv) == ["infra-smoke"]:
        return Invocation(command="infra-smoke")
    if list(argv) == ["suite"]:
        return Invocation(command="suite")
    if len(argv) == 2 and argv[0] == "scenario":
        return Invocation(command="scenario", scenario=validate_scenario(argv[1]))
    raise InputError(
        "usage: run-e2e.py infra-smoke | run-e2e.py suite | "
        "run-e2e.py scenario <backup-scheduling|interrupted-recovery|"
        "verification-restore|cleanup-isolation>"
    )
