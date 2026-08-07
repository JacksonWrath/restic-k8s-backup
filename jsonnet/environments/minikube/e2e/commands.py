"""Argument-array command wrappers with explicit Minikube profile and context."""

from __future__ import annotations

import json
import os
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping, Protocol, Sequence

from .errors import CommandFailure, HarnessError, argv_tuple


@dataclass(frozen=True)
class CommandResult:
    stdout: str
    stderr: str
    returncode: int = 0


class Runner(Protocol):
    def run(
        self,
        argv: Sequence[str],
        *,
        cwd: Path | None = None,
        input_text: str | None = None,
        env: Mapping[str, str] | None = None,
    ) -> CommandResult: ...


class CommandRunner:
    """Runs commands without shell interpolation or ambient context changes."""

    def run(
        self,
        argv: Sequence[str],
        *,
        cwd: Path | None = None,
        input_text: str | None = None,
        env: Mapping[str, str] | None = None,
    ) -> CommandResult:
        command = argv_tuple(argv)
        command_env = os.environ.copy()
        if env:
            command_env.update(env)
        completed = subprocess.run(
            command,
            cwd=cwd,
            input=input_text,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=command_env,
            check=False,
        )
        result = CommandResult(
            stdout=completed.stdout,
            stderr=completed.stderr,
            returncode=completed.returncode,
        )
        if result.returncode:
            raise CommandFailure(command, result.returncode, result.stdout, result.stderr)
        return result


class Tools:
    """All Kubernetes calls carry the profile as an explicit context."""

    def __init__(self, runner: Runner, profile: str) -> None:
        self.runner = runner
        self.profile = profile

    def minikube(self, *args: str) -> CommandResult:
        return self.runner.run(("minikube", f"--profile={self.profile}", *args))

    def kubectl(self, *args: str, input_text: str | None = None) -> CommandResult:
        return self.runner.run(
            ("kubectl", f"--context={self.profile}", *args), input_text=input_text
        )

    def kubectl_json(self, *args: str) -> dict:
        result = self.kubectl(*args, "-o", "json")
        try:
            document = json.loads(result.stdout)
        except json.JSONDecodeError as error:
            raise HarnessError(f"kubectl did not return JSON for {' '.join(args)}") from error
        if not isinstance(document, dict):
            raise HarnessError(f"kubectl JSON for {' '.join(args)} must be an object")
        return document

    def render(self, environment: Path, image_tag: str) -> str:
        result = self.runner.run(
            ("tk", "show", str(environment), "--ext-str", f"imageTag={image_tag}"),
            env={"TANKA_DANGEROUS_ALLOW_REDIRECT": "true"},
        )
        if not result.stdout.strip():
            raise HarnessError("tk show returned an empty manifest stream")
        return result.stdout

    def apply_rendered(self, manifest: str) -> CommandResult:
        return self.kubectl("apply", "-f", "-", input_text=manifest)
