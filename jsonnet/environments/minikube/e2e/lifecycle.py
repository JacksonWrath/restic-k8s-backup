"""Dedicated-profile lifecycle, cleanup discipline, and narrow retry policy."""

from __future__ import annotations

import sys
from collections.abc import Callable
from dataclasses import dataclass

from .commands import Tools
from .errors import CommandFailure, FirstError


@dataclass(frozen=True)
class CleanupAction:
    """One owned cleanup step, named for useful lifecycle evidence."""

    name: str
    action: Callable[[], None]


class CleanupPlan:
    """Run registered cleanup actions in reverse ownership order.

    Registration is intentionally generic: fixture and scenario code supplies
    resource-specific deletion actions, while this class owns ordering,
    progress evidence, and first-error preservation.
    """

    def __init__(self, *, log: Callable[[str], None] | None = None) -> None:
        self._actions: list[CleanupAction] = []
        self._log = log if log is not None else self._print

    def register(self, name: str, action: Callable[[], None]) -> None:
        if not name:
            raise ValueError("cleanup action name is required")
        for index, existing in enumerate(self._actions):
            if existing.name == name:
                self._actions[index] = CleanupAction(name, action)
                return
        self._actions.append(CleanupAction(name, action))

    def run(self) -> None:
        self._log("e2e cleanup: reached successful cleanup; cleaning registered resources")
        for cleanup in reversed(self._actions):
            self._log(f"e2e cleanup: starting {cleanup.name}")
            try:
                cleanup.action()
            except BaseException as error:
                self._log(f"e2e cleanup: failed {cleanup.name}: {error}")
                # Further actions may remove the profile and the evidence needed
                # to diagnose this cleanup failure, so preserve it unchanged.
                raise
            else:
                self._log(f"e2e cleanup: completed {cleanup.name}")

    @staticmethod
    def _print(message: str) -> None:
        print(message, flush=True)


def is_infrastructure_startup_failure(error: BaseException) -> bool:
    """Allow the one retry only for profile startup/addon/image transport calls."""

    if not isinstance(error, CommandFailure) or not error.argv or error.argv[0] != "minikube":
        return False
    command = error.argv[1:]
    allowed_command = (
        "start" in command
        or ("addons" in command and "enable" in command)
        or ("image" in command and "load" in command)
    )
    transport_markers = (
        "transport",
        "connection refused",
        "connection reset",
        "dial tcp",
        "network is unreachable",
        "tls handshake timeout",
        "i/o timeout",
        "temporary failure",
    )
    output = f"{error.stdout}\n{error.stderr}".lower()
    return allowed_command and any(marker in output for marker in transport_markers)


def retry_startup_once(action: Callable[[], None]) -> None:
    """The caller must pass only startup work, never smoke/scenario assertions."""

    try:
        action()
    except BaseException as first:
        if not is_infrastructure_startup_failure(first):
            raise
        print(
            "E2E infrastructure startup transport failure; retrying one clean profile: "
            f"{first}",
            file=sys.stderr,
        )
        action()


def run_with_cleanup(
    action: Callable[[], None],
    success_cleanup: Callable[[], None],
    preserve_failure: Callable[[BaseException], None],
) -> None:
    """Preservation failures are reported but can never replace the first error."""

    first = FirstError()
    try:
        action()
    except BaseException as error:
        first.record(error)
        try:
            preserve_failure(error)
        except BaseException as preservation_error:
            print(f"failure preservation also failed: {preservation_error}", file=sys.stderr)
        raise first.require()
    try:
        success_cleanup()
    except BaseException as cleanup_error:
        try:
            preserve_failure(cleanup_error)
        except BaseException as preservation_error:
            print(f"failure preservation also failed: {preservation_error}", file=sys.stderr)
        raise


class CleanProfile:
    """The dedicated profile is disposable fixture infrastructure, not product state."""

    def __init__(self, tools: Tools) -> None:
        self.tools = tools

    def recreate(self, *, driver: str = "docker", cpus: int = 3, memory: int = 4096) -> None:
        self.tools.minikube("delete")
        self.tools.minikube(
            "start", f"--driver={driver}", f"--cpus={cpus}", f"--memory={memory}"
        )

    def delete_after_success(self) -> None:
        self.tools.minikube("delete")
