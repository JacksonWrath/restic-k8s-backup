"""Dedicated-profile lifecycle, cleanup discipline, and narrow retry policy."""

from __future__ import annotations

import sys
from collections.abc import Callable

from .commands import Tools
from .errors import CommandFailure, FirstError


def is_infrastructure_startup_failure(error: BaseException) -> bool:
    """Allow the one retry only for profile startup/addon/image transport calls."""

    if not isinstance(error, CommandFailure) or not error.argv or error.argv[0] != "minikube":
        return False
    command = error.argv[1:]
    return (
        "start" in command
        or ("addons" in command and "enable" in command)
        or ("image" in command and "load" in command)
    )


def retry_startup_once(action: Callable[[], None]) -> None:
    """The caller must pass only startup work, never smoke/scenario assertions."""

    try:
        action()
    except BaseException as first:
        if not is_infrastructure_startup_failure(first):
            raise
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
    success_cleanup()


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
