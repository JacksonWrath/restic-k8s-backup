"""Harness errors with enough command context for preserved failure evidence."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence


class HarnessError(RuntimeError):
    """Base error for a deterministic harness failure."""


class InputError(HarnessError):
    """Raised before any external command when invocation input is invalid."""


class ScenarioNotImplemented(HarnessError):
    """Raised for a valid E0 scenario that a later task must implement."""


class SelectionError(HarnessError):
    """Raised when a public resource lookup is not exactly one object."""


@dataclass(frozen=True)
class CommandFailure(HarnessError):
    """An external command failure; commands are retained as argument arrays."""

    argv: tuple[str, ...]
    returncode: int
    stdout: str
    stderr: str

    def __str__(self) -> str:
        command = " ".join(self.argv)
        detail = self.stderr.strip() or self.stdout.strip()
        suffix = ": " + detail if detail else ""
        return f"command failed ({self.returncode}): {command}{suffix}"


class FirstError:
    """Records the primary failure so diagnostics never replace it."""

    def __init__(self) -> None:
        self.error: BaseException | None = None

    def record(self, error: BaseException) -> None:
        if self.error is None:
            self.error = error

    def require(self) -> BaseException:
        if self.error is None:
            raise HarnessError("no error was recorded")
        return self.error


def argv_tuple(argv: Sequence[str]) -> tuple[str, ...]:
    if not argv or any(not isinstance(item, str) or not item for item in argv):
        raise InputError("command must be a non-empty array of non-empty strings")
    return tuple(argv)
