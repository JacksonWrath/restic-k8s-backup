"""Exact scenario dispatcher; E0 deliberately provides no passing scenarios."""

from __future__ import annotations

from collections.abc import Callable

from .config import HarnessConfig, validate_scenario
from .errors import ScenarioNotImplemented
from .infrastructure import run_infrastructure_smoke as _run_infrastructure_smoke


def backup_scheduling() -> None:
    raise ScenarioNotImplemented('scenario "backup-scheduling" is not implemented (E0 scaffold)')


def interrupted_recovery() -> None:
    raise ScenarioNotImplemented('scenario "interrupted-recovery" is not implemented (E0 scaffold)')


def verification_restore() -> None:
    raise ScenarioNotImplemented('scenario "verification-restore" is not implemented (E0 scaffold)')


def cleanup_isolation() -> None:
    raise ScenarioNotImplemented('scenario "cleanup-isolation" is not implemented (E0 scaffold)')


_DISPATCH: dict[str, Callable[[], None]] = {
    "backup-scheduling": backup_scheduling,
    "interrupted-recovery": interrupted_recovery,
    "verification-restore": verification_restore,
    "cleanup-isolation": cleanup_isolation,
}


def run_scenario(name: str) -> None:
    validate_scenario(name)
    _DISPATCH[name]()


def run_infrastructure_smoke(config: HarnessConfig) -> None:
    _run_infrastructure_smoke(config)
