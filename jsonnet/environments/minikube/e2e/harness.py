"""CLI boundary: parse and validate before later tasks may mutate a profile."""

from __future__ import annotations

import sys
from collections.abc import Sequence

from .config import HarnessConfig, parse_invocation
from .errors import HarnessError
from .scenarios import run_complete_suite, run_infrastructure_smoke, run_scenario


def main(argv: Sequence[str]) -> int:
    try:
        # Both validations precede dispatch. E0 dispatches only explicit failures.
        config = HarnessConfig.from_environ()
        invocation = parse_invocation(argv)
        if invocation.command == "infra-smoke":
            run_infrastructure_smoke(config)
        elif invocation.command == "suite":
            run_complete_suite(config)
        else:
            assert invocation.scenario is not None
            run_scenario(invocation.scenario, config)
    except HarnessError as error:
        print(f"e2e: {error}", file=sys.stderr)
        return 2
    return 0
