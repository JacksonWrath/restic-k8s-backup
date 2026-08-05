from __future__ import annotations

import unittest
import sys
import io
from contextlib import redirect_stderr
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from e2e_next.config import HarnessConfig, SCENARIOS, parse_invocation, validate_scenario
from e2e_next.errors import InputError
from e2e_next.harness import main


class ValidationTests(unittest.TestCase):
    def test_missing_or_unknown_scenario_fails_before_dispatch(self) -> None:
        with self.assertRaisesRegex(InputError, "usage"):
            parse_invocation(["scenario"])
        with self.assertRaisesRegex(InputError, "unknown scenario"):
            parse_invocation(["scenario", "legacy-recovery"])

    def test_exact_scenario_names_are_accepted(self) -> None:
        for name in SCENARIOS:
            self.assertEqual(name, validate_scenario(name))

    def test_invalid_profile_fails_before_dispatch(self) -> None:
        with self.assertRaisesRegex(InputError, "MINIKUBE_PROFILE"):
            HarnessConfig.from_environ({"MINIKUBE_PROFILE": "wrong profile"})

    def test_valid_e0_scenario_never_silently_passes(self) -> None:
        with redirect_stderr(io.StringIO()):
            self.assertEqual(2, main(["scenario", "backup-scheduling"]))

    def test_unknown_scenario_main_has_no_external_boundary(self) -> None:
        with redirect_stderr(io.StringIO()):
            self.assertEqual(2, main(["scenario", "unknown"]))


if __name__ == "__main__":
    unittest.main()
