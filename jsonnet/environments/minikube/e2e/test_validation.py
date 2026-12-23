from __future__ import annotations

import unittest
import sys
import io
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from e2e.config import HarnessConfig, SCENARIOS, parse_invocation, validate_scenario
from e2e.errors import InputError
from e2e.harness import main


class ValidationTests(unittest.TestCase):
    def test_missing_or_unknown_scenario_fails_before_dispatch(self) -> None:
        with self.assertRaisesRegex(InputError, "usage"):
            parse_invocation(["scenario"])
        with self.assertRaisesRegex(InputError, "unknown scenario"):
            parse_invocation(["scenario", "unknown-scenario"])

    def test_exact_scenario_names_are_accepted(self) -> None:
        for name in SCENARIOS:
            self.assertEqual(name, validate_scenario(name))

    def test_invalid_profile_fails_before_dispatch(self) -> None:
        with self.assertRaisesRegex(InputError, "MINIKUBE_PROFILE"):
            HarnessConfig.from_environ({"MINIKUBE_PROFILE": "wrong profile"})

    def test_complete_suite_dispatches_after_input_validation(self) -> None:
        with patch("e2e.harness.run_complete_suite") as dispatch:
            self.assertEqual(0, main(["suite"]))
        dispatch.assert_called_once()
        self.assertEqual("restic-e2e-test", dispatch.call_args.args[0].profile)

    def test_implemented_scenario_receives_validated_config(self) -> None:
        with patch("e2e.harness.run_scenario") as dispatch:
            self.assertEqual(0, main(["scenario", "backup-scheduling"]))
        dispatch.assert_called_once()
        self.assertEqual("backup-scheduling", dispatch.call_args.args[0])
        self.assertEqual("restic-e2e-test", dispatch.call_args.args[1].profile)

    def test_unknown_scenario_main_has_no_external_boundary(self) -> None:
        with redirect_stderr(io.StringIO()):
            self.assertEqual(2, main(["scenario", "unknown"]))


if __name__ == "__main__":
    unittest.main()
