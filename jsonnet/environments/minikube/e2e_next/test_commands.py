from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from e2e_next.commands import CommandResult, Tools


class RecordingRunner:
    def __init__(self) -> None:
        self.calls: list[tuple[tuple[str, ...], str | None, dict[str, str] | None]] = []

    def run(self, argv, *, cwd=None, input_text=None, env=None):
        self.calls.append((tuple(argv), input_text, dict(env) if env else None))
        return CommandResult(stdout=json.dumps({"items": []}), stderr="")


class CommandConstructionTests(unittest.TestCase):
    def test_profile_and_context_are_explicit(self) -> None:
        runner = RecordingRunner()
        tools = Tools(runner, "isolated-e2e")

        tools.minikube("start", "--driver=docker")
        tools.kubectl("get", "pods", "--namespace", "scenario-a")

        self.assertEqual(
            ("minikube", "--profile=isolated-e2e", "start", "--driver=docker"),
            runner.calls[0][0],
        )
        self.assertEqual(
            ("kubectl", "--context=isolated-e2e", "get", "pods", "--namespace", "scenario-a"),
            runner.calls[1][0],
        )

    def test_render_and_apply_use_stream_and_explicit_context(self) -> None:
        runner = RecordingRunner()
        tools = Tools(runner, "isolated-e2e")
        manifest = tools.render(Path("jsonnet/environments/minikube"), "local")
        tools.apply_rendered(manifest)

        self.assertEqual(("tk", "show", "jsonnet/environments/minikube", "--ext-str", "imageTag=local"), runner.calls[0][0])
        self.assertEqual({"TANKA_DANGEROUS_ALLOW_REDIRECT": "true"}, runner.calls[0][2])
        self.assertEqual(("kubectl", "--context=isolated-e2e", "apply", "-f", "-"), runner.calls[1][0])
        self.assertEqual(manifest, runner.calls[1][1])


if __name__ == "__main__":
    unittest.main()
