#!/usr/bin/env python3
"""Entry point for the Minikube E2E harness."""

from __future__ import annotations

import sys

from e2e.harness import main


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
