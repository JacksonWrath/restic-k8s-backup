#!/usr/bin/env python3
"""Temporary entry point for the replacement Minikube E2E harness."""

from __future__ import annotations

import sys

from e2e_next.harness import main


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
