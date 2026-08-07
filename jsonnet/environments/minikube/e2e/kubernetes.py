"""Small structured Kubernetes read helpers; never choose an arbitrary item."""

from __future__ import annotations

from typing import Any, Iterable

from .commands import Tools
from .errors import SelectionError


def exactly_one(items: Iterable[dict[str, Any]], description: str) -> dict[str, Any]:
    matches = list(items)
    if len(matches) != 1:
        raise SelectionError(f"expected exactly one {description}, found {len(matches)}")
    return matches[0]


class KubeReads:
    def __init__(self, tools: Tools) -> None:
        self.tools = tools

    def get(self, kind: str, name: str, namespace: str | None = None) -> dict[str, Any]:
        arguments: list[str] = ["get", kind, name]
        if namespace:
            arguments.extend(("--namespace", namespace))
        return self.tools.kubectl_json(*arguments)

    def list(
        self, kind: str, *, namespace: str | None = None, selector: str | None = None
    ) -> list[dict[str, Any]]:
        arguments: list[str] = ["get", kind]
        if namespace:
            arguments.extend(("--namespace", namespace))
        if selector:
            arguments.extend(("--selector", selector))
        result = self.tools.kubectl_json(*arguments)
        items = result.get("items")
        if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
            raise SelectionError(f"{kind} list did not contain an items array")
        return items
