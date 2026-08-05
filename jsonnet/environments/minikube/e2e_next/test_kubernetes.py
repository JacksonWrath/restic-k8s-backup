from __future__ import annotations

import unittest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from e2e_next.errors import SelectionError
from e2e_next.kubernetes import exactly_one


class ExactSelectionTests(unittest.TestCase):
    def test_zero_objects_fails(self) -> None:
        with self.assertRaisesRegex(SelectionError, "found 0"):
            exactly_one([], "matching Job")

    def test_one_object_is_returned(self) -> None:
        item = {"metadata": {"name": "only"}}
        self.assertIs(item, exactly_one([item], "matching Job"))

    def test_many_objects_fail(self) -> None:
        with self.assertRaisesRegex(SelectionError, "found 2"):
            exactly_one([{}, {}], "matching Job")


if __name__ == "__main__":
    unittest.main()
