#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""guardian_delivery_traces.py reads specs that exist and names one that does not."""

from __future__ import annotations

import io
import sys
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import guardian_delivery_traces as traces  # noqa: E402


def check() -> tuple[int, str]:
    """The exit code and stderr of `--check`."""
    stderr = io.StringIO()
    with mock.patch.object(sys, "argv", ["guardian_delivery_traces.py", "--check"]), redirect_stderr(stderr):
        return traces.main(), stderr.getvalue()


class GuardianDeliveryTracesTest(unittest.TestCase):
    def test_every_spec_exists_and_holds_each_mutated_text_once(self) -> None:
        for name in traces.RUNS_BY_SPEC:
            source = (traces.ROOT / traces.spec_path(name)).read_text()
            for mutant, (before, _) in traces.MUTANTS_BY_SPEC.get(name, {}).items():
                with self.subTest(spec=name, mutant=mutant):
                    self.assertEqual(source.count(before), 1)

    def test_check_passes_when_the_fixtures_match(self) -> None:
        def committed(spec: str, runs: object, source: str | None = None) -> str:
            name = Path(spec).name.removesuffix("_contract.qnt")
            original = (traces.ROOT / spec).read_text()
            suffix = "".join(
                f"_{mutant}"
                for mutant, (before, after) in traces.MUTANTS_BY_SPEC.get(name, {}).items()
                if source == original.replace(before, after, 1)
            )
            return (traces.ROOT / f"crates/actor/bundle/tests/{name}{suffix}_traces.json").read_text()

        with mock.patch.object(traces, "generate", committed):
            self.assertEqual(check(), (0, ""))

    def test_check_names_a_spec_that_has_moved(self) -> None:
        with (
            mock.patch.object(traces, "SPEC_DIR", "crates/actor/bundle/specs/interface"),
            mock.patch.object(traces, "generate") as generate,
        ):
            code, stderr = check()
        self.assertEqual(code, 1)
        self.assertIn(
            "crates/actor/bundle/specs/interface/user_guardian_supervision_contract.qnt does not exist", stderr
        )
        generate.assert_not_called()


if __name__ == "__main__":
    unittest.main()
