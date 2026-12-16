#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""The shards of quint (fixtures) run each required check once."""

from __future__ import annotations

import io
import subprocess
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import ci_quint_parts  # noqa: E402
import quint_fixture_checks  # noqa: E402
import quint_run_fixtures  # noqa: E402

REQUIRED = (
    "scripts/execution_permit_traces.py --check",
    "scripts/condition_one_clones_sections.py --check",
    "scripts/child_terminated_siblings_traces.py --check",
    "scripts/guardian_delivery_traces.py --check",
    "scripts/test_actor_ref_held_fixtures.py --check",
    "scripts/test_actor_ref_traces.py --check",
    "scripts/quint_run_fixtures.py --check",
    "scripts/mailbox_selection_fixtures.py --check",
    "scripts/boundary_close_traces.py --check",
    "scripts/bounded_death_watch_traces.py --check",
    "scripts/executor_timer_deadline_traces.py --check",
    "scripts/terminate_from_receive_traces.py --check",
    "scripts/actor_system_close_traces.py --check",
    "scripts/fatal_delivery_traces.py --check",
    "scripts/termination_callback_end_traces.py --check",
    "scripts/test_fsm_ref_decision_fixtures.py --check",
    "scripts/test_fsm_ref_receive_traces.py --check",
    "scripts/fsm_timing_traces.py --check",
    "tools/xtask/draft-ready/generate.sh --check",
    "scripts/fsm_timer_boundary_traces.py --check",
    "scripts/test_fsm_ref_traces.py --check",
)


def coverage(checks, shards: int) -> tuple[list[str], list[str]]:
    """The required checks that no shard runs, and those run more than once.

    A command split with --shard=K/N counts as its unsplit command once all N
    of its parts run, each in a shard that exists.
    """
    counts = {command: 0 for command in REQUIRED}
    split: dict[str, list[str]] = {}
    for shard, command in checks:
        if not 1 <= shard <= shards:
            continue
        *rest, last = command
        if last.startswith("--shard="):
            split.setdefault(" ".join(rest), []).append(last.removeprefix("--shard="))
            continue
        line = " ".join(command)
        counts[line] = counts.get(line, 0) + 1
    for line, parts in split.items():
        count = int(parts[0].split("/")[1])
        expected = sorted(f"{k}/{count}" for k in range(1, count + 1))
        if sorted(parts) == expected:
            counts[line] = counts.get(line, 0) + 1
        elif len(parts) > len(set(parts)):
            counts[line] = counts.get(line, 0) + 2
    return sorted(c for c, n in counts.items() if n == 0), sorted(c for c, n in counts.items() if n > 1)


class FixtureShards(unittest.TestCase):
    def test_the_shards_run_each_required_check_once(self):
        self.assertEqual(coverage(quint_fixture_checks.CHECKS, quint_fixture_checks.SHARDS), ([], []))

    def test_a_dropped_or_repeated_check_is_caught(self):
        # Negative controls: the table without one check, with one twice, with half of a split check.
        checks = quint_fixture_checks.CHECKS
        shards = quint_fixture_checks.SHARDS
        dropped = checks[:-1]
        self.assertEqual(coverage(dropped, shards), (["scripts/test_fsm_ref_traces.py --check"], []))
        repeated = (*checks, (1, checks[0][1]))
        self.assertEqual(coverage(repeated, shards), ([], [" ".join(checks[0][1])]))
        half = tuple(entry for entry in checks if entry[1][-1] != "--shard=2/3")
        self.assertEqual(coverage(half, shards), (["scripts/quint_run_fixtures.py --check"], []))
        twice = (*checks, (2, ("scripts/quint_run_fixtures.py", "--check", "--shard=1/3")))
        self.assertEqual(coverage(twice, shards), ([], ["scripts/quint_run_fixtures.py --check"]))
        outside = tuple((shards + 1 if i == 0 else shard, command) for i, (shard, command) in enumerate(checks))
        self.assertEqual(coverage(outside, shards), (["scripts/execution_permit_traces.py --check"], []))

    def test_every_shard_has_a_check_and_the_matrix_names_every_shard(self):
        shards = quint_fixture_checks.SHARDS
        for shard in range(1, shards + 1):
            self.assertTrue(quint_fixture_checks.commands_of(shard), shard)
        fixtures = [entry for entry in ci_quint_parts.matrix_of(["fixtures"])]
        self.assertEqual([(e["shard"], e["shards"]) for e in fixtures], [(k, shards) for k in range(1, shards + 1)])

    def test_the_split_fixture_check_covers_every_fixture_once(self):
        names = list(quint_run_fixtures.load_fixtures())
        self.assertGreater(len(names), 0)
        split = [
            entry[1][-1].removeprefix("--shard=")
            for entry in quint_fixture_checks.CHECKS
            if entry[1][0] == "scripts/quint_run_fixtures.py"
        ]
        parts = [quint_run_fixtures.shard_of(names, shard) for shard in split]
        self.assertTrue(all(parts), split)
        flat = [name for part in parts for name in part]
        self.assertEqual(sorted(flat), sorted(names))
        self.assertEqual(len(flat), len(set(flat)))

    def test_a_bad_shard_of_the_fixture_check_is_refused(self):
        for shard in ("0/2", "3/2", "1", "a/b", "1/0"):
            with self.subTest(shard=shard), self.assertRaises(SystemExit):
                quint_run_fixtures.shard_of(["a", "b"], shard)


class Runner(unittest.TestCase):
    def run_main(self, env, statuses):
        calls = []

        def fake_run(command, cwd, check):
            calls.append(tuple(command[1:]))
            return subprocess.CompletedProcess(command, statuses.get(command[1], 0))

        out = io.StringIO()
        with (
            mock.patch.dict("os.environ", env, clear=True),
            mock.patch.object(quint_fixture_checks.subprocess, "run", side_effect=fake_run),
            redirect_stdout(out),
        ):
            status = quint_fixture_checks.main()
        return status, calls, out.getvalue()

    def test_a_shard_runs_its_checks_only_and_all_of_them_after_a_failure(self):
        first = quint_fixture_checks.commands_of(1)
        status, calls, out = self.run_main({"QUINT_SHARD": "1", "QUINT_SHARDS": "3"}, {first[0][0]: 1})
        self.assertEqual((status, calls), (1, first))
        self.assertIn(f"::error::{' '.join(first[0])} failed", out)
        self.assertIn(f"{' '.join(first[-1])} took ", out)
        for shard in ("2", "3"):
            status, calls, _ = self.run_main({"QUINT_SHARD": shard, "QUINT_SHARDS": "3"}, {})
            self.assertEqual((status, calls), (0, quint_fixture_checks.commands_of(int(shard))))

    def test_a_shard_the_table_does_not_have_is_refused(self):
        for env in (
            {},
            {"QUINT_SHARD": "1"},
            {"QUINT_SHARD": "4", "QUINT_SHARDS": "3"},
            {"QUINT_SHARD": "1", "QUINT_SHARDS": "2"},
            {"QUINT_SHARD": "0", "QUINT_SHARDS": "3"},
        ):
            with self.subTest(env=env), self.assertRaises(SystemExit):
                self.run_main(env, {})


if __name__ == "__main__":
    unittest.main()
