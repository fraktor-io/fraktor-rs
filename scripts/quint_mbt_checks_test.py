#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests that quint (mbt) shards cover every required suite and replay once."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import ci_quint_parts  # noqa: E402
import mbt_test_selection  # noqa: E402
import quint_mbt_checks  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def suite_coverage(shards: int, unsharded_suites) -> tuple[list[str], list[str]]:
    expected = {"fraktor-testkit", "fraktor-actor", *(f"kernel:{k}/{shards}" for k in range(1, shards + 1))}
    counts = {name: 0 for name in expected}
    for k in range(1, shards + 1):
        counts[f"kernel:{k}/{shards}"] += 1
    for owner, _step, cargo_cmd in unsharded_suites:
        if not 1 <= owner <= shards:
            continue
        pkg = cargo_cmd[cargo_cmd.index("-p") + 1]
        counts[pkg] = counts.get(pkg, 0) + 1
    return sorted(k for k, n in counts.items() if n == 0), sorted(k for k, n in counts.items() if n > 1)


def libtest_thread_cap(command) -> int | None:
    start = command.index("cargo")
    args = list(command[command.index("--", start) + 1 :])
    if "--test-threads" not in args:
        return None
    index = args.index("--test-threads")
    return int(args[index + 1]) if index + 1 < len(args) else None


def within_thread_cap(command, limit: int) -> bool:
    cap = libtest_thread_cap(command)
    return cap is not None and 1 <= cap <= limit


class MbtShardsTests(unittest.TestCase):
    def test_shards_match_ci_quint_parts_matrix(self):
        shards = quint_mbt_checks.SHARDS
        mbt = ci_quint_parts.matrix_of(["mbt"])
        self.assertEqual([(e["shard"], e["shards"]) for e in mbt], [(k, shards) for k in range(1, shards + 1)])
        for shard in range(1, shards + 1):
            self.assertTrue(quint_mbt_checks.run_commands_of(shard), shard)

    def test_shards_cover_each_suite_once(self):
        self.assertEqual(suite_coverage(quint_mbt_checks.SHARDS, quint_mbt_checks.UNSHARDED_SUITES), ([], []))

    def test_every_mbt_command_caps_libtest_threads_to_the_runner_budget(self):
        self.assertLessEqual(quint_mbt_checks.MBT_TEST_THREADS, 4)
        for shard in range(1, quint_mbt_checks.SHARDS + 1):
            for command in quint_mbt_checks.run_commands_of(shard):
                with self.subTest(command=command):
                    self.assertEqual(libtest_thread_cap(command), quint_mbt_checks.MBT_TEST_THREADS)
                    self.assertTrue(within_thread_cap(command, 4))
        uncapped = (
            "cargo",
            "test",
            "-p",
            "fraktor-actor",
            "--test",
            "actor_selection_ask_mbt",
            "--",
            "--ignored",
        )
        self.assertIsNone(libtest_thread_cap(uncapped))
        self.assertFalse(within_thread_cap(uncapped, 4))

    def test_negative_controls_catch_dropped_or_duplicated_suites(self):
        shards = quint_mbt_checks.SHARDS
        suites = quint_mbt_checks.UNSHARDED_SUITES
        self.assertEqual(suite_coverage(shards, suites[:-1]), (["fraktor-actor"], []))
        self.assertEqual(suite_coverage(shards, (*suites, suites[0])), ([], ["fraktor-testkit"]))
        out_of_range = ((shards + 1, *suites[0][1:]), *suites[1:])
        self.assertEqual(suite_coverage(shards, out_of_range), (["fraktor-testkit"], []))

    def test_invalid_env_is_rejected(self):
        for env in (
            {},
            {"QUINT_SHARD": "0", "QUINT_SHARDS": "3"},
            {"QUINT_SHARD": "4", "QUINT_SHARDS": "3"},
            {"QUINT_SHARD": "1", "QUINT_SHARDS": "2"},
        ):
            with self.subTest(env=env), self.assertRaises(SystemExit):
                quint_mbt_checks.shard_from_env(env)

    def test_every_registered_quint_replay_belongs_to_one_shard(self):
        replays = [r for r in mbt_test_selection.load_replays(ROOT) if r.job == "quint"]
        self.assertGreater(len(replays), 0)
        kernel_tests = sorted(r.test for r in replays if r.manifest == "tools/kernel-source-tests/Cargo.toml")
        owners_seen: dict[str, list[int]] = {r.replay_id: [] for r in replays}
        for shard in range(1, quint_mbt_checks.SHARDS + 1):
            fake_lists = [
                {
                    "job": "quint",
                    "step": quint_mbt_checks.KERNEL_STEP,
                    "binaries": [
                        {
                            "package": "kernel-source-tests",
                            "manifest": "tools/kernel-source-tests/Cargo.toml",
                            "target": "kernel_source_tests",
                            "shard": [shard, quint_mbt_checks.SHARDS],
                            "shard_pool": kernel_tests,
                            "selected": mbt_test_selection.shard_items(kernel_tests, (shard, quint_mbt_checks.SHARDS)),
                        }
                    ],
                }
            ]
            for r in replays:
                if mbt_test_selection.owned_by_shard(
                    r, fake_lists, (shard, quint_mbt_checks.SHARDS), quint_mbt_checks.UNIT_OWNERS
                ):
                    owners_seen[r.replay_id].append(shard)
        self.assertEqual([rid for rid, owners in owners_seen.items() if len(owners) != 1], [])

    def test_main_runs_shard_commands_and_stops_on_failure(self):
        calls = []

        def fake_run(cmd, **_kwargs):
            calls.append(tuple(cmd[1:]))
            return mock.Mock(returncode=1 if len(calls) == 1 else 0)

        with (
            mock.patch.dict(quint_mbt_checks.os.environ, {"QUINT_SHARD": "1", "QUINT_SHARDS": "3"}, clear=True),
            mock.patch.object(quint_mbt_checks.subprocess, "run", side_effect=fake_run),
        ):
            status = quint_mbt_checks.main([])
        self.assertEqual(status, 1)
        self.assertEqual(calls, [quint_mbt_checks.run_commands_of(1)[0]])

    def test_check_selection_passes_shard_and_unit_owners(self):
        calls = []

        def fake_run(cmd, **_kwargs):
            calls.append(tuple(cmd[1:]))
            return mock.Mock(returncode=0)

        with (
            mock.patch.dict(quint_mbt_checks.os.environ, {"QUINT_SHARD": "3", "QUINT_SHARDS": "3"}, clear=True),
            mock.patch.object(quint_mbt_checks.subprocess, "run", side_effect=fake_run),
        ):
            status = quint_mbt_checks.main(["--check-selection"])
        self.assertEqual(status, 0)
        self.assertEqual(calls, [quint_mbt_checks.check_selection_command(3)])


if __name__ == "__main__":
    unittest.main()
