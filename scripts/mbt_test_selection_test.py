#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests of mbt_test_selection.py on recorded lists and a stand-in cargo."""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mbt_test_selection_build  # noqa: E402
import mbt_registry  # noqa: E402
import mbt_test_selection as selection  # noqa: E402
from mbt_registry_fixture import write_registry  # noqa: E402

SCRIPT = Path(__file__).resolve().parent / "mbt_test_selection.py"
RECEIVE = "crates/fraktor-actor/specs/terminate_from_receive.qnt"
STASH = "crates/fraktor-actor/specs/bounded_stash.qnt"
DISPATCHER_CREATION = "crates/fraktor-actor/specs/dispatcher_creation.qnt"
DISPATCHER_TEST = "dispatcher_creation_racing_host_replays_on_the_execution_context"
STASH_TEST = "kernel::executor::executor_value::tests::bounded_stash_mbt_test::bounded_stash_matches_quint_spec"

REPLAYS = {
    RECEIVE: {
        "terminate-from-receive": {
            "source": "crates/fraktor-actor/tests/terminate_from_receive_replay_test.rs",
            "package": "fraktor-actor",
            "target": "terminate_from_receive_replay_test",
            "test": "terminate_from_receive_replay",
            "job": "check",
            "step": "cargo test",
        }
    },
    STASH: {
        "bounded-stash": {
            "source": "crates/fraktor-actor-kernel/src/kernel/executor/bounded_stash_mbt_test.rs",
            "package": "fraktor-actor",
            "target": "fraktor_actor",
            "test": STASH_TEST,
            "job": "quint",
            "step": "quint-connect MBT",
        }
    },
    DISPATCHER_CREATION: {
        "dispatcher-creation-racing-host": {
            "source": "tools/no-std-reentry-verify/tests/dispatcher_creation_racing_mbt.rs",
            "manifest": "tools/no-std-reentry-verify/Cargo.toml",
            "target": "dispatcher_creation_racing_mbt",
            "test": DISPATCHER_TEST,
            "job": "no-std-reentry",
            "step": "no-std reentry verify (#689)",
        }
    },
}
TARGETS = {"targets": {"bug-708": {"replay": "terminate-from-receive"}}, "retired": {}}


def binary(
    target,
    *,
    mode="normal",
    compiled=(),
    ignored=(),
    selected=None,
    package="fraktor-actor",
    manifest="crates/fraktor-actor/Cargo.toml",
):
    compiled, ignored = sorted(compiled), sorted(ignored)
    if selected is None:
        selected = [t for t in compiled if (t in ignored) == (mode == "ignored")]
    return {
        "package": package,
        "manifest": manifest,
        "target": target,
        "kinds": ["test"],
        "listed": True,
        "mode": mode,
        "compiled": compiled,
        "ignored": ignored,
        "selected": sorted(selected),
    }


def record(job, step, binaries, command=("cargo", "test", "--workspace"), error=None):
    return {"job": job, "step": step, "command": list(command), "error": error, "binaries": binaries}


class CheckTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name) / "repo"
        self.lists = Path(directory.name) / "lists"
        (self.root / "ledger").mkdir(parents=True)
        self.lists.mkdir()
        self.replays = json.loads(json.dumps(REPLAYS))
        write_registry(self.root, mbt_registry.TARGETS_FILE, TARGETS)
        self.count = 0

    def write(self, *records):
        write_registry(self.root, mbt_registry.REPLAYS_FILE, self.replays)
        for item in records:
            self.count += 1
            (self.lists / f"{self.count}.json").write_text(json.dumps(item))

    def check(self, job):
        return selection.check(self.root, job, self.lists)

    def receive_record(self, **kwargs):
        return record("check", "cargo test", [binary("terminate_from_receive_replay_test", **kwargs)])

    def test_selected_in_the_normal_run(self):
        self.write(self.receive_record(compiled=["terminate_from_receive_replay"]))
        failures, known, selected = self.check("check")
        self.assertEqual(failures, [])
        self.assertEqual(known, [])
        self.assertEqual(len(selected), 1)
        self.assertIn("`bug-708`", selected[0])

    def test_a_mutant_replay_names_the_target_it_covers(self):
        targets = {
            "bug-708": {"replay": "normal", "evidence": {"rust": {"target": "bug-708", "replay": "mutant"}}},
            "other": {"replay": "other", "evidence": {"rust": {"target": "bug-708", "replay": "mutant"}}},
        }
        write_registry(self.root, mbt_registry.TARGETS_FILE, {"targets": targets})
        self.assertEqual(selection.targets_by_replay(self.root)["mutant"], ["bug-708"])

    def test_an_ignored_test_in_the_normal_run_fails(self):
        self.write(
            self.receive_record(compiled=["terminate_from_receive_replay"], ignored=["terminate_from_receive_replay"])
        )
        failures, _, _ = self.check("check")
        self.assertEqual(len(failures), 1)
        self.assertIn("#[ignore] で通常の実行から外れる", failures[0])
        self.assertIn("`terminate-from-receive`", failures[0])
        self.assertIn("`bug-708`", failures[0])
        self.assertIn("step `cargo test`", failures[0])

    def test_a_test_a_feature_leaves_out_fails(self):
        self.write(self.receive_record(compiled=["terminate_from_receive_replay_rejects_each_mutant"]))
        failures, _, _ = self.check("check")
        self.assertEqual(len(failures), 1)
        self.assertIn("ビルドに含まれない", failures[0])

    def test_a_target_a_feature_leaves_out_fails(self):
        self.write(record("check", "cargo test", [binary("other_test", compiled=["terminate_from_receive_replay"])]))
        failures, _, _ = self.check("check")
        self.assertEqual(len(failures), 1)
        self.assertIn("target `terminate_from_receive_replay_test` を組まない", failures[0])

    def test_a_missing_list_fails(self):
        self.write()
        failures, _, _ = self.check("check")
        self.assertEqual(len(failures), 1)
        self.assertIn("step `cargo test` の一覧がない", failures[0])

    def test_a_list_of_another_step_does_not_count(self):
        self.write(
            record(
                "check",
                "cargo test (other)",
                [binary("terminate_from_receive_replay_test", compiled=["terminate_from_receive_replay"])],
            )
        )
        failures, _, _ = self.check("check")
        self.assertIn("step `cargo test` の一覧がない", failures[0])

    def test_a_failed_list_fails(self):
        self.write(record("check", "cargo test", [], error="CalledProcessError: cargo failed"))
        failures, _, _ = self.check("check")
        self.assertEqual(len(failures), 1)
        self.assertIn("一覧を取れなかった: CalledProcessError: cargo failed", failures[0])

    def test_the_ignored_run_selects_an_ignored_test(self):
        self.write(
            record(
                "quint",
                "quint-connect MBT",
                [binary("fraktor_actor", mode="ignored", compiled=[STASH_TEST], ignored=[STASH_TEST])],
            )
        )
        failures, _, selected = self.check("quint")
        self.assertEqual(failures, [])
        self.assertEqual(len(selected), 1)

    def test_the_ignored_run_misses_a_test_without_ignore(self):
        self.write(
            record("quint", "quint-connect MBT", [binary("fraktor_actor", mode="ignored", compiled=[STASH_TEST])])
        )
        failures, _, _ = self.check("quint")
        self.assertIn("--ignored の実行で #[ignore] が付いていない", failures[0])

    def test_a_filter_that_leaves_out_the_test_fails(self):
        self.write(
            record(
                "quint",
                "quint-connect MBT",
                [binary("fraktor_actor", mode="ignored", compiled=[STASH_TEST], ignored=[STASH_TEST], selected=[])],
            )
        )
        failures, _, _ = self.check("quint")
        self.assertIn("libtest のフィルタで外れる", failures[0])

    def test_every_command_of_the_step_must_select_the_test(self):
        manifest = {"package": "no-std-reentry-verify", "manifest": "tools/no-std-reentry-verify/Cargo.toml"}
        step = "no-std reentry verify (#689)"
        default = record(
            "no-std-reentry",
            step,
            [binary("dispatcher_creation_racing_mbt", compiled=[DISPATCHER_TEST], **manifest)],
        )
        with_std = record(
            "no-std-reentry",
            step,
            [binary("dispatcher_creation_racing_mbt", compiled=[], **manifest)],
            command=("cargo", "test", "--features", "std"),
        )
        self.write(default, with_std)
        failures, _, _ = self.check("no-std-reentry")
        self.assertEqual(len(failures), 1)
        self.assertIn("`cargo test --features std`: テストがビルドに含まれない", failures[0])

    def test_the_lists_of_other_jobs_are_not_read(self):
        self.write(
            record(
                "quint",
                "cargo test",
                [binary("terminate_from_receive_replay_test", compiled=["terminate_from_receive_replay"])],
            )
        )
        failures, _, _ = self.check("check")
        self.assertIn("一覧がない", failures[0])

    def test_a_known_gap_is_reported_with_its_issue(self):
        self.replays[RECEIVE]["terminate-from-receive"]["selection_tracking_issue"] = 999
        self.write(
            self.receive_record(compiled=["terminate_from_receive_replay"], ignored=["terminate_from_receive_replay"])
        )
        failures, known, _ = self.check("check")
        self.assertEqual(failures, [])
        self.assertIn("追跡 [#999]", known[0])

    def test_a_known_gap_that_is_now_selected_is_reported(self):
        self.replays[RECEIVE]["terminate-from-receive"]["selection_tracking_issue"] = 999
        self.write(self.receive_record(compiled=["terminate_from_receive_replay"]))
        _, known, _ = self.check("check")
        self.assertIn("selection_tracking_issue #999 を外せる", known[0])

    def test_a_replay_of_a_job_without_lists_is_rejected(self):
        self.replays[STASH]["bounded-stash"]["job"] = "windows"
        self.write()
        with self.assertRaisesRegex(ValueError, "windows"):
            self.check("check")

    def test_a_row_without_its_unit_is_rejected(self):
        del self.replays[RECEIVE]["terminate-from-receive"]["package"]
        self.write()
        with self.assertRaisesRegex(ValueError, "package か manifest"):
            self.check("check")

    def test_a_package_filter_leaves_out_the_replays_of_other_packages(self):
        self.write()
        self.assertEqual(selection.check(self.root, "check", self.lists, ["fraktor-testkit"]), ([], [], []))

    def test_a_package_filter_keeps_the_replays_of_its_packages(self):
        self.write()
        failures, _, _ = selection.check(self.root, "check", self.lists, ["fraktor-actor"])
        self.assertEqual(len(failures), 1)
        self.assertIn("step `cargo test` の一覧がない", failures[0])

    def test_a_package_filter_keeps_the_replays_run_by_manifest(self):
        self.write()
        failures, _, _ = selection.check(self.root, "no-std-reentry", self.lists, ["fraktor-testkit"])
        self.assertEqual(len(failures), 1)
        self.assertIn("`dispatcher-creation-racing-host`", failures[0])

    def test_the_command_takes_the_packages_to_check(self):
        self.write()
        command = [
            sys.executable,
            str(SCRIPT),
            "--root",
            str(self.root),
            "--lists",
            str(self.lists),
            "--job",
            "check",
            "check",
        ]
        environment = {**os.environ, "GITHUB_STEP_SUMMARY": ""}
        narrowed = subprocess.run(
            [*command, "--package", "fraktor-testkit"], capture_output=True, text=True, env=environment
        )
        self.assertEqual(narrowed.returncode, 0, narrowed.stderr)
        whole = subprocess.run(
            [*command, "--package", "fraktor-testkit", "--package", "fraktor-actor"],
            capture_output=True,
            text=True,
            env=environment,
        )
        self.assertEqual(whole.returncode, 1)

    def test_the_command_exits_non_zero_on_a_gap(self):
        self.write()
        result = subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "--root",
                str(self.root),
                "--lists",
                str(self.lists),
                "--job",
                "check",
                "check",
            ],
            capture_output=True,
            text=True,
            env={**os.environ, "GITHUB_STEP_SUMMARY": ""},
        )
        self.assertEqual(result.returncode, 1)
        self.assertIn("::error::MBT test selection: 再生 `terminate-from-receive`", result.stderr)

    def test_the_replays_of_the_repository_name_collecting_jobs(self):
        replays = selection.load_replays(selection.ROOT)
        self.assertTrue(replays)
        self.assertEqual({r.job for r in replays} - set(selection.COLLECTING_JOBS), set())


class SplitCommandTests(unittest.TestCase):
    def test_the_positional_test_name_is_the_first_libtest_filter(self):
        cases = {
            ("cargo", "test", "-p", "fraktor-actor", "--lib", "_mbt_test::", "--", "--ignored"): [
                "_mbt_test::",
                "--ignored",
            ],
            ("cargo", "test", "-j", "2", "--features", "std", "replay"): ["replay"],
            ("cargo", "test", "-j2", "--locked", "--manifest-path", "a/Cargo.toml", "--features", "std"): [],
            ("cargo", "test", "-p", "fraktor-actor", "--test", "actor_selection_ask_mbt", "--", "--ignored"): [
                "--ignored"
            ],
            ("cargo", "test", "--package=fraktor-actor", "--workspace"): [],
        }
        for command, libtest in cases.items():
            with self.subTest(command=command):
                cargo_args, libtest_args = selection.split_command(list(command))
                self.assertEqual(libtest_args, libtest)
                self.assertEqual(cargo_args, list(command[2 : command.index("--")] if "--" in command else command[2:]))


FAKE_LIBTEST = textwrap.dedent("""\
    #!{python}
    import sys
    TESTS = {{"replay::normal": False, "replay::slow_mbt_test": True, "other::unit": False}}
    args = [a for a in sys.argv[1:] if a not in ("--list", "--format", "terse")]
    if "--list" not in sys.argv:
        print("running", *sys.argv[1:])
        sys.exit(0)
    ignored = "--ignored" in args
    filters = [a for a in args if not a.startswith("--")]
    for name, is_ignored in TESTS.items():
        if (not ignored or is_ignored) and (not filters or any(f in name for f in filters)):
            print(f"{{name}}: test")
""")

FAKE_CARGO = textwrap.dedent("""\
    #!{python}
    import json, sys
    if "--no-run" not in sys.argv:
        print("cargo ran", *sys.argv[1:])
        sys.exit({status})
    print("Compiling sample", file=sys.stderr)
    if {build_status}:
        print(json.dumps({{"reason": "compiler-message", "message": {{"rendered": "error[E0001]: bad type"}}}}))
        print(json.dumps({{"reason": "compiler-message", "message": {{"message": "unused field", "level": "warning"}}}}))
        print("error: wrapper failed")
        print("warning: retry exhausted", file=sys.stderr)
        for i in range(55):
            print(f"build line {{i}}", file=sys.stderr)
        sys.exit({build_status})
    for target, executable in (("lib_target", "{libtest}"), ("plain", "{plain}")):
        print(json.dumps({{"reason": "compiler-artifact", "manifest_path": "{manifest}",
                          "target": {{"name": target, "kind": ["lib"]}}, "profile": {{"test": True}},
                          "executable": executable}}))
    print(json.dumps({{"reason": "build-finished", "success": True}}))
""")


class RunTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.bin = self.base / "bin"
        self.bin.mkdir()
        self.root = self.base / "repo"
        crate = self.root / "crates/sample"
        crate.mkdir(parents=True)
        (crate / "Cargo.toml").write_text('[package]\nname = "sample"\n\n[[test]]\nname = "plain"\nharness = false\n')
        self.lists = self.base / "lists"

    def install(self, cargo_status=0, build_status=0):
        libtest = self.bin / "libtest"
        libtest.write_text(FAKE_LIBTEST.format(python=sys.executable))
        cargo = self.bin / "cargo"
        cargo.write_text(
            FAKE_CARGO.format(
                python=sys.executable,
                status=cargo_status,
                build_status=build_status,
                libtest=libtest,
                plain=self.bin / "missing",
                manifest=self.root / "crates/sample/Cargo.toml",
            )
        )
        for path in (libtest, cargo):
            path.chmod(0o755)

    def run_wrapped(self, *command):
        return subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "--root",
                str(self.root),
                "--lists",
                str(self.lists),
                "--job",
                "quint",
                "run",
                "--step",
                "mbt",
                "--",
                *command,
            ],
            capture_output=True,
            text=True,
            env={**os.environ, "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}"},
        )

    def only_record(self):
        files = list(self.lists.glob("*.json"))
        self.assertEqual(len(files), 1)
        return json.loads(files[0].read_text())

    def test_the_ignored_run_selects_the_filtered_ignored_tests(self):
        self.install()
        result = self.run_wrapped("cargo", "test", "-p", "sample", "--lib", "--", "_mbt_test", "--ignored")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertIn("cargo ran test -p sample --lib -- _mbt_test --ignored", result.stdout)
        record = self.only_record()
        self.assertIsNone(record["error"])
        self.assertEqual(record["command"], ["cargo", "test", "-p", "sample", "--lib", "--", "_mbt_test", "--ignored"])
        lib, plain = record["binaries"]
        self.assertEqual(
            (lib["package"], lib["manifest"], lib["target"]), ("sample", "crates/sample/Cargo.toml", "lib_target")
        )
        self.assertEqual(lib["mode"], "ignored")
        self.assertEqual(lib["selected"], ["replay::slow_mbt_test"])
        self.assertEqual(lib["compiled"], ["other::unit", "replay::normal", "replay::slow_mbt_test"])
        self.assertEqual(
            plain,
            {
                "package": "sample",
                "manifest": "crates/sample/Cargo.toml",
                "target": "plain",
                "kinds": ["lib"],
                "listed": False,
            },
        )

    def test_the_positional_test_name_filters_the_list(self):
        self.install()
        self.run_wrapped("cargo", "test", "-p", "sample", "--lib", "slow", "--", "--ignored")
        self.assertEqual(self.only_record()["binaries"][0]["selected"], ["replay::slow_mbt_test"])

    def test_a_positional_test_name_that_matches_nothing_selects_nothing(self):
        self.install()
        self.run_wrapped("cargo", "test", "-p", "sample", "--lib", "other::", "--", "--ignored")
        self.assertEqual(self.only_record()["binaries"][0]["selected"], [])

    def test_the_normal_run_leaves_out_ignored_tests(self):
        self.install()
        self.run_wrapped("cargo", "test", "--workspace")
        lib = self.only_record()["binaries"][0]
        self.assertEqual(lib["mode"], "normal")
        self.assertEqual(lib["selected"], ["other::unit", "replay::normal"])

    def test_the_command_status_is_kept(self):
        self.install(cargo_status=3)
        self.assertEqual(self.run_wrapped("cargo", "test").returncode, 3)

    def test_failed_list_build_reports_diagnostics_and_stderr_tail(self):
        self.install(build_status=101)
        result = self.run_wrapped("cargo", "test", "--locked", "--workspace")
        self.assertIn("error[E0001]: bad type", result.stderr)
        self.assertIn("warning: unused field", result.stderr)
        self.assertIn("error: wrapper failed", result.stderr)
        self.assertIn("warning: retry exhausted", result.stderr)
        self.assertNotIn("build line 4\n", result.stderr)
        self.assertIn("build line 5\n", result.stderr)
        self.assertIn("build line 54\n", result.stderr)
        self.assertIn("cargo ran test", result.stdout)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("CalledProcessError", self.only_record()["error"])

    def test_failed_list_build_limits_compiler_diagnostics(self):
        messages = [
            json.dumps({"reason": "compiler-message", "message": {"rendered": f"error: failure {i}"}})
            for i in range(23)
        ]
        with contextlib.redirect_stderr(io.StringIO()) as output:
            mbt_test_selection_build.report_build_failure("\n".join(messages), "")
        expected = [f"error: failure {i}" for i in range(20)]
        self.assertEqual(output.getvalue().splitlines(), [*expected, "... 3 more diagnostics omitted"])

    def test_late_compiler_error_takes_priority_over_warnings(self):
        messages = [
            json.dumps({"reason": "compiler-message", "message": {"level": level, "message": str(i)}})
            for i, level in enumerate(["warning"] * 20 + ["error"])
        ]
        with contextlib.redirect_stderr(io.StringIO()) as output:
            mbt_test_selection_build.report_build_failure("\n".join(messages), "")
        expected = ["error: 20", *(f"warning: {i}" for i in range(19)), "... 1 more diagnostics omitted"]
        self.assertEqual(output.getvalue().splitlines(), expected)

    def test_a_failed_list_is_recorded_and_the_command_still_runs(self):
        self.install()
        (self.bin / "libtest").unlink()
        result = self.run_wrapped("cargo", "test")
        self.assertEqual(result.returncode, 0)
        self.assertIn("cargo ran test", result.stdout)
        self.assertIn("::error::MBT test selection", result.stderr)
        record = self.only_record()
        self.assertEqual(record["binaries"], [])
        self.assertIn("libtest", record["error"])

    def test_sharded_run_records_shard_metadata_and_preserves_option_values(self):
        self.install()
        result = subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "--root",
                str(self.root),
                "--lists",
                str(self.lists),
                "--job",
                "quint",
                "run",
                "--step",
                "mbt",
                "--shard",
                "1/3",
                "--unit-owner",
                "fraktor-testkit=1",
                "--unit-owner",
                "fraktor-actor=3",
                "--",
                "cargo",
                "test",
                "-p",
                "sample",
                "--lib",
                "_mbt_test",
                "--",
                "--ignored",
                "--test-threads",
                "1",
            ],
            capture_output=True,
            text=True,
            env={**os.environ, "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}"},
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(
            "cargo ran test -p sample --lib -- --ignored --test-threads 1 --exact replay::slow_mbt_test", result.stdout
        )
        record = self.only_record()
        self.assertEqual(record["shard"], [1, 3])
        self.assertEqual(record["unit_owners"], {"fraktor-testkit": 1, "fraktor-actor": 3})

    def test_trace_evidence_mode_runs_each_selected_test_with_exact_identity(self):
        log_path = self.base / "invocations.jsonl"
        libtest = self.bin / "libtest"
        libtest.write_text(
            textwrap.dedent(f"""\
                #!{sys.executable}
                import json, os, sys
                TESTS = {{"mod::pos": True, "mod::neg": True, "other::normal": False}}
                args = [a for a in sys.argv[1:] if a not in ("--list", "--format", "terse")]
                if "--list" in sys.argv:
                    ignored = "--ignored" in args
                    filters = [a for a in args if not a.startswith("--")]
                    for name, is_ignored in TESTS.items():
                        if (not ignored or is_ignored) and (not filters or any(f in name for f in filters)):
                            print(f"{{name}}: test")
                    sys.exit(0)
                with open({str(log_path)!r}, "a", encoding="utf-8") as fh:
                    fh.write(json.dumps({{
                        "args": sys.argv[1:],
                        "test_name": os.environ.get("FRAKTOR_MBT_TEST_NAME"),
                        "manifest_dir": os.environ.get("CARGO_MANIFEST_DIR"),
                        "cwd": os.getcwd(),
                    }}) + "\\n")
                if os.environ.get("FAIL_TEST") == os.environ.get("FRAKTOR_MBT_TEST_NAME"):
                    print("boom on stderr", file=sys.stderr)
                    sys.exit(101)
            """)
        )
        cargo = self.bin / "cargo"
        cargo.write_text(
            FAKE_CARGO.format(
                python=sys.executable,
                status=99,
                build_status=0,
                libtest=libtest,
                plain=self.bin / "missing",
                manifest=self.root / "crates/sample/Cargo.toml",
            )
        )
        for path in (libtest, cargo):
            path.chmod(0o755)

        env = {
            **os.environ,
            "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
            "FRAKTOR_MBT_TRACE_EVIDENCE": str(self.base / "evidence.jsonl"),
        }
        result = subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "--root",
                str(self.root),
                "--lists",
                str(self.lists),
                "--job",
                "quint",
                "run",
                "--step",
                "mbt",
                "--",
                "cargo",
                "test",
                "-p",
                "sample",
                "--lib",
                "mod::",
                "--",
                "--ignored",
                "--test-threads",
                "1",
            ],
            capture_output=True,
            text=True,
            env=env,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        records = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(sorted(r["test_name"] for r in records), ["mod::neg", "mod::pos"])
        expected_dir = str((self.root / "crates/sample").resolve())
        for rec in records:
            self.assertEqual(Path(rec["manifest_dir"]).resolve(), Path(expected_dir))
            self.assertEqual(Path(rec["cwd"]).resolve(), Path(expected_dir))
            self.assertEqual(rec["args"], ["--ignored", "--test-threads", "1", "--exact", rec["test_name"]])

        # Failing test propagates non-zero exit code and stderr.
        fail_result = subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "--root",
                str(self.root),
                "--lists",
                str(self.lists),
                "--job",
                "quint",
                "run",
                "--step",
                "mbt",
                "--",
                "cargo",
                "test",
                "-p",
                "sample",
                "--lib",
                "mod::",
                "--",
                "--ignored",
            ],
            capture_output=True,
            text=True,
            env={**env, "FAIL_TEST": "mod::neg"},
        )
        self.assertEqual(fail_result.returncode, 101)
        self.assertIn("test mod::neg ... FAILED", fail_result.stdout)
        self.assertIn("boom on stderr", fail_result.stderr)


class ShardingTests(unittest.TestCase):
    def test_parse_shard_and_unit_owners(self):
        self.assertEqual(selection.parse_shard("2/3"), (2, 3))
        for bad in ("0/3", "4/3", "1/0", "1", "a/b"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                selection.parse_shard(bad)
        self.assertEqual(
            selection.parse_unit_owners(["fraktor-testkit=1", "fraktor-actor=3"]),
            {"fraktor-testkit": 1, "fraktor-actor": 3},
        )
        for bad in ("fraktor-testkit", "=1", "pkg=0", "pkg=abc"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                selection.parse_unit_owners([bad])

    def test_shard_items_partitions_sorted_pool(self):
        pool = ["d", "b", "a", "c", "e"]
        parts = [selection.shard_items(pool, (k, 3)) for k in (1, 2, 3)]
        self.assertEqual(parts, [["a", "d"], ["b", "e"], ["c"]])
        self.assertEqual(sorted(item for part in parts for item in part), sorted(pool))

    def test_sharded_command_replaces_filter_with_exact_names(self):
        cmd = [
            "cargo",
            "test",
            "--locked",
            "--manifest-path",
            "tools/kernel-source-tests/Cargo.toml",
            "--lib",
            "_mbt_test::",
            "--",
            "--ignored",
        ]
        self.assertEqual(
            selection.sharded_command(cmd, ["t1", "t2"]),
            [
                "cargo",
                "test",
                "--locked",
                "--manifest-path",
                "tools/kernel-source-tests/Cargo.toml",
                "--lib",
                "--",
                "--ignored",
                "--exact",
                "t1",
                "t2",
            ],
        )

    def test_sharded_command_preserves_libtest_option_values(self):
        cmd = [
            "cargo",
            "test",
            "--lib",
            "_mbt_test::",
            "--",
            "--ignored",
            "--test-threads",
            "1",
            "--format",
            "terse",
            "--color",
            "never",
            "--logfile",
            "/tmp/libtest.log",
            "--skip",
            "slow_one",
            "--shuffle-seed",
            "42",
            "-Z",
            "unstable-options",
            "--report-time",
            "extra_filter",
            "--exact",
        ]
        self.assertEqual(
            selection.sharded_command(cmd, ["t1", "t2"]),
            [
                "cargo",
                "test",
                "--lib",
                "--",
                "--ignored",
                "--test-threads",
                "1",
                "--format",
                "terse",
                "--color",
                "never",
                "--logfile",
                "/tmp/libtest.log",
                "--skip",
                "slow_one",
                "--shuffle-seed",
                "42",
                "-Z",
                "unstable-options",
                "--report-time",
                "--exact",
                "t1",
                "t2",
            ],
        )
        end_of_opts = ["cargo", "test", "--lib", "--", "--ignored", "--test-threads", "1", "--", "-not-a-flag"]
        self.assertEqual(
            selection.sharded_command(end_of_opts, ["t1"]),
            ["cargo", "test", "--lib", "--", "--ignored", "--test-threads", "1", "--exact", "t1"],
        )

    def test_sharded_check_verifies_owned_replays_and_catches_negative_controls(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            lists = Path(tmp) / "lists"
            (root / "ledger").mkdir(parents=True)
            lists.mkdir()
            replays = {
                STASH: {
                    "kernel-a": {
                        "source": "s.rs",
                        "manifest": "tools/kernel-source-tests/Cargo.toml",
                        "target": "kernel_source_tests",
                        "test": "a_mbt_test::one",
                        "job": "quint",
                        "step": "quint-connect MBT",
                    },
                    "kernel-b": {
                        "source": "s.rs",
                        "manifest": "tools/kernel-source-tests/Cargo.toml",
                        "target": "kernel_source_tests",
                        "test": "b_mbt_test::two",
                        "job": "quint",
                        "step": "quint-connect MBT",
                    },
                    "testkit-r": {
                        "source": "t.rs",
                        "package": "fraktor-testkit",
                        "target": "fraktor_testkit",
                        "test": "tk_mbt_test::one",
                        "job": "quint",
                        "step": "quint-connect MBT",
                    },
                    "actor-r": {
                        "source": "a.rs",
                        "package": "fraktor-actor",
                        "target": "actor_selection_ask_mbt",
                        "test": "ask_one",
                        "job": "quint",
                        "step": "ActorSelection ask and resolve_one MBT",
                    },
                }
            }
            write_registry(root, mbt_registry.REPLAYS_FILE, replays)
            write_registry(root, mbt_registry.TARGETS_FILE, {"targets": {}, "retired": {}})
            pool = ["a_mbt_test::one", "b_mbt_test::two"]
            owners = {"fraktor-testkit": 1, "fraktor-actor": 3}

            # Shard 1 passes when kernel-a and testkit-r are selected.
            (lists / "1.json").write_text(
                json.dumps(
                    record(
                        "quint",
                        "quint-connect MBT",
                        [
                            {
                                **binary(
                                    "kernel_source_tests",
                                    mode="ignored",
                                    compiled=pool,
                                    ignored=pool,
                                    selected=["a_mbt_test::one"],
                                    package="kernel-source-tests",
                                    manifest="tools/kernel-source-tests/Cargo.toml",
                                ),
                                "shard": [1, 3],
                                "shard_pool": pool,
                            },
                            binary(
                                "fraktor_testkit",
                                mode="ignored",
                                compiled=["tk_mbt_test::one"],
                                ignored=["tk_mbt_test::one"],
                                selected=["tk_mbt_test::one"],
                                package="fraktor-testkit",
                                manifest="crates/fraktor-testkit/Cargo.toml",
                            ),
                        ],
                    )
                )
            )
            failures, known, selected = selection.check(root, "quint", lists, shard=(1, 3), unit_owners=owners)
            self.assertEqual((failures, known, len(selected)), ([], [], 2))

            # Negative control 1: dropping kernel-a from shard 1's selected fails shard 1.
            (lists / "1.json").write_text(
                json.dumps(
                    record(
                        "quint",
                        "quint-connect MBT",
                        [
                            {
                                **binary(
                                    "kernel_source_tests",
                                    mode="ignored",
                                    compiled=pool,
                                    ignored=pool,
                                    selected=[],
                                    package="kernel-source-tests",
                                    manifest="tools/kernel-source-tests/Cargo.toml",
                                ),
                                "shard": [1, 3],
                                "shard_pool": pool,
                            },
                            binary(
                                "fraktor_testkit",
                                mode="ignored",
                                compiled=["tk_mbt_test::one"],
                                ignored=["tk_mbt_test::one"],
                                selected=["tk_mbt_test::one"],
                                package="fraktor-testkit",
                                manifest="crates/fraktor-testkit/Cargo.toml",
                            ),
                        ],
                    )
                )
            )
            failures, _, _ = selection.check(root, "quint", lists, shard=(1, 3), unit_owners=owners)
            self.assertEqual(len(failures), 1)
            self.assertIn("kernel-a", failures[0])

            # Negative control 2: missing kernel-b from shard_pool fails even on shard 1.
            (lists / "1.json").write_text(
                json.dumps(
                    record(
                        "quint",
                        "quint-connect MBT",
                        [
                            {
                                **binary(
                                    "kernel_source_tests",
                                    mode="ignored",
                                    compiled=["a_mbt_test::one"],
                                    ignored=["a_mbt_test::one"],
                                    selected=["a_mbt_test::one"],
                                    package="kernel-source-tests",
                                    manifest="tools/kernel-source-tests/Cargo.toml",
                                ),
                                "shard": [1, 3],
                                "shard_pool": ["a_mbt_test::one"],
                            },
                            binary(
                                "fraktor_testkit",
                                mode="ignored",
                                compiled=["tk_mbt_test::one"],
                                ignored=["tk_mbt_test::one"],
                                selected=["tk_mbt_test::one"],
                                package="fraktor-testkit",
                                manifest="crates/fraktor-testkit/Cargo.toml",
                            ),
                        ],
                    )
                )
            )
            failures, _, _ = selection.check(root, "quint", lists, shard=(1, 3), unit_owners=owners)
            self.assertEqual(len(failures), 1)
            self.assertIn("kernel-b", failures[0])

            # Negative control 3: dropping actor-r fails shard 3.
            (lists / "1.json").write_text(
                json.dumps(
                    record(
                        "quint",
                        "quint-connect MBT",
                        [
                            {
                                **binary(
                                    "kernel_source_tests",
                                    mode="ignored",
                                    compiled=pool,
                                    ignored=pool,
                                    selected=[],
                                    package="kernel-source-tests",
                                    manifest="tools/kernel-source-tests/Cargo.toml",
                                ),
                                "shard": [3, 3],
                                "shard_pool": pool,
                            }
                        ],
                    )
                )
            )
            failures, _, _ = selection.check(root, "quint", lists, shard=(3, 3), unit_owners=owners)
            self.assertEqual(len(failures), 1)
            self.assertIn("actor-r", failures[0])


class CheckScopeSplitTests(unittest.TestCase):
    def test_product_and_tools_scopes_partition_all_check_replays(self) -> None:
        check_replays = [r for r in selection.load_replays(selection.ROOT) if r.job == "check"]
        all_ids = {r.replay_id for r in check_replays}
        product_ids = {r.replay_id for r in check_replays if selection.matches_scope(r, "product")}
        tools_ids = {r.replay_id for r in check_replays if selection.matches_scope(r, "tools")}
        self.assertTrue(product_ids, "expected product replays in job check")
        self.assertTrue(tools_ids, "expected tools replays in job check")
        self.assertEqual(product_ids | tools_ids, all_ids)
        self.assertEqual(product_ids & tools_ids, set())

    def test_scope_filters_product_and_tools_independently(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            lists = Path(tmp) / "lists"
            (root / "ledger").mkdir(parents=True)
            lists.mkdir()
            replays = {
                RECEIVE: {
                    "product-replay": {
                        "source": "crates/fraktor-actor/tests/terminate_from_receive_replay_test.rs",
                        "package": "fraktor-actor",
                        "target": "terminate_from_receive_replay_test",
                        "test": "terminate_from_receive_replay",
                        "job": "check",
                        "step": "cargo test",
                    },
                    "tool-replay": {
                        "source": "tools/xtask/xtask/tests/tools_check_mbt.rs",
                        "manifest": "tools/xtask/Cargo.toml",
                        "target": "tools_check_mbt",
                        "test": "replays_tools_check_trace",
                        "job": "check",
                        "step": "Workflow replays",
                    },
                }
            }
            write_registry(root, mbt_registry.REPLAYS_FILE, replays)
            write_registry(root, mbt_registry.TARGETS_FILE, {"targets": {}, "retired": {}})
            # Only product list is present (check-tools was skipped).
            (lists / "1.json").write_text(
                json.dumps(
                    record(
                        "check",
                        "cargo test",
                        [binary("terminate_from_receive_replay_test", compiled=["terminate_from_receive_replay"])],
                    )
                )
            )
            prod_failures, _, prod_selected = selection.check(root, "check", lists, scope="product")
            self.assertEqual(prod_failures, [])
            self.assertEqual(len(prod_selected), 1)
            tools_failures, _, _ = selection.check(root, "check", lists, scope="tools")
            self.assertEqual(len(tools_failures), 1)
            self.assertIn("tool-replay", tools_failures[0])


if __name__ == "__main__":
    unittest.main()
