#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check the report against Git snapshots and temporary deletions."""

import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mbt_registry  # noqa: E402
from mbt_registry_fixture import READERS, read_registry, write_registry  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
REPLAYS = mbt_registry.REPLAYS_FILE
TARGETS = mbt_registry.TARGETS_FILE
RECEIVE_SPEC = "crates/actor/bundle/specs/interface/terminate_from_receive_contract.qnt"
SYSTEM_SPEC = "crates/actor/bundle/specs/system_termination.qnt"
FATAL_SPEC = "crates/actor/kernel/specs/impl/fatal_stop_unwind_impl.qnt"

SYNTHETIC_REPLAYS = {
    SYSTEM_SPEC: {
        "system-termination": {
            "source": "crates/actor/bundle/tests/system_termination_mbt_test.rs",
            "package": "fraktor-actor",
            "target": "system_termination_mbt_test",
            "test": "system_termination_runs_replay_on_the_system",
            "job": "check",
            "step": "cargo test",
            "fixture": "crates/actor/bundle/tests/system_termination_traces.json",
            "generator": "scripts/quint_run_fixtures.py",
        }
    },
    RECEIVE_SPEC: {
        "terminate-from-receive": {
            "source": "crates/actor/bundle/tests/terminate_from_receive_replay_test.rs",
            "package": "fraktor-actor",
            "target": "terminate_from_receive_replay_test",
            "test": "terminate_from_receive_replay",
            "job": "check",
            "step": "cargo test",
            "fixture": "crates/actor/bundle/tests/terminate_from_receive_traces.json",
            "generator": "scripts/terminate_from_receive_traces.py",
        }
    },
}

SYNTHETIC_TARGETS = {
    "targets": {
        "bug-634": {
            "issue": 634,
            "tracking_issue": 882,
            "behavior": "/system が終了フックを待つ間も StopChild を処理する",
            "spec": SYSTEM_SPEC,
            "module": "system_termination",
            "run": "stopChildWhileWaitingForHooksTest",
            "replay": "system-termination",
        },
        "bug-708": {
            "issue": 708,
            "behavior": "受信中に terminate を呼ぶと、受信が戻ってから post_stop が実行される",
            "spec": RECEIVE_SPEC,
            "module": "terminate_from_receive",
            "run": "terminateFromReceiveTest",
            "replay": "terminate-from-receive",
        },
    },
    "retired": {},
}


def git(root, *args):
    return subprocess.check_output(["git", "-C", str(root), *args], text=True)


def write_text(root, rel_path, content):
    destination = root / rel_path
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(content, encoding="utf-8")


def commit_all(root, message):
    git(root, "add", "-A")
    git(
        root,
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.invalid",
        "-c",
        "commit.gpgsign=false",
        "commit",
        "-qm",
        message,
    )
    return git(root, "rev-parse", "HEAD").strip()


def write_minimal_workspace(
    root,
    members=(
        ("fraktor-actor", "crates/actor/bundle"),
        ("fraktor-actor-kernel", "crates/actor/kernel"),
    ),
):
    write_text(
        root,
        "Cargo.toml",
        "[workspace]\nmembers = [\n" + "".join(f'  "{rel}",\n' for _, rel in members) + ']\nresolver = "2"\n',
    )
    for name, rel in members:
        write_text(root, f"{rel}/Cargo.toml", f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2021"\n')
        write_text(root, f"{rel}/src/lib.rs", "")


def build_history_fixture(root):
    git(root, "init", "-q", "-b", "main")
    write_minimal_workspace(root)
    sys_row = SYNTHETIC_REPLAYS[SYSTEM_SPEC]["system-termination"]
    write_text(root, SYSTEM_SPEC, "module system_termination {\n  run otherTest = true\n}\n")
    write_text(root, sys_row["source"], "#[test]\nfn system_termination_runs_replay_on_the_system() {}\n")
    write_text(root, sys_row["fixture"], "{}\n")
    commit_all(root, "before pr 820")

    rcv_row = SYNTHETIC_REPLAYS[RECEIVE_SPEC]["terminate-from-receive"]
    write_text(root, RECEIVE_SPEC, "module terminate_from_receive {\n  run terminateFromReceiveTest = true\n}\n")
    write_text(root, rcv_row["source"], "#[test]\nfn terminate_from_receive_replay() {}\n")
    write_text(root, rcv_row["fixture"], '{"terminateFromReceiveTest": []}\n')
    pr_820 = commit_all(root, "pr 820 adds terminate_from_receive")

    write_registry(root, REPLAYS, SYNTHETIC_REPLAYS)
    write_registry(root, TARGETS, SYNTHETIC_TARGETS)
    report_intro = commit_all(root, "report intro adds registries")
    return pr_820, report_intro


class ReportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cls.history_root = Path(directory.name)
        cls.pr_820, cls.report_intro = build_history_fixture(cls.history_root)

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        write_minimal_workspace(self.root)
        (self.root / "ledger").mkdir()
        for path in (REPLAYS, TARGETS):
            self.copy_input(path, self.report_intro)

    def report(self, *args):
        command = [sys.executable, str(ROOT / "scripts/report_qnt_gaps.py"), "--root", str(self.root), *args]
        return subprocess.check_output(command, text=True)

    def copy_input(self, path, ref, source_root=None):
        repo = source_root or self.history_root
        if path in READERS:
            write_registry(self.root, path, READERS[path](mbt_registry.GitTree(repo, ref)))
            return
        destination = self.root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(git(repo, "show", f"{ref}:{path}"), encoding="utf-8")

    def copy_replay(self, spec, ref, source_root=None):
        replays = read_registry(self.root, REPLAYS)[spec]
        self.copy_input(spec, ref, source_root=source_root)
        for row in replays.values():
            self.copy_input(row["source"], ref, source_root=source_root)
            if "fixture" in row:
                self.copy_input(row["fixture"], ref, source_root=source_root)

    def edit_json(self, path, edit):
        value = read_registry(self.root, path)
        edit(value)
        write_registry(self.root, path, value)

    def test_before_and_after_pr_820(self):
        before = git(self.history_root, "ls-tree", "--name-only", "-r", f"{self.pr_820}^", "--", RECEIVE_SPEC)
        self.assertEqual(before, "")
        self.copy_replay(SYSTEM_SPEC, f"{self.pr_820}^")
        self.edit_json(REPLAYS, lambda replays: replays.pop(RECEIVE_SPEC))
        report = self.report()
        self.assertIn(f"## 期待する .qnt の欠落 (1)\n\n- `bug-708` (#708) `{RECEIVE_SPEC}`", report)

        self.copy_input(REPLAYS, self.report_intro)
        self.copy_replay(RECEIVE_SPEC, self.pr_820)
        self.edit_json(REPLAYS, lambda replays: replays.pop(RECEIVE_SPEC))
        report = self.report()
        self.assertIn(f"## 未登録の .qnt (1)\n\n- `{RECEIVE_SPEC}`", report)
        self.assertIn("対応表に仕様の登録がない", report)
        self.copy_input(REPLAYS, self.report_intro)
        self.edit_json(
            REPLAYS,
            lambda replays: replays.update({RECEIVE_SPEC: {"renamed": next(iter(replays[RECEIVE_SPEC].values()))}}),
        )
        self.assertIn("対応表に再生 ID `terminate-from-receive` がない", self.report())
        self.copy_input(REPLAYS, self.report_intro)
        report = self.report()
        self.assertIn("## 期待する .qnt の欠落 (0)", report)
        self.assertIn("## 照合済みの対象 (1)\n\n- `bug-708`", report)

    def test_removing_spec_and_its_replay_row_leaves_target_gap(self):
        self.copy_replay(SYSTEM_SPEC, self.report_intro)
        report = self.report()
        self.assertIn("## 期待する run の欠落 (1)\n\n- `bug-634` (#634)", report)
        self.assertIn("追跡 [#882]", report)

        (self.root / SYSTEM_SPEC).unlink()
        self.edit_json(REPLAYS, lambda replays: replays.pop(SYSTEM_SPEC))
        report = self.report()
        self.assertIn("## 未登録の .qnt (0)", report)
        self.assertIn("## 期待する .qnt の欠落 (2)\n\n- `bug-634` (#634)", report)

    def test_two_level_layout_discovers_specs_and_fails_on_zero_or_hidden_crate(self):
        with tempfile.TemporaryDirectory() as tmp:
            two = Path(tmp)
            write_minimal_workspace(two, (("fraktor-actor", "crates/actor/bundle"),))
            spec_rel = "crates/actor/bundle/specs/sample.qnt"
            write_text(two, spec_rel, "module sample {\n  run okTest = true\n}\n")
            write_registry(two, REPLAYS, {})
            write_registry(two, TARGETS, {"targets": {}, "retired": {}})
            proc = subprocess.run(
                [sys.executable, str(ROOT / "scripts/report_qnt_gaps.py"), "--root", str(two)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn(f"## 未登録の .qnt (1)\n\n- `{spec_rel}`", proc.stdout)

            # Hidden crate fails and names the unregistered manifest.
            write_text(
                two,
                "crates/stream/kernel/Cargo.toml",
                '[package]\nname = "fraktor-stream-kernel"\nversion = "0.1.0"\nedition = "2021"\n',
            )
            write_text(two, "crates/stream/kernel/src/lib.rs", "")
            proc_hidden = subprocess.run(
                [sys.executable, str(ROOT / "scripts/report_qnt_gaps.py"), "--root", str(two)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(proc_hidden.returncode, 0)
            self.assertIn("crates/stream/kernel/Cargo.toml", proc_hidden.stderr)

            # Zero crates fails instead of returning an empty report.
            shutil.rmtree(two / "crates")
            write_text(two, "Cargo.toml", '[workspace]\nmembers = []\nresolver = "2"\n')
            proc_zero = subprocess.run(
                [sys.executable, str(ROOT / "scripts/report_qnt_gaps.py"), "--root", str(two)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(proc_zero.returncode, 0)
            self.assertIn("no workspace crates found", proc_zero.stderr)

    def test_removing_target_shows_previous_row_and_reason(self):
        git(self.root, "init", "-q")
        git(self.root, "add", mbt_registry.TARGETS_DIR)
        git(
            self.root,
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-qm",
            "baseline",
        )
        self.edit_json(TARGETS, lambda doc: doc["targets"].pop("bug-708"))
        self.assertIn("理由未記載", self.report("--base", "HEAD"))

        self.edit_json(TARGETS, lambda doc: doc["retired"].update({"bug-708": "#708 の対象を別の run へ移管"}))
        report = self.report("--base", "HEAD")
        self.assertIn("## 対象行の削除 (1)\n\n- `bug-708` (#708)", report)
        self.assertIn(f"`{RECEIVE_SPEC}`", report)
        self.assertIn("#708 の対象を別の run へ移管", report)

    def test_comment_and_other_module_do_not_supply_a_run(self):
        self.copy_replay(SYSTEM_SPEC, self.report_intro)
        source = self.root / SYSTEM_SPEC
        source.write_text(
            "module system_termination {\n"
            "  /*\n    run stopChildWhileWaitingForHooksTest = true\n  */\n"
            '  val text = "} run stopChildWhileWaitingForHooksTest = true"\n'
            "}\nmodule other {\n  run stopChildWhileWaitingForHooksTest = true\n}\n",
            encoding="utf-8",
        )
        self.assertIn("## 期待する run の欠落 (1)\n\n- `bug-634`", self.report())

    def test_seeded_replay_needs_reach_evidence_and_bounds(self):
        replay = "fatal-stop-unwind-runs"
        row = dict(mbt_registry.load_replays(mbt_registry.GitTree(ROOT, "HEAD"))[FATAL_SPEC][replay])
        row.pop("fixture", None)
        self.edit_json(REPLAYS, lambda rows: rows.update({FATAL_SPEC: {replay: row}}))
        target = {
            "issue": 983,
            "behavior": "致命停止後の巻き戻りでも印が残り次の駆動で終了する",
            "spec": FATAL_SPEC,
            "module": "fatal_stop_unwind",
            "replay": replay,
            "evidence": {
                "operation": "致命の印が付いた状態で巻き戻り、次の駆動を実行する",
                "observation": "2 回目の駆動で boundary が閉じて終了する",
                "reach": {
                    "detail": "Rust の再生が到達回数を数え、0 なら失敗する",
                    "url": "https://github.com/fraktor-io/fraktor-rs/actions/runs/47559449082/job/145797078244",
                    "seed": "0x2a06",
                    "samples": 100,
                    "steps": 30,
                },
            },
        }
        self.edit_json(TARGETS, lambda doc: doc.update(targets={"bug-983-seeded": target}))
        self.copy_replay(FATAL_SPEC, "HEAD", source_root=ROOT)
        self.assertIn("到達（記録あり）", self.report())

        self.edit_json(TARGETS, lambda doc: doc["targets"]["bug-983-seeded"]["evidence"]["reach"].pop("steps"))
        self.assertIn("到達（未充足）乱択の seed、試行数、最大ステップ数か固定トレースがない", self.report())


class EvidencePolicyTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        write_minimal_workspace(self.root)
        target = read_registry(ROOT, TARGETS)["targets"]["bug-983"]
        entries = read_registry(ROOT, REPLAYS)[FATAL_SPEC]
        replay_ids = (target["replay"], target["evidence"]["rust"]["replay"])
        self.replays = {FATAL_SPEC: {replay_id: entries[replay_id] for replay_id in replay_ids}}
        self.targets = {
            "bug-983-pending": {
                "issue": 983,
                "tracking_issue": 1088,
                "behavior": "未到達の経路を保留として記録する",
                "spec": FATAL_SPEC,
                "module": "fatal_stop_unwind",
                "run": "endsWithoutPanicTest",
                "replay": "fatal-stop-unwind-runs",
                "evidence": {"pending": {"reach": "#1091 の公開 API の試験は二段目に到達しなかった"}},
            }
        }
        self.write(REPLAYS, self.replays)
        self.write_targets()
        self.copy_file(FATAL_SPEC)
        for entry in self.replays[FATAL_SPEC].values():
            self.copy_file(entry["source"])
            self.copy_file(entry["fixture"])
        git(self.root, "init", "-q")
        self.base = self.snapshot()
        self.targets["bug-983"] = target

    def write(self, path, value):
        if path in READERS:
            write_registry(self.root, path, value)
            return
        destination = self.root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(json.dumps(value), encoding="utf-8")

    def write_targets(self):
        self.write(TARGETS, {"targets": self.targets, "retired": {}})

    def copy_file(self, path):
        destination = self.root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / path, destination)

    def snapshot(self):
        git(self.root, "add", ".")
        git(
            self.root,
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-qm",
            "baseline",
        )
        return git(self.root, "rev-parse", "HEAD").strip()

    def report(self, *args):
        self.write_targets()
        command = [
            sys.executable,
            str(ROOT / "scripts/report_qnt_gaps.py"),
            "--root",
            str(self.root),
            "--base",
            self.base,
        ]
        return subprocess.run([*command, *args], capture_output=True, text=True)

    def test_new_evidence_passes_and_old_gap_is_reported(self):
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("## 基点からある未充足 (1)\n\n- `bug-983-pending`", result.stdout)
        self.assertIn("二段目に到達しなかった", result.stdout)
        for label in ("到達", "Quint の変異検出", "Rust の変異拒否", "修正前の失敗"):
            self.assertIn(f"{label}（記録あり）", result.stdout)

    def test_reusing_a_control_from_another_target_fails(self):
        evidence = self.targets["bug-983"]["evidence"]
        evidence["rust"]["target"] = "bug-983-pending"
        self.targets["bug-983"]["tracking_issue"] = 1088
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("Rust の変異拒否（未充足）対象 `bug-983-pending` の証跡", result.stdout)
        self.assertEqual(self.report().returncode, 0)

    def test_missing_reach_or_seed_fails(self):
        target = self.targets["bug-983"]
        reach = target["evidence"].pop("reach")
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("経路に到達した記録がない", result.stdout)

        target.pop("run")
        target["evidence"]["reach"] = reach
        replay = self.replays[FATAL_SPEC][target["replay"]]
        replay.pop("fixture")
        self.write(REPLAYS, self.replays)
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("乱択の seed、試行数、最大ステップ数か固定トレースがない", result.stdout)

    def test_loss_of_a_run_is_detected_against_the_base_files(self):
        self.write_targets()
        self.base = self.snapshot()
        spec = self.root / FATAL_SPEC
        spec.write_text(spec.read_text().replace("run unwindBugLeavesTheEndOpenTest", "run renamedMutantTest"))
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("## 必須化候補で未充足の証跡 (1)\n\n- `bug-983`", result.stdout)

    def test_explicit_fixture_key_can_differ_from_the_named_run(self):
        target = self.targets["bug-983"]
        replay = self.replays[FATAL_SPEC][target["replay"]]
        fixture = json.loads((self.root / replay["fixture"]).read_text())
        fixture["scenarioTrace"] = fixture.pop(target["run"])
        self.write(replay["fixture"], fixture)
        target["evidence"]["reach"]["fixture_key"] = "scenarioTrace"
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_new_trace_key_makes_old_missing_evidence_required(self):
        target = self.targets["bug-983"]
        target["tracking_issue"] = 923
        evidence = target["evidence"]
        evidence.pop("quint")
        evidence.pop("rust")
        self.write_targets()
        self.base = self.snapshot()
        evidence["reach"]["fixture_key"] = target["run"]
        self.assertEqual(self.report("--enforce").returncode, 0)

        evidence["reach"]["fixture_key"] = "endsWithoutPanicTest"
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("## 必須化候補で未充足の証跡 (1)\n\n- `bug-983`", result.stdout)

    def test_losing_the_spec_is_new_even_when_evidence_was_missing(self):
        self.targets.pop("bug-983-pending")
        target = self.targets["bug-983"]
        target.pop("evidence")
        target["tracking_issue"] = 923
        self.write_targets()
        self.base = self.snapshot()
        self.assertEqual(self.report("--enforce").returncode, 0)
        (self.root / FATAL_SPEC).unlink()
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("## 必須化候補で未充足の証跡 (1)\n\n- `bug-983`", result.stdout)

    def test_before_fix_can_be_pending_with_a_reason_and_tracking_issue(self):
        target = self.targets["bug-983"]
        target["evidence"].pop("before_fix")
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        target["tracking_issue"] = 923
        target["evidence"]["pending"] = {"before_fix": "修正前の実装の実測待ち"}
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_before_fix_can_be_a_negative_control_that_states_the_old_behavior(self):
        target = self.targets["bug-983"]
        mutant = target["evidence"]["rust"]
        before_fix = {
            "target": "bug-983",
            "replay": mutant["replay"],
            "fixture_key": mutant["fixture_key"],
            "detail": "修正前の読み取りの拒否を表す変異を退けた",
            "url": mutant["url"],
        }
        target["evidence"]["before_fix"] = before_fix
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(f"修正前の失敗（記録あり）負の対照 `{mutant['replay']}` で示す。", result.stdout)

        before_fix["fixture_key"] = "anotherFixtureKeyTest"
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("同じ対象の Rust の変異拒否に記録した負の対照でなければならない", result.stdout)

        positive = dict(self.replays[FATAL_SPEC][target["replay"]])
        self.replays[FATAL_SPEC]["fatal-stop-unwind-another-positive"] = positive
        self.write(REPLAYS, self.replays)
        before_fix["fixture_key"] = target["run"]
        for replay in (target["replay"], "fatal-stop-unwind-another-positive"):
            before_fix["replay"] = replay
            result = self.report("--enforce")
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("同じ対象の Rust の変異拒否に記録した負の対照でなければならない", result.stdout)

        before_fix["commit"] = "0" * 40
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("同じ対象の Rust の変異拒否に記録した負の対照でなければならない", result.stdout)
        before_fix.pop("commit")
        before_fix.pop("fixture_key")

        before_fix.pop("replay")
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("負の対照の再生 ID が必要", result.stdout)

    def test_losing_the_pending_red_reason_or_tracking_issue_fails(self):
        target = self.targets["bug-983"]
        target["evidence"].pop("before_fix")
        target["tracking_issue"] = 923
        pending = {"before_fix": "修正前の実装の実測待ち"}
        target["evidence"]["pending"] = pending
        self.write_targets()
        self.base = self.snapshot()
        self.assertEqual(self.report("--enforce").returncode, 0)

        target["evidence"].pop("pending")
        self.assertEqual(self.report("--enforce").returncode, 1)
        target["evidence"]["pending"] = pending
        target.pop("tracking_issue")
        self.assertEqual(self.report("--enforce").returncode, 1)

    def test_positive_and_negative_replays_must_each_be_selected(self):
        selected = [row["test"] for row in self.replays[FATAL_SPEC].values()]
        binary = {
            "target": "kernel_source_tests",
            "manifest": "tools/kernel-source-tests/Cargo.toml",
            "listed": True,
            "mode": "normal",
            "selected": selected,
            "compiled": selected,
            "ignored": [],
        }
        record = {
            "job": "kernel-no-std",
            "step": "kernel unit tests with the blocking waits (#950)",
            "command": ["cargo", "test"],
            "error": None,
            "binaries": [binary],
        }
        lists = str(self.root / "lists")
        args = ("--enforce", "--selection-job", "kernel-no-std", "--lists", lists)
        gate = [
            sys.executable,
            str(ROOT / "scripts/mbt_test_selection.py"),
            "--root",
            str(self.root),
            "--job",
            "kernel-no-std",
            "--lists",
            lists,
            "check",
        ]
        self.write("lists/default.json", record)
        record["command"] = ["cargo", "test", "--features", "std"]
        for missing in [None, *selected]:
            with self.subTest(missing=missing):
                binary["selected"] = [test for test in selected if test != missing]
                self.write("lists/std.json", record)
                result = self.report(*args)
                self.assertEqual(result.returncode, int(missing is not None), result.stdout + result.stderr)
                gate_result = subprocess.run(gate, capture_output=True, text=True)
                self.assertEqual(
                    gate_result.returncode, int(missing is not None), gate_result.stdout + gate_result.stderr
                )
                if missing is not None:
                    self.assertIn("libtest のフィルタで外れる", result.stdout)
                    self.assertIn(f"`{missing}`。`cargo test --features std`", gate_result.stderr)

    def test_sharded_quint_selection_checks_only_owned_replays(self):
        self.replays[FATAL_SPEC] = {
            "kernel-a": {
                "source": "tools/kernel-source-tests/src/a.rs",
                "manifest": "tools/kernel-source-tests/Cargo.toml",
                "target": "kernel_source_tests",
                "test": "a_mbt_test::one",
                "job": "quint",
                "step": "quint-connect MBT",
            },
            "kernel-b": {
                "source": "tools/kernel-source-tests/src/b.rs",
                "manifest": "tools/kernel-source-tests/Cargo.toml",
                "target": "kernel_source_tests",
                "test": "b_mbt_test::two",
                "job": "quint",
                "step": "quint-connect MBT",
            },
            "testkit-r": {
                "source": "crates/actor/testkit/src/t.rs",
                "package": "fraktor-testkit",
                "target": "fraktor_testkit",
                "test": "tk_mbt_test::one",
                "job": "quint",
                "step": "quint-connect MBT",
            },
            "actor-r": {
                "source": "crates/actor/bundle/tests/actor_selection_ask_mbt.rs",
                "package": "fraktor-actor",
                "target": "actor_selection_ask_mbt",
                "test": "ask_one",
                "job": "quint",
                "step": "ActorSelection ask and resolve_one MBT",
            },
        }
        self.write(REPLAYS, self.replays)
        self.targets = {
            f"t-{rid}": {
                "issue": 168,
                "behavior": f"replay {rid}",
                "spec": FATAL_SPEC,
                "module": "fatal_stop_unwind",
                "replay": rid,
            }
            for rid in self.replays[FATAL_SPEC]
        }
        pool = ["a_mbt_test::one", "b_mbt_test::two"]
        owners = {"fraktor-testkit": 1, "fraktor-actor": 3}

        def write_shard_lists(shard_num, *, selected_kernel, shard_pool=pool, include_testkit=None, include_actor=None):
            lists_dir = self.root / f"lists-shard-{shard_num}"
            if lists_dir.exists():
                shutil.rmtree(lists_dir)
            kernel_rec = {
                "job": "quint",
                "step": "quint-connect MBT",
                "command": ["cargo", "test"],
                "error": None,
                "shard": [shard_num, 3],
                "unit_owners": owners,
                "binaries": [
                    {
                        "package": "kernel-source-tests",
                        "manifest": "tools/kernel-source-tests/Cargo.toml",
                        "target": "kernel_source_tests",
                        "listed": True,
                        "mode": "ignored",
                        "compiled": shard_pool,
                        "ignored": shard_pool,
                        "shard": [shard_num, 3],
                        "shard_pool": shard_pool,
                        "selected": selected_kernel,
                    }
                ],
            }
            self.write(f"lists-shard-{shard_num}/kernel.json", kernel_rec)
            if include_testkit is None:
                include_testkit = shard_num == 1
            if include_testkit:
                self.write(
                    f"lists-shard-{shard_num}/testkit.json",
                    {
                        "job": "quint",
                        "step": "quint-connect MBT",
                        "command": ["cargo", "test", "-p", "fraktor-testkit"],
                        "error": None,
                        "binaries": [
                            {
                                "package": "fraktor-testkit",
                                "manifest": "crates/actor/testkit/Cargo.toml",
                                "target": "fraktor_testkit",
                                "listed": True,
                                "mode": "ignored",
                                "compiled": ["tk_mbt_test::one"],
                                "ignored": ["tk_mbt_test::one"],
                                "selected": ["tk_mbt_test::one"],
                            }
                        ],
                    },
                )
            if include_actor is None:
                include_actor = shard_num == 3
            if include_actor:
                self.write(
                    f"lists-shard-{shard_num}/actor.json",
                    {
                        "job": "quint",
                        "step": "ActorSelection ask and resolve_one MBT",
                        "command": ["cargo", "test", "-p", "fraktor-actor"],
                        "error": None,
                        "binaries": [
                            {
                                "package": "fraktor-actor",
                                "manifest": "crates/actor/bundle/Cargo.toml",
                                "target": "actor_selection_ask_mbt",
                                "listed": True,
                                "mode": "ignored",
                                "compiled": ["ask_one"],
                                "ignored": ["ask_one"],
                                "selected": ["ask_one"],
                            }
                        ],
                    },
                )
            return str(lists_dir)

        for shard_num, expected_kernel in ((1, ["a_mbt_test::one"]), (2, ["b_mbt_test::two"]), (3, [])):
            with self.subTest(shard=shard_num):
                lists_dir = write_shard_lists(shard_num, selected_kernel=expected_kernel)
                result = self.report("--enforce", "--selection-job", "quint", "--lists", lists_dir)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn("## 必須化候補で選ばれない再生 (0)", result.stdout)

        # Negative control 1: dropping an owned kernel replay fails shard 1.
        lists_dir = write_shard_lists(1, selected_kernel=[])
        result = self.report("--enforce", "--selection-job", "quint", "--lists", lists_dir)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("`kernel-a`", result.stdout)

        # Negative control 2: missing a kernel replay from shard_pool fails shard 1.
        lists_dir = write_shard_lists(1, selected_kernel=["a_mbt_test::one"], shard_pool=["a_mbt_test::one"])
        result = self.report("--enforce", "--selection-job", "quint", "--lists", lists_dir)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("`kernel-b`", result.stdout)

        # Negative control 3: dropping an owned unsharded suite fails shard 3.
        lists_dir = write_shard_lists(3, selected_kernel=[], include_actor=False)
        result = self.report("--enforce", "--selection-job", "quint", "--lists", lists_dir)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("`actor-r`", result.stdout)

    def test_pr_time_pending_evidence_passes_and_rejects_regression_or_missing_structure(self):
        target = self.targets["bug-983"]
        orig = json.loads(json.dumps(target["evidence"]))
        target["evidence"] = {
            "operation": target["evidence"]["operation"],
            "observation": target["evidence"]["observation"],
            "pending": {
                "reach": "CI URL はマージ後に埋める",
                "quint": "CI URL はマージ後に埋める",
                "rust": "CI URL はマージ後に埋める",
                "before_fix": "CI URL はマージ後に埋める",
            },
        }
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

        # Missing operation/observation still fails even with pending, and detail marks 未充足
        op = target["evidence"].pop("operation")
        missing_op = self.report("--enforce")
        self.assertEqual(missing_op.returncode, 1)
        self.assertNotIn("（未測）", missing_op.stdout)
        target["evidence"]["operation"] = op

        # Missing .qnt structure still fails even with pending, and detail marks 未充足
        saved_run = target["run"]
        target["run"] = "noSuchRunTest"
        missing_run = self.report("--enforce")
        self.assertEqual(missing_run.returncode, 1)
        self.assertNotIn("（未測）", missing_run.stdout)
        target["run"] = saved_run

        # Once required evidence URLs are filled without tracking_issue, pending before_fix must fail
        self.write_targets()
        self.base = self.snapshot()
        target["evidence"]["reach"] = orig["reach"]
        target["evidence"]["quint"] = orig["quint"]
        target["evidence"]["rust"] = orig["rust"]
        target["evidence"]["pending"] = {"before_fix": "まだ未測"}
        filled = self.report("--enforce")
        self.assertEqual(filled.returncode, 1, filled.stdout + filled.stderr)
        self.assertIn("修正前の失敗の証跡か、未測の理由と追跡先が必要", filled.stdout)

    def test_regressing_recorded_ci_url_to_pending_fails(self):
        self.write_targets()
        self.base = self.snapshot()
        target = self.targets["bug-983"]
        target["evidence"].pop("reach")
        target["evidence"]["pending"] = {"reach": "URL を消して pending に戻す後退"}
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)

    def test_prefer_merge_parent_uses_first_parent_on_test_merge(self):
        # Simulate a stale event base SHA while main advanced with a tracked gap target
        stale_base = self.base
        target = self.targets["bug-983"]
        target["evidence"].pop("reach")
        target["tracking_issue"] = 923
        self.write_targets()
        main_with_gap = self.snapshot()
        git(self.root, "checkout", "-q", "-b", "topic", stale_base)
        self.write("README_TOPIC.txt", "topic change\n")
        topic_head = self.snapshot()
        git(self.root, "checkout", "-q", main_with_gap)
        git(
            self.root,
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "merge",
            "--no-ff",
            "-qm",
            "test merge",
            topic_head,
        )
        # Without --prefer-merge-parent against stale_base, bug-430 looks newly added and fails
        stale = subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts/report_qnt_gaps.py"),
                "--root",
                str(self.root),
                "--base",
                stale_base,
                "--enforce",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(stale.returncode, 1, stale.stdout + stale.stderr)
        # With --prefer-merge-parent, HEAD^1 (main_with_gap) is used and tracked baseline gap passes
        merged = subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts/report_qnt_gaps.py"),
                "--root",
                str(self.root),
                "--base",
                stale_base,
                "--prefer-merge-parent",
                "--enforce",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(merged.returncode, 0, merged.stdout + merged.stderr)
        self.assertIn(main_with_gap, merged.stdout)

    def test_discover_crate_specs_finds_nested_kind_subdirs_and_skips_hidden(self):
        import report_qnt_gaps

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_minimal_workspace(root, members=(("fraktor-actor-kernel", "crates/actor/kernel"),))
            write_text(root, "crates/actor/kernel/specs/interface/a_contract.qnt", "module a {}\n")
            write_text(root, "crates/actor/kernel/specs/impl/b_impl.qnt", "module b {}\n")
            write_text(root, "crates/actor/kernel/specs/.hidden/skip.qnt", "module s {}\n")
            discovered = report_qnt_gaps.discover_crate_specs(root)
            self.assertEqual(
                sorted(discovered.keys()),
                [
                    "crates/actor/kernel/specs/impl/b_impl.qnt",
                    "crates/actor/kernel/specs/interface/a_contract.qnt",
                ],
            )


if __name__ == "__main__":
    unittest.main()
