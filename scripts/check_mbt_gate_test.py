#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail-First negative control tests for scripts/check_mbt_gate.py (#2174)."""

from __future__ import annotations

import contextlib
import io
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
import unittest.mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_mbt_gate as gate  # noqa: E402
import check_mbt_gate_proof_parts as gate_proof_parts  # noqa: E402
import check_mbt_gate_scan as gate_scan  # noqa: E402


def write_text(root: Path, rel: str, content: str) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def write_json(root: Path, rel: str, payload: dict) -> None:
    write_text(root, rel, json.dumps(payload, indent=2) + "\n")


SAMPLE_NEGATIVE_TEST = """\
#[test]
fn sample_rejects_mutant() {
  let mismatch = replay_fixture(include_str!("sample_traces.json")).expect_err("mutant must diverge");
  assert_eq!(mismatch.action, "step");
}
"""

SAMPLE_POSITIVE_TEST = """\
use fraktor_actor::ActorSystem;

enum Signal { PostStop, PreRestart }

fn handle_signal(signal: Signal) {
  match signal {
    Signal::PostStop => {},
    _ => {},
  }
}

fn step_action(action: &str) -> Result<(), String> {
  match action {
    "init" => Ok(()),
    other => Err(format!("unknown action: {other}")),
  }
}

#[test]
fn sample_replays_positive() {
  let _ = ActorSystem::new();
  handle_signal(Signal::PostStop);
  let _trace = include_str!("sample_traces.json");
  for action in ["init"] {
    assert!(step_action(action).is_ok());
  }
}
"""

VALID_SAMPLE_MBT_RS = SAMPLE_POSITIVE_TEST + SAMPLE_NEGATIVE_TEST

VALID_IO_MBT_RS = """\
use fraktor_actor_adaptor_tokio::TokioChannel;

#[test]
fn channel_replays_positive() {
  let _ = TokioChannel::new();
  let _ = include_str!("channel_traces.json");
  for step in 0..2 {
    assert_eq!(step, step);
  }
}

#[test]
fn channel_rejects_mutant() {
  let mismatch = replay_fixture(include_str!("channel_traces.json")).expect_err("mutant must diverge");
  assert_eq!(mismatch.action, "close");
}
"""


def build_valid_repo(root: Path) -> None:
    """Create a minimal synthetic repository that passes the MBT gate."""
    members = (
        ("fraktor-actor", "crates/actor/bundle"),
        ("fraktor-actor-kernel", "crates/actor/kernel"),
        ("fraktor-actor-domain", "crates/actor/domain"),
        ("fraktor-actor-adaptor-std", "crates/actor/adaptor-std"),
        ("fraktor-actor-adaptor-tokio", "crates/actor/adaptor-tokio"),
    )
    write_text(
        root,
        "Cargo.toml",
        "[workspace]\nmembers = [\n" + "".join(f'  "{rel}",\n' for _, rel in members) + ']\nresolver = "2"\n',
    )
    for name, rel in members:
        write_text(root, f"{rel}/Cargo.toml", f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2021"\n')
        write_text(root, f"{rel}/src/lib.rs", "")

    # Library .qnt (imported by sample.qnt, defines no action/run)
    write_text(root, "crates/actor/bundle/specs/sample_lib.qnt", "module sample_lib {\n  pure val zero = 0\n}\n")
    write_text(
        root,
        "crates/actor/bundle/specs/sample.qnt",
        'module sample {\n  import sample_lib.* from "./sample_lib"\n  var x: int\n'
        "  action init = { x' = zero }\n  action step = { x' = x + 1 }\n"
        "  run sampleRunTest = init.then(step)\n}\n",
    )

    # Runtime MBT source, fixture, generator, helper with 0 tests
    write_text(root, "crates/actor/bundle/tests/sample_mbt_test.rs", VALID_SAMPLE_MBT_RS)
    write_text(root, "crates/actor/bundle/tests/sample_traces.json", "[]\n")
    write_text(root, "scripts/quint_run_fixtures.py", "# generator\n")
    write_text(root, "crates/actor/kernel/src/kernel/tests/mbt_support_test.rs", "pub fn helper() {}\n")

    # io-adaptor: stateless file (exempt by structure) + covered stateful file
    write_text(root, "crates/actor/adaptor-std/src/io_error.rs", "pub struct IoError;\n")
    write_text(
        root,
        "crates/actor/adaptor-tokio/src/channel.rs",
        "use std::sync::Mutex;\npub struct TokioChannel(Mutex<usize>);\n",
    )
    write_text(
        root,
        "crates/actor/adaptor-tokio/specs/tokio_channel.qnt",
        "module tokio_channel {\n  var n: int\n  action init = { n' = 0 }\n  run channelTest = init\n}\n",
    )
    write_text(root, "crates/actor/adaptor-tokio/tests/channel_mbt_test.rs", VALID_IO_MBT_RS)
    write_text(root, "crates/actor/adaptor-tokio/tests/channel_traces.json", "[]\n")

    # Registries
    base = {
        "spec": "crates/actor/bundle/specs/sample.qnt",
        "source": "crates/actor/bundle/tests/sample_mbt_test.rs",
        "layer": "runtime",
        "target_crate": "fraktor-actor",
        "mode": "fixture",
        "package": "fraktor-actor",
        "target": "sample_mbt_test",
        "job": "check",
        "step": "cargo test",
        "fixture": "crates/actor/bundle/tests/sample_traces.json",
        "generator": "scripts/quint_run_fixtures.py",
    }
    write_json(
        root,
        "mbt-replays/sample.json",
        {**base, "role": "positive", "negative_controls": ["sample-mutants"], "test": "sample_replays_positive"},
    )
    write_json(root, "mbt-replays/sample-mutants.json", {**base, "role": "negative", "test": "sample_rejects_mutant"})
    io_base = {
        "spec": "crates/actor/adaptor-tokio/specs/tokio_channel.qnt",
        "source": "crates/actor/adaptor-tokio/tests/channel_mbt_test.rs",
        "layer": "io-adaptor",
        "target_crate": "fraktor-actor-adaptor-tokio",
        "mode": "fixture",
        "package": "fraktor-actor-adaptor-tokio",
        "target": "channel_mbt_test",
        "job": "check",
        "step": "cargo test",
        "fixture": "crates/actor/adaptor-tokio/tests/channel_traces.json",
        "generator": "scripts/quint_run_fixtures.py",
    }
    write_json(
        root,
        "mbt-replays/tokio-channel.json",
        {
            **io_base,
            "role": "positive",
            "negative_controls": ["tokio-channel-mutants"],
            "test": "channel_replays_positive",
        },
    )
    write_json(
        root,
        "mbt-replays/tokio-channel-mutants.json",
        {**io_base, "role": "negative", "test": "channel_rejects_mutant"},
    )
    write_json(root, "quint-verify/sample.json", {"spec": "crates/actor/bundle/specs/sample.qnt"})
    write_json(root, "quint-verify/tokio_channel.json", {"spec": "crates/actor/adaptor-tokio/specs/tokio_channel.qnt"})
    write_json(
        root,
        "ledger/mbt-targets/sample-target.json",
        {"spec": "crates/actor/bundle/specs/sample.qnt", "run": "sampleRunTest", "replay": "sample"},
    )


def run_cli(root: Path, *extra: str) -> tuple[int, str]:
    stderr = io.StringIO()
    with contextlib.redirect_stderr(stderr):
        rc = gate.main(["--root", str(root), *extra])
    return rc, stderr.getvalue()


class MbtGateTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        build_valid_repo(self.root)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def assert_fails_with(self, code: str, expected_path: str = "") -> None:
        rc, err = run_cli(self.root)
        self.assertEqual(rc, 1, f"expected exit 1 for {code}, got {rc}; stderr={err}")
        self.assertIn(f"[{code}]", err)
        if expected_path:
            self.assertIn(expected_path, err)

    def test_valid_synthetic_repo_passes(self) -> None:
        rc, err = run_cli(self.root)
        self.assertEqual(rc, 0, f"expected clean pass, got stderr:\n{err}")

    def test_nested_xtask_is_a_standalone_replay_target(self) -> None:
        write_text(self.root, "tools/xtask/sample/Cargo.toml", '[package]\nname = "sample-tool"\n[workspace]\n')
        self.assertIn("sample-tool", gate.discover_crates(self.root))

    def test_01_invalid_layer(self) -> None:
        p = self.root / "mbt-replays/sample.json"
        data = json.loads(p.read_text(encoding="utf-8"))
        data["layer"] = "unknown"
        write_json(self.root, "mbt-replays/sample.json", data)
        self.assert_fails_with("INVALID_LAYER", "mbt-replays/sample.json")

    def test_02_layer_crate_mismatch(self) -> None:
        p = self.root / "mbt-replays/sample.json"
        data = json.loads(p.read_text(encoding="utf-8"))
        data["layer"] = "io-adaptor"
        data["target_crate"] = "fraktor-actor-kernel"
        write_json(self.root, "mbt-replays/sample.json", data)
        self.assert_fails_with("LAYER_CRATE_MISMATCH", "mbt-replays/sample.json")

    def test_03_missing_negative_control(self) -> None:
        p = self.root / "mbt-replays/sample.json"
        data = json.loads(p.read_text(encoding="utf-8"))
        data["negative_controls"] = []
        write_json(self.root, "mbt-replays/sample.json", data)
        self.assert_fails_with("MISSING_NEGATIVE_CONTROL", "mbt-replays/sample.json")

    def test_04_invalid_negative_control_ref_missing_and_positive(self) -> None:
        p = self.root / "mbt-replays/sample.json"
        data = json.loads(p.read_text(encoding="utf-8"))
        data["negative_controls"] = ["does-not-exist"]
        write_json(self.root, "mbt-replays/sample.json", data)
        self.assert_fails_with("INVALID_NEGATIVE_CONTROL_REF", "mbt-replays/sample.json")

        data["negative_controls"] = ["sample"]
        write_json(self.root, "mbt-replays/sample.json", data)
        self.assert_fails_with("INVALID_NEGATIVE_CONTROL_REF", "mbt-replays/sample.json")

    def test_05_dead_registration_in_target_run_and_replay_test(self) -> None:
        write_json(
            self.root,
            "ledger/mbt-targets/sample-target.json",
            {"spec": "crates/actor/bundle/specs/sample.qnt", "run": "nonExistentRunTest", "replay": "sample"},
        )
        self.assert_fails_with("DEAD_REGISTRATION", "ledger/mbt-targets/sample-target.json")

        write_json(
            self.root,
            "ledger/mbt-targets/sample-target.json",
            {"spec": "crates/actor/bundle/specs/sample.qnt", "run": "sampleRunTest", "replay": "sample"},
        )
        p = self.root / "mbt-replays/sample.json"
        data = json.loads(p.read_text(encoding="utf-8"))
        data["test"] = "missing_test_fn"
        write_json(self.root, "mbt-replays/sample.json", data)
        self.assert_fails_with("DEAD_REGISTRATION", "mbt-replays/sample.json")

    def test_06_duplicate_replay_test(self) -> None:
        dup = json.loads((self.root / "mbt-replays/sample-mutants.json").read_text(encoding="utf-8"))
        write_json(self.root, "mbt-replays/sample-mutants-dup.json", dup)
        self.assert_fails_with("DUPLICATE_REPLAY_TEST", "mbt-replays/sample-mutants-dup.json")

    def test_07_unregistered_mbt_file(self) -> None:
        write_text(self.root, "crates/actor/bundle/tests/orphan_mbt_test.rs", "#[test]\nfn orphan() {}\n")
        self.assert_fails_with("UNREGISTERED_MBT_FILE", "crates/actor/bundle/tests/orphan_mbt_test.rs")

    def test_08_unregistered_qnt_including_imported_executable_spec(self) -> None:
        # Even if imported by another .qnt, a spec with action/run is NOT a pure library .qnt.
        write_text(
            self.root,
            "crates/actor/bundle/specs/sample_lib.qnt",
            "module sample_lib {\n  pure val zero = 0\n  action init = true\n}\n",
        )
        self.assert_fails_with("UNREGISTERED_QNT", "crates/actor/bundle/specs/sample_lib.qnt")

    def test_09_stray_qnt_location(self) -> None:
        write_text(self.root, "docs/design/specs/stray.qnt", "module stray {\n  action init = true\n}\n")
        self.assert_fails_with("STRAY_QNT_LOCATION", "docs/design/specs/stray.qnt")
        write_text(
            self.root,
            "tools/xtask/itf-cache-domain/specs/interface/sample_contract.qnt",
            "module sample_rules {\n  pure val ok = true\n}\n",
        )
        write_text(
            self.root,
            "tools/xtask/itf-cache-domain/specs/impl/sample_impl.qnt",
            'module sample_impl {\n  import sample_rules.* from "../interface/sample_contract"\n  action init = true\n}\n',
        )
        violations = gate.check_repository(self.root)
        self.assertFalse(
            any(
                v.code == "STRAY_QNT_LOCATION" and v.path.startswith("tools/xtask/itf-cache-domain/specs/")
                for v in violations
            ),
            violations,
        )

    def test_10_no_production_crate_import_and_target_crate_mismatch(self) -> None:
        write_text(
            self.root,
            "crates/actor/bundle/tests/sample_mbt_test.rs",
            "#[test]\nfn sample_replays_positive() { for x in 0..2 { assert_eq!(x, x); } }\n"
            "#[test]\nfn sample_rejects_mutant() { for x in 0..2 { assert_eq!(x, x); } }\n",
        )
        self.assert_fails_with("NO_PRODUCTION_CRATE_IMPORT", "crates/actor/bundle/tests/sample_mbt_test.rs")

        write_text(self.root, "crates/actor/bundle/tests/sample_mbt_test.rs", VALID_SAMPLE_MBT_RS)
        data = json.loads((self.root / "mbt-replays/sample.json").read_text(encoding="utf-8"))
        data["target_crate"] = "fraktor-actor-kernel"
        write_json(self.root, "mbt-replays/sample.json", data)
        self.assert_fails_with("NO_PRODUCTION_CRATE_IMPORT", "crates/actor/bundle/tests/sample_mbt_test.rs")

    def test_11_swallowed_action_wildcard_including_renamed_scrutinee(self) -> None:
        for expr, arm in (("action", "_ => {}"), ("command", "_ => Ok(())"), ("step.step.as_str()", "_ => continue")):
            body = (
                "use fraktor_actor::ActorSystem;\n"
                "#[test]\nfn sample_replays_positive() {\n"
                "  let _ = ActorSystem::new();\n"
                f'  for command in ["init"] {{ let _ = match {expr} {{ "init" => Ok(()), {arm} }}; assert!(true); }}\n'
                "}\n#[test]\nfn sample_rejects_mutant() {}\n"
            )
            write_text(self.root, "crates/actor/bundle/tests/sample_mbt_test.rs", body)
            self.assert_fails_with("SWALLOWED_ACTION_WILDCARD", "crates/actor/bundle/tests/sample_mbt_test.rs")

    def test_12_missing_step_verification_including_final_state_only(self) -> None:
        write_text(
            self.root,
            "crates/actor/bundle/tests/sample_mbt_test.rs",
            "use fraktor_actor::ActorSystem;\n"
            "#[test]\nfn sample_replays_positive() {\n"
            "  let mut n = 0; let _ = ActorSystem::new();\n"
            "  for _ in 0..2 { n += 1; }\n"
            "  assert_eq!(n, 2);\n"
            "}\n#[test]\nfn sample_rejects_mutant() { assert!(true); }\n",
        )
        self.assert_fails_with("MISSING_STEP_VERIFICATION", "crates/actor/bundle/tests/sample_mbt_test.rs")

        write_text(
            self.root,
            "crates/actor/bundle/tests/sample_mbt_test.rs",
            "use fraktor_actor::ActorSystem;\n"
            "#[test]\nfn sample_replays_positive() {\n"
            "  let mut n = 0; let _ = ActorSystem::new();\n"
            '  for _ in 0..2 { let _ = r"\\"; n += 1; }\n'
            "  assert_eq!(n, 2);\n"
            "}\n#[test]\nfn sample_rejects_mutant() { assert!(true); }\n",
        )
        self.assert_fails_with("MISSING_STEP_VERIFICATION", "crates/actor/bundle/tests/sample_mbt_test.rs")

        write_text(
            self.root,
            "crates/actor/bundle/tests/sample_mbt_test.rs",
            "use fraktor_actor::ActorSystem;\n"
            '#[test]\nfn sample_replays_positive() { let _ = ActorSystem::new(); let _ = include_str!("sample_traces.json");'
            ' for _ in 0..1 { let _ = "}"; assert!(true); } }\n' + SAMPLE_NEGATIVE_TEST,
        )
        rc, err = run_cli(self.root)
        self.assertEqual(rc, 0, f"braces in string literal must not truncate loop body: {err}")

    def test_13_io_adaptor_uncovered_stateful_file_and_method_name_collision(self) -> None:
        write_text(
            self.root,
            "crates/actor/adaptor-tokio/src/queue.rs",
            "use std::sync::Mutex;\npub struct Queue(Mutex<usize>);\n"
            "impl Queue { pub fn new() -> Self { Self(Mutex::new(0)) } }\n",
        )
        self.assert_fails_with("IO_ADAPTOR_UNCOVERED_STATEFUL_FILE", "crates/actor/adaptor-tokio/src/queue.rs")

    def test_14_invalid_schema_missing_mode_and_unknown_role(self) -> None:
        data = json.loads((self.root / "mbt-replays/sample.json").read_text(encoding="utf-8"))
        del data["mode"]
        write_json(self.root, "mbt-replays/sample.json", data)
        self.assert_fails_with("INVALID_SCHEMA", "mbt-replays/sample.json")

        data["mode"] = "fixture"
        data["role"] = "other"
        write_json(self.root, "mbt-replays/sample.json", data)
        self.assert_fails_with("INVALID_SCHEMA", "mbt-replays/sample.json")

    def write_negative_control(self, rust: str, **registration) -> None:
        path = "mbt-replays/sample-mutants.json"
        data = json.loads((self.root / path).read_text(encoding="utf-8"))
        write_json(self.root, path, {**data, **registration})
        write_text(self.root, data["source"], SAMPLE_POSITIVE_TEST + rust)

    def test_pr_2237_boundary_demand_negative_control_never_reads_fixture(self) -> None:
        self.write_negative_control(
            """\
fn unused_loader() -> &'static str { include_str!("sample_traces.json") }

#[test]
fn boundary_demand_rejects_broken_modes() {
  // include_str!("sample_traces.json");
  let _ = r#"unused_loader() and "sample_traces.json""#;
  assert!(BatchingActorInputBoundary::<i32>::try_new(0).is_err());
  assert_eq!(ActorOutputBoundary::<i32>::new().delivered_count(), 0);
}
""",
            test="boundary_demand_rejects_broken_modes",
        )
        rc, error = run_cli(self.root)
        self.assertEqual(rc, 1, error)
        self.assertIn("[NEGATIVE_CONTROL_MISSING_TRACE] mbt-replays/sample-mutants.json", error)
        self.assertNotIn("[NEGATIVE_CONTROL_STATUS_ONLY]", error)
        self.assertIn("boundary_demand_rejects_broken_modes", error)
        self.assertIn("sample_traces.json", error)

    def test_pr_2260_negative_control_checks_only_replay_status(self) -> None:
        for call, status in (("replay_fixture", "is_err"), ("replay_fixture::<Driver>", "is_ok")):
            with self.subTest(call=call, status=status):
                self.write_negative_control(
                    f"""\
#[test]
fn typed_behavior_interceptor_rejects_broken_mutants() {{
  let mutants = [("different_transform_allowed", include_str!("sample_traces.json"))];
  for (name, json) in mutants {{
    assert!({call}(json).{status}(), "mutant `{{name}}` must be rejected by Rust replay");
  }}
}}
""",
                    test="typed_behavior_interceptor_rejects_broken_mutants",
                )
                self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

    def test_unrelated_assertion_cannot_stand_in_for_a_replay_comparison(self) -> None:
        self.write_negative_control("""\
#[test]
fn sample_rejects_mutant() {
  let replayed = replay_fixture(include_str!("sample_traces.json"));
  assert_eq!(reject_invalid_request(), Err(RequestError::Invalid));
  assert_eq!(replayed.is_err(), true);
}
""")
        self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

    def test_setup_status_is_independent_of_the_replay_result(self) -> None:
        self.write_negative_control("""\
fn replay(json: &str) -> ReplayState {
  let mut driver = Driver::new();
  let started = driver.start();
  assert!(started.is_ok());
  driver.observe_first_difference(json)
}

#[test]
fn sample_rejects_mutant() {
  assert_eq!(replay(include_str!("sample_traces.json")).action, "step");
}
""")
        rc, err = run_cli(self.root)
        self.assertEqual(rc, 0, err)

    def test_negative_control_reads_registered_fixtures_through_same_file_helpers(self) -> None:
        other_fixture = "crates/actor/bundle/tests/another_trace.json"
        write_text(self.root, other_fixture, "[]\n")
        self.write_negative_control(
            """\
mod controls {
  const TRACE: &str = include_str!(r#"sample_traces.json"#);

  fn traces() -> [&'static str; 2] { [TRACE, include_str!("../tests/another_trace.json")] }

  fn check_traces() {
    for json in traces() {
      let result = replay_fixture(json);
      assert!(result.is_err());
      let error = result.unwrap_err();
      assert_eq!(error.action, " step }");
    }
  }

  #[test]
  fn sample_rejects_mutant() { self::check_traces(); }
}
""",
            test="crate_test::controls::sample_rejects_mutant",
            fixture=None,
            fixtures=["crates/actor/bundle/tests/sample_traces.json", other_fixture],
        )
        rc, err = run_cli(self.root)
        self.assertEqual(rc, 0, err)

    def test_quint_connect_negative_control_must_call_replay(self) -> None:
        header = "use quint_connect::runner::{run_test as replay_quint};\n"
        self.write_negative_control(
            header + '#[test]\nfn sample_rejects_mutant() { assert_eq!(outcome(), "step"); }\n',
            mode="quint-connect",
            fixture=None,
        )
        rc, error = run_cli(self.root)
        self.assertEqual(rc, 1, error)
        self.assertIn("[NEGATIVE_CONTROL_MISSING_TRACE]", error)
        self.assertIn("quint_connect::runner::run_test", error)

        self.write_negative_control(
            header
            + """\
fn replay() -> ReplayDifference { replay_quint(driver(), config()).expect_err("mutant") }

#[test]
fn sample_rejects_mutant() { assert_first_difference(replay, "step"); }
"""
        )
        rc, err = run_cli(self.root)
        self.assertEqual(rc, 0, err)

    def test_let_initializer_keeps_replay_after_nested_semicolon(self) -> None:
        header = """\
#[test]
fn sample_rejects_mutant() {
  let trace = include_str!("sample_traces.json");
  let replayed = { prepare(); replay_fixture(trace) };
  assert!(replayed.is_err());
"""
        self.write_negative_control(header + "}\n")
        self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

        self.write_negative_control(
            header
            + """\
  let mismatch = (|| { prepare_report(); replayed.expect_err("mutant") })();
  assert_eq!(mismatch.action, "step");
}
"""
        )
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_generic_commas_keep_the_complete_assertion_operand(self) -> None:
        self.write_negative_control("""\
fn retain_replay<T, Driver>(result: Result<(), ReplayError>) -> Result<(), ReplayError> { result }

#[test]
fn sample_rejects_mutant() {
  let trace = include_str!("sample_traces.json");
  let replayed = replay_fixture::<Trace, Driver>(trace);
  assert!(replayed.is_err());
  assert_eq!(
    retain_replay::<Vec<Result<Row, DecodeError>>, Driver>(replayed).unwrap_err().step,
    2,
  );
}
""")
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_fields_and_parameters_with_status_methods_are_not_replay_results(self) -> None:
        for receiver in ("state.flag", "ready"):
            with self.subTest(receiver=receiver):
                self.write_negative_control(f"""\
fn assert_ready(state: &State, ready: Result<(), SetupError>) {{
  assert!({receiver}.is_ok());
}}

#[test]
fn sample_rejects_mutant() {{
  assert_ready(&state(), configure());
  assert_eq!(replay_state(include_str!("sample_traces.json")).action, "step");
}}
""")
                self.assertEqual(run_cli(self.root), (0, ""))

    def test_presence_check_does_not_hide_a_payload_comparison(self) -> None:
        header = """\
#[test]
fn sample_rejects_mutant() {
  let replayed = replay_fixture(include_str!("sample_traces.json"));
"""
        self.write_negative_control(
            header + '  assert!(replayed.is_err() && replayed.unwrap_err().action == "step");\n}\n'
        )
        self.assertEqual(run_cli(self.root), (0, ""))

        self.write_negative_control(header + "  assert!(replayed.is_err() && replayed.err().is_some());\n}\n")
        self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

        self.write_negative_control(
            header
            + """\
  assert!(replayed.is_err());
  match replayed {
    Err(mismatch) if mismatch.action == "step" => assert_eq!(mismatch.step, 2),
    other => panic!("unexpected replay result {other:?}"),
  }
}
"""
        )
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_glob_import_of_parent_helper_reaches_its_fixture(self) -> None:
        self.write_negative_control(
            """\
fn load_trace() -> &'static str { include_str!("sample_traces.json") }

mod controls {
  use super::*;

  #[test]
  fn sample_rejects_mutant() {
    assert_eq!(replay_fixture(load_trace()).unwrap_err().action, "step");
  }
}
""",
            test="runtime::controls::sample_rejects_mutant",
        )
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_grouped_glob_import_follows_constants_through_a_second_module(self) -> None:
        self.write_negative_control(
            """\
mod fixtures {
  pub(crate) const TRACE: &str = include_str!("sample_traces.json");
}
mod unused {}

mod support {
  pub(crate) use super::fixtures::*;
}

mod controls {
  use super::{support::*, unused};

  #[test]
  fn sample_rejects_mutant() {
    assert_eq!(replay_fixture(TRACE).unwrap_err().action, "step");
  }
}
""",
            test="runtime::controls::sample_rejects_mutant",
        )
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_unrelated_unwrapped_error_does_not_satisfy_a_replay_comparison(self) -> None:
        self.write_negative_control("""\
#[test]
fn sample_rejects_mutant() {
  let replayed = replay_fixture(include_str!("sample_traces.json"));
  assert!(replayed.is_err());
  let request_error = reject_invalid_request().unwrap_err();
  assert_eq!(request_error, RequestError::Invalid);
}
""")
        self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

        self.write_negative_control("""\
#[test]
fn sample_rejects_mutant() {
  let replayed = replay_fixture(include_str!("sample_traces.json"));
  assert!(replayed.is_err());
  if let Err(request_error) = reject_invalid_request() {
    assert_eq!(request_error, RequestError::Invalid);
  }
}
""")
        self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

    def test_setup_helper_result_is_not_a_replay_result(self) -> None:
        self.write_negative_control("""\
fn start_driver(driver: &mut Driver) -> Result<(), SetupError> {
  driver.start()
}

fn replay(json: &str) -> ReplayState {
  let mut driver = Driver::new();
  let started = start_driver(&mut driver);
  assert!(started.is_ok());
  driver.observe_first_difference(json)
}

#[test]
fn sample_rejects_mutant() {
  assert_eq!(replay(include_str!("sample_traces.json")).action, "step");
}
""")
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_local_wrapper_is_checked_when_it_returns_the_replay_result(self) -> None:
        self.write_negative_control("""\
fn run_control() -> Result<(), ReplayError> {
  let result = replay_fixture(include_str!("sample_traces.json"));
  result
}

#[test]
fn sample_rejects_mutant() {
  assert!(run_control().is_err());
}
""")
        self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

    def test_destructured_replay_error_fields_are_compared(self) -> None:
        self.write_negative_control("""\
#[test]
fn sample_rejects_mutant() {
  let replayed = replay_fixture(include_str!("sample_traces.json"));
  assert!(replayed.is_err());
  match replayed {
    Err(ReplayError { step: first_step, action, .. }) => {
      assert_eq!((first_step, action.as_str()), (2, "close"));
    },
    other => panic!("unexpected replay result {other:?}"),
  }
}
""")
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_result_type_annotation_preserves_let_binding(self) -> None:
        for annotation in ("", ": Result<(), ReplayError>"):
            with self.subTest(annotation=annotation):
                self.write_negative_control(f"""\
#[test]
fn sample_rejects_mutant() {{
  let replayed{annotation} = replay_fixture(include_str!("sample_traces.json"));
  assert!(replayed.is_err());
}}
""")
                self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

    def test_reassignment_updates_the_owning_scope_and_clears_stale_origin(self) -> None:
        for initial, assigned, expected in (
            ("Ok(())", "replay_fixture(trace)", 1),
            ("replay_fixture(trace)", "configure()", 0),
        ):
            with self.subTest(initial=initial, assigned=assigned):
                self.write_negative_control(f"""\
#[test]
fn sample_rejects_mutant() {{
  let trace = include_str!("sample_traces.json");
  let mut result = {initial};
  {{ result = {assigned}; }}
  assert!(result.is_err());
}}
""")
                if expected:
                    self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")
                else:
                    self.assertEqual(run_cli(self.root), (0, ""))

    def test_return_in_an_if_block_is_a_return_from_the_replay_helper(self) -> None:
        self.write_negative_control("""\
fn run_control() -> Result<(), ReplayError> {
  if enabled() {
    return replay_fixture(include_str!("sample_traces.json"));
  }
  panic!("disabled")
}

#[test]
fn sample_rejects_mutant() { assert!(run_control().is_err()); }
""")
        self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

    def test_return_in_a_closure_is_not_a_return_from_its_enclosing_helper(self) -> None:
        self.write_negative_control("""\
fn configure_driver() -> Result<(), SetupError> {
  let check = || { return replay_fixture(include_str!("sample_traces.json")); };
  store_callback(check);
  configure()
}

#[test]
fn sample_rejects_mutant() { assert!(configure_driver().is_ok()); }
""")
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_whole_replay_result_can_be_compared_to_expected_error(self) -> None:
        header = """\
#[test]
fn sample_rejects_mutant() {
  let replayed = replay_fixture(include_str!("sample_traces.json"));
  assert!(replayed.is_err());
"""
        for comparison in (
            "assert_eq!(replayed, Err(ReplayError { step: 2 }));",
            "assert_eq!(Err(ReplayError { step: 2 }), replayed);",
            "assert!(replayed == Err(ReplayError { step: 2 }));",
        ):
            with self.subTest(comparison=comparison):
                self.write_negative_control(header + comparison + "\n}\n")
                self.assertEqual(run_cli(self.root), (0, ""))

        for comparison in ("assert_eq!(replayed.is_err(), true);", "assert_eq!(replayed.map_err(|_| ()), Err(()));"):
            with self.subTest(comparison=comparison):
                self.write_negative_control(header + comparison + "\n}\n")
                self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

    def test_local_replay_name_does_not_override_the_returned_error_origin(self) -> None:
        self.write_negative_control("""\
fn replay(trace: &str) -> ReplayError {
  let result = replay_fixture(trace);
  assert!(result.is_err());
  result.unwrap_err()
}

#[test]
fn sample_rejects_mutant() {
  let mismatch = replay(include_str!("sample_traces.json"));
  assert_eq!(mismatch.step, 2);
}
""")
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_helper_parameter_origin_is_specific_to_each_call(self) -> None:
        header = """\
fn check_result(result: Result<(), ReplayError>) {
  assert!(result.is_err());
}

#[test]
fn sample_rejects_mutant() {
  let trace = include_str!("sample_traces.json");
  check_result(configure());
"""
        self.write_negative_control(header + "  check_result(replay_fixture(trace));\n}\n")
        self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

        self.write_negative_control(header + '  assert_eq!(replay_state(trace).action, "close");\n}\n')
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_comparing_replay_error_in_helper_with_other_arguments(self) -> None:
        self.write_negative_control("""\
fn compare(format_step: impl Fn(u32, u32) -> u32, error: ReplayError) {
  assert_eq!(format_step(error.step, 1), 3);
}

#[test]
fn sample_rejects_mutant() {
  let replayed = replay_fixture(include_str!("sample_traces.json"));
  assert!(replayed.is_err());
  compare(|step, offset| step + offset, replayed.unwrap_err());
}
""")
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_local_loop_can_produce_a_replay_result_without_a_replay_name(self) -> None:
        self.write_negative_control("""\
fn run_steps(trace: &str) -> Result<(), ReplayError> {
  for item in read_steps(trace) {
    driver.apply(item.action);
    if driver.observe() != item.expected {
      return Err(ReplayError { step: item.index });
    }
  }
  Ok(())
}

#[test]
fn sample_rejects_mutant() {
  assert!(run_steps(include_str!("sample_traces.json")).is_err());
}
""")
        self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

    def test_parenthesized_result_comparison_counts(self) -> None:
        self.write_negative_control("""\
#[test]
fn sample_rejects_mutant() {
  let r = replay_fixture(include_str!("sample_traces.json"));
  assert!(r.is_err());
  assert!(((r == Err(ReplayError::Step(2)))));
}
""")
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_only_required_error_comparisons_count_in_boolean_assertions(self) -> None:
        header = """\
fn compare_error(r: &Result<(), ReplayError>) -> bool {
  assert_eq!(r.as_ref().unwrap_err().step, 2);
  true
}

#[test]
fn sample_rejects_mutant() {
  let r = replay_fixture(include_str!("sample_traces.json"));
"""
        for comparison in (
            "assert!(r.is_err() || r == Err(ReplayError::Step(2)));",
            "assert!(r.is_err() || r.unwrap_err().step == 2);",
            "assert!((r.is_err() || compare_error(&r)));",
            "assert!(r.is_err() || { assert_eq!(r.unwrap_err().step, 2); true });",
        ):
            with self.subTest(comparison=comparison):
                self.write_negative_control(header + comparison + "\n}\n")
                self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

        self.write_negative_control(header + "assert!(r.is_err() && (r == Err(ReplayError::Step(2))));\n}\n")
        self.assertEqual(run_cli(self.root), (0, ""))
        self.write_negative_control(
            header
            + """\
assert!(r.is_err() && (r == Err(ReplayError::Step(2)) || r == Err(ReplayError::Step(4))));
}
"""
        )
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_conditional_reassignment_joins_the_two_paths(self) -> None:
        header = """\
#[test]
fn sample_rejects_mutant() {
  let mut r = replay_fixture(include_str!("sample_traces.json"));
"""
        for assignment in (
            "if use_setup() { r = configure(); }",
            "if use_setup() { r = configure(); } else { observe(); }",
        ):
            with self.subTest(assignment=assignment):
                self.write_negative_control(header + assignment + "\nassert!(r.is_err());\n}\n")
                self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

        for assignment in (
            "r = configure();",
            "if predicate() { r = configure(); } else { r = configure_other(); }",
            "if flag() { r = configure(); } else if other_flag() { r = configure(); } else { r = configure_other(); }",
        ):
            with self.subTest(assignment=assignment):
                self.write_negative_control(header + assignment + "\nassert!(r.is_err());\n}\n")
                self.assertEqual(run_cli(self.root), (0, ""))

    def test_closure_comparison_counts_only_when_called(self) -> None:
        header = """\
fn compare_error(error: &ReplayError) { assert_eq!(error.step, 2); }

#[test]
fn sample_rejects_mutant() {
  let r = replay_fixture(include_str!("sample_traces.json"));
  let check = || { compare_error(r.as_ref().unwrap_err()); };
  assert!(r.is_err());
"""
        self.write_negative_control(header + "}\n")
        self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")
        self.write_negative_control(header + "check();\n}\n")
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_parenthesized_error_pattern_preserves_error_origin(self) -> None:
        for pattern in ("Err(error)", "((Err(error)))"):
            with self.subTest(pattern=pattern):
                self.write_negative_control(f"""\
#[test]
fn sample_rejects_mutant() {{
  let r = replay_fixture(include_str!("sample_traces.json"));
  assert!(r.is_err());
  if let {pattern} = r {{ assert_eq!(error.step, 2); }}
}}
""")
                self.assertEqual(run_cli(self.root), (0, ""))

    def test_rust_paths_use_nfc_for_definitions_imports_calls_and_registration(self) -> None:
        self.write_negative_control(
            """\
fn replay_helper(trace: &str) -> Result<(), ReplayError> { replay_fixture(trace) }

mod cafe\u0301 {
  use super::replay_helper as joue\u0301;

  #[test]
  fn rejet_e\u0301() {
    let r = joué(include_str!("sample_traces.json"));
    assert!(r.is_err());
  }
}
""",
            test="runtime::café::rejet_é",
        )
        rc, error = run_cli(self.root)
        self.assertEqual(rc, 1)
        self.assertIn("[NEGATIVE_CONTROL_STATUS_ONLY] mbt-replays/sample-mutants.json", error)
        self.assertNotIn("[DEAD_REGISTRATION]", error)

    def test_other_replay_does_not_supply_the_missing_error_comparison(self) -> None:
        other_fixture = "crates/actor/bundle/tests/another_trace.json"
        write_text(self.root, other_fixture, "[]\n")
        header = """\
fn run(trace: &str) -> Result<(), ReplayError> { replay_fixture(trace) }
fn check_status(r: &Result<(), ReplayError>) { assert!(r.is_err()); }
fn compare_error(r: Result<(), ReplayError>) { assert_eq!(r.unwrap_err().step, 2); }

#[test]
fn sample_rejects_mutant() {
  let a = run(include_str!("sample_traces.json"));
  let b = run(include_str!("another_trace.json"));
  check_status(&a);
"""
        self.write_negative_control(header + "  compare_error(b);\n}\n")
        self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")
        self.write_negative_control(header + "  compare_error(a);\n}\n")
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_same_basename_fixtures_are_checked_at_their_own_paths(self) -> None:
        fixtures = [f"crates/actor/bundle/tests/{directory}/trace.json" for directory in ("a", "b")]
        for path in fixtures:
            write_text(self.root, path, "[]\n")
        header = """\
#[test]
fn sample_rejects_mutant() {
  assert_eq!(replay_fixture(include_str!("a/trace.json")).unwrap_err().step, 2);
"""
        self.write_negative_control(header + "}\n", fixture=None, fixtures=fixtures)
        rc, error = run_cli(self.root)
        self.assertEqual(rc, 1)
        self.assertIn("[NEGATIVE_CONTROL_MISSING_TRACE]", error)
        self.assertIn("b/trace.json", error)

        self.write_negative_control(
            header + '  assert_eq!(replay_fixture(include_str! { "b/trace.json" }).unwrap_err().step, 2);\n}\n'
        )
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_fixture_filename_must_reach_a_file_read(self) -> None:
        for statement in (
            'assert!(true, "sample_traces.json");',
            'assert_eq!(TRACE, "sample_traces.json");',
            "assert!(replay_fixture(TRACE).is_err());",
        ):
            with self.subTest(statement=statement):
                self.write_negative_control(f"""\
const TRACE: &str = "sample_traces.json";

#[test]
fn sample_rejects_mutant() {{
  {statement}
}}
""")
                self.assert_fails_with("NEGATIVE_CONTROL_MISSING_TRACE", "mbt-replays/sample-mutants.json")

        self.write_negative_control("""\
use std::fs::read_to_string as read_fixture;
const TRACE: &str = "crates/actor/bundle/tests/sample_traces.json";

#[test]
fn sample_rejects_mutant() {
  let json = read_fixture(TRACE).unwrap();
  assert_eq!(replay_fixture(&json).unwrap_err().step, 2);
}
""")
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_negative_control_reports_an_unresolved_test_path(self) -> None:
        rust = "mod actual {\n" + SAMPLE_NEGATIVE_TEST + "}\n"
        self.write_negative_control(rust, test="wrong::sample_rejects_mutant")
        rc, error = run_cli(self.root)
        self.assertEqual(rc, 1)
        self.assertIn("[DEAD_REGISTRATION] mbt-replays/sample-mutants.json", error)
        self.assertIn("wrong::sample_rejects_mutant", error)
        self.assertIn("sample_mbt_test.rs", error)

        self.write_negative_control(rust, test="outside_file::actual::sample_rejects_mutant")
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_fixture_file_read_follows_constants_from_their_definition_scope(self) -> None:
        for definition in (
            """\
const BASE: &str = "crates/actor/bundle/tests/sample_traces.json";
const TRACE: &str = BASE;
""",
            """\
use self::fixtures::TRACE;
const BASE: &str = "unrelated.json";

mod fixtures {
  pub(super) const TRACE: &str = (BASE);
  const BASE: &str = paths::BASE;

  mod paths {
    pub(super) const BASE: &str = "crates/actor/bundle/tests/sample_traces.json";
  }
}
""",
        ):
            with self.subTest(definition=definition):
                self.write_negative_control(
                    definition
                    + """\
#[test]
fn sample_rejects_mutant() {
  let json = std::fs::read_to_string(TRACE).unwrap();
  assert_eq!(replay_fixture(&json).unwrap_err().step, 2);
}
"""
                )
                self.assertEqual(run_cli(self.root), (0, ""))

    def test_fixture_file_read_reports_a_cyclic_constant_as_missing(self) -> None:
        self.write_negative_control("""\
const TRACE: &str = fixtures::BASE;

mod fixtures {
  pub(super) const BASE: &str = super::TRACE;
}

#[test]
fn sample_rejects_mutant() {
  let json = std::fs::read_to_string(TRACE).unwrap();
  assert_eq!(replay_fixture(&json).unwrap_err().step, 2);
}
""")
        self.assert_fails_with("NEGATIVE_CONTROL_MISSING_TRACE", "mbt-replays/sample-mutants.json")

    def test_raw_identifier_helper_returns_the_replay_result(self) -> None:
        for helper in ("check_result", "r#match"):
            with self.subTest(helper=helper):
                self.write_negative_control(f"""\
fn {helper}(trace: &str) -> Result<(), ReplayError> {{ replay_fixture(trace) }}

#[test]
fn sample_rejects_mutant() {{
  assert!({helper}(include_str!("sample_traces.json")).is_err());
}}
""")
                self.assert_fails_with("NEGATIVE_CONTROL_STATUS_ONLY", "mbt-replays/sample-mutants.json")

    def test_include_path_uses_the_rust_literal_value(self) -> None:
        for literal in (
            '"sample_traces.json"',
            r'"sample\u{5__f_}traces.json"',
            r'"sample\x5ftraces.json"',
            '"sample_\\\n    traces.json"',
            'r#"sample_traces.json"#',
        ):
            with self.subTest(literal=literal):
                self.write_negative_control(f"""\
#[test]
fn sample_rejects_mutant() {{
  assert_eq!(replay_fixture(include_str!({literal})).unwrap_err().step, 2);
}}
""")
                self.assertEqual(run_cli(self.root), (0, ""))

        self.write_negative_control(r"""
#[test]
fn sample_rejects_mutant() {
  assert_eq!(replay_fixture(include_str!(r#"sample\u{5f}traces.json"#)).unwrap_err().step, 2);
}
""")
        self.assert_fails_with("NEGATIVE_CONTROL_MISSING_TRACE", "mbt-replays/sample-mutants.json")

    def test_char_literal_quote_does_not_leave_trailing_comment_unstripped(self) -> None:
        self.write_negative_control("""\
#[test]
fn sample_rejects_mutant() {
  let _q = '"'; // " match action { "init" => Ok(()), _ => {} }
  let mismatch = replay_fixture(include_str!("sample_traces.json")).expect_err("mutant must diverge");
  assert_eq!(mismatch.action, "step");
}
""")
        self.assertEqual(run_cli(self.root), (0, ""))

    def test_io_adaptor_mode_ignores_legacy_runtime_and_enforces_io_adaptor(self) -> None:
        # Break the legacy runtime entry; full mode fails while --io-adaptor passes.
        sample = json.loads((self.root / "mbt-replays/sample.json").read_text(encoding="utf-8"))
        del sample["layer"]
        del sample["negative_controls"]
        write_json(self.root, "mbt-replays/sample.json", sample)
        self.assertEqual(run_cli(self.root)[0], 1)
        self.assertEqual(run_cli(self.root, "--io-adaptor"), (0, ""))

        # Uncovered stateful file in adaptor-tokio must fail --io-adaptor.
        write_text(
            self.root,
            "crates/actor/adaptor-tokio/src/queue.rs",
            "use std::sync::Mutex;\npub struct Queue(Mutex<usize>);\n",
        )
        rc, err = run_cli(self.root, "--io-adaptor")
        self.assertEqual(rc, 1)
        self.assertIn("[IO_ADAPTOR_UNCOVERED_STATEFUL_FILE]", err)
        self.assertIn("crates/actor/adaptor-tokio/src/queue.rs", err)
        (self.root / "crates/actor/adaptor-tokio/src/queue.rs").unlink()

        # Unregistered .qnt under adaptor-std must fail --io-adaptor.
        write_text(
            self.root,
            "crates/actor/adaptor-std/specs/orphan.qnt",
            "module orphan {\n  var x: int\n  action init = { x' = 0 }\n}\n",
        )
        rc, err = run_cli(self.root, "--io-adaptor")
        self.assertEqual(rc, 1)
        self.assertIn("[UNREGISTERED_QNT]", err)
        self.assertIn("crates/actor/adaptor-std/specs/orphan.qnt", err)
        (self.root / "crates/actor/adaptor-std/specs/orphan.qnt").unlink()

        # Misclassified io-adaptor replay (layer changed to runtime) must still be caught.
        io_replay = json.loads((self.root / "mbt-replays/tokio-channel.json").read_text(encoding="utf-8"))
        io_replay["layer"] = "runtime"
        write_json(self.root, "mbt-replays/tokio-channel.json", io_replay)
        rc, err = run_cli(self.root, "--io-adaptor")
        self.assertEqual(rc, 1)
        self.assertIn("[LAYER_CRATE_MISMATCH]", err)
        self.assertIn("mbt-replays/tokio-channel.json", err)

    def test_io_adaptor_mode_scopes_trace_rules_to_io_adaptor_paths(self) -> None:
        no_trace = "#[test]\nfn replays() {}\n"
        write_text(self.root, "crates/actor/bundle/tests/no_trace_mbt_test.rs", no_trace)
        rc, err = run_cli(self.root)
        self.assertEqual(rc, 1)
        self.assertIn("[MBT_FILE_WITHOUT_TRACE] crates/actor/bundle/tests/no_trace_mbt_test.rs", err)
        self.assertEqual(run_cli(self.root, "--io-adaptor"), (0, ""))

        write_text(self.root, "crates/actor/adaptor-std/tests/no_trace_mbt_test.rs", no_trace)
        rc, err = run_cli(self.root, "--io-adaptor")
        self.assertEqual(rc, 1)
        self.assertIn("[MBT_FILE_WITHOUT_TRACE] crates/actor/adaptor-std/tests/no_trace_mbt_test.rs", err)
        self.assertNotIn("crates/actor/bundle/tests/no_trace_mbt_test.rs", err)

    def test_io_adaptor_mode_scopes_dead_registrations_to_io_adaptor_specs(self) -> None:
        write_json(self.root, "quint-verify/legacy-dead.json", {"spec": "crates/actor/bundle/specs/gone.qnt"})
        write_json(
            self.root,
            "ledger/mbt-targets/legacy-dead.json",
            {"spec": "crates/actor/bundle/specs/gone.qnt", "replay": "gone"},
        )
        self.assertEqual(run_cli(self.root)[0], 1)
        self.assertEqual(run_cli(self.root, "--io-adaptor"), (0, ""))

        write_json(self.root, "quint-verify/io-dead.json", {"spec": "crates/actor/adaptor-std/specs/gone.qnt"})
        write_json(
            self.root,
            "ledger/mbt-targets/io-dead.json",
            {"spec": "crates/actor/adaptor-tokio/specs/tokio_channel.qnt", "replay": "tokio-gone"},
        )
        rc, err = run_cli(self.root, "--io-adaptor")
        self.assertEqual(rc, 1)
        self.assertIn("[DEAD_REGISTRATION] quint-verify/io-dead.json", err)
        self.assertIn("[DEAD_REGISTRATION] ledger/mbt-targets/io-dead.json", err)
        self.assertNotIn("legacy-dead", err)

    def test_spec_with_only_negative_replays_fails_in_both_modes(self) -> None:
        (self.root / "mbt-replays/tokio-channel.json").unlink()
        for extra in ((), ("--io-adaptor",)):
            with self.subTest(mode=extra):
                rc, err = run_cli(self.root, *extra)
                self.assertEqual(rc, 1)
                self.assertIn("[SPEC_WITHOUT_POSITIVE_REPLAY] crates/actor/adaptor-tokio/specs/tokio_channel.qnt", err)

    def test_io_adaptor_and_trace_rules_modes_are_exclusive(self) -> None:
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            gate.main(["--root", str(self.root), "--io-adaptor", "--trace-rules"])

    def test_io_adaptor_allows_a_shared_spec_with_a_runtime_target(self) -> None:
        (self.root / "crates/actor/adaptor-tokio/specs/tokio_channel.qnt").unlink()
        (self.root / "quint-verify/tokio_channel.json").unlink()
        for name in ("tokio-channel", "tokio-channel-mutants"):
            path = f"mbt-replays/{name}.json"
            row = json.loads((self.root / path).read_text())
            write_json(self.root, path, {**row, "spec": "crates/actor/bundle/specs/sample.qnt"})
        self.assertEqual(run_cli(self.root), (0, ""))
        self.assertEqual(run_cli(self.root, "--io-adaptor"), (0, ""))

    def test_runtime_positive_does_not_satisfy_io_adaptor_shared_spec(self) -> None:
        specs = {
            "sample": "crates/actor/bundle/specs/sample.qnt",
            "tokio_channel": "crates/actor/adaptor-tokio/specs/tokio_channel.qnt",
        }
        for name, obsolete in (("sample", "tokio_channel"), ("tokio_channel", "sample")):
            with self.subTest(spec=name):
                build_valid_repo(self.root)
                spec = specs[name]
                (self.root / specs[obsolete]).unlink()
                (self.root / f"quint-verify/{obsolete}.json").unlink()
                if obsolete == "sample":
                    (self.root / "crates/actor/bundle/specs/sample_lib.qnt").unlink()
                for replay in ("sample", "sample-mutants", "tokio-channel", "tokio-channel-mutants"):
                    path = f"mbt-replays/{replay}.json"
                    row = json.loads((self.root / path).read_text())
                    write_json(self.root, path, {**row, "spec": spec})
                run = "sampleRunTest" if name == "sample" else "channelTest"
                write_json(
                    self.root, "ledger/mbt-targets/sample-target.json", {"spec": spec, "run": run, "replay": "sample"}
                )
                write_text(self.root, "crates/actor/adaptor-tokio/src/channel.rs", "pub struct TokioChannel;\n")
                positive = self.root / "mbt-replays/tokio-channel.json"
                saved = positive.read_text()
                positive.unlink()

                self.assertEqual(run_cli(self.root), (0, ""))
                rc, err = run_cli(self.root, "--io-adaptor")
                self.assertEqual(rc, 1)
                self.assertIn(f"[SPEC_WITHOUT_POSITIVE_REPLAY] {spec}", err)
                positive.write_text(saved)
                self.assertEqual(run_cli(self.root), (0, ""))
                self.assertEqual(run_cli(self.root, "--io-adaptor"), (0, ""))

    def test_io_adaptor_detects_duplicate_tests_across_layers(self) -> None:
        actor_spec = "crates/actor/bundle/specs/tokio_channel.qnt"
        source = "crates/actor/bundle/tests/channel_mbt_test.rs"
        fixture = "crates/actor/bundle/tests/channel_traces.json"
        adaptor = self.root / "crates/actor/adaptor-tokio"
        (adaptor / "specs/tokio_channel.qnt").rename(self.root / actor_spec)
        (adaptor / "tests/channel_mbt_test.rs").rename(self.root / source)
        (adaptor / "tests/channel_traces.json").rename(self.root / fixture)
        write_json(self.root, "quint-verify/tokio_channel.json", {"spec": actor_spec})
        for name in ("tokio-channel", "tokio-channel-mutants"):
            path = f"mbt-replays/{name}.json"
            row = json.loads((self.root / path).read_text())
            write_json(
                self.root,
                path,
                {**row, "spec": actor_spec, "source": source, "fixture": fixture, "package": "fraktor-actor"},
            )
        self.assertEqual(run_cli(self.root, "--io-adaptor"), (0, ""))
        path = "mbt-replays/tokio-channel.json"
        row = json.loads((self.root / path).read_text())
        for name in ("a-runtime-copy", "z-runtime-copy"):
            copy = f"mbt-replays/{name}.json"
            write_json(self.root, copy, {**row, "layer": "runtime", "target_crate": "fraktor-actor"})
            rc, err = run_cli(self.root, "--io-adaptor")
            self.assertEqual(rc, 1)
            self.assertIn("[DUPLICATE_REPLAY_TEST]", err)
            self.assertIn(copy, err)
            (self.root / copy).unlink()
        self.assertEqual(run_cli(self.root, "--io-adaptor"), (0, ""))

    def test_array_values_produce_diagnostics_without_breaking_scope(self) -> None:
        runtime_path = "mbt-replays/sample.json"
        runtime = json.loads((self.root / runtime_path).read_text())
        write_json(
            self.root, runtime_path, {**runtime, "target_crate": ["fraktor-actor"], "package": ["fraktor-actor"]}
        )
        self.assertEqual(run_cli(self.root, "--io-adaptor"), (0, ""))
        path = "mbt-replays/tokio-channel.json"
        row = json.loads((self.root / path).read_text())
        write_json(self.root, path, {**row, "role": ["positive"]})
        for args in ((), ("--io-adaptor",)):
            with self.subTest(args=args):
                rc, err = run_cli(self.root, *args)
                self.assertEqual(rc, 1)
                self.assertIn(f"[INVALID_SCHEMA] {path}: `role`", err)

    def test_io_adaptor_target_replay_must_cover_the_target_spec(self) -> None:
        target = "ledger/mbt-targets/io-target.json"
        spec = "crates/actor/adaptor-tokio/specs/tokio_channel.qnt"
        row = {"spec": spec, "run": "channelTest", "replay": "tokio-channel"}
        write_json(self.root, target, row)
        self.assertEqual(run_cli(self.root, "--io-adaptor"), (0, ""))
        write_json(self.root, target, {**row, "replay": "sample"})
        self.assertEqual(run_cli(self.root), (0, ""))
        rc, err = run_cli(self.root, "--io-adaptor")
        self.assertEqual(rc, 1)
        self.assertIn(f"[TARGET_REPLAY_SPEC_MISMATCH] {target}: replay `sample`", err)

    def test_io_adaptor_same_named_type_requires_an_explicit_target_file(self) -> None:
        src = "crates/actor/adaptor-tokio/src"
        write_text(self.root, f"{src}/lib.rs", "pub mod channel;\npub mod another;\n")
        duplicate = f"{src}/another.rs"
        write_text(self.root, duplicate, (self.root / src / "channel.rs").read_text())
        path = "mbt-replays/tokio-channel.json"
        row = json.loads((self.root / path).read_text())
        write_json(self.root, path, {**row, "target_files": [f"{src}/channel.rs"]})
        self.assertEqual(run_cli(self.root), (0, ""))
        rc, err = run_cli(self.root, "--io-adaptor")
        self.assertEqual(rc, 1)
        self.assertIn(f"[IO_ADAPTOR_UNCOVERED_STATEFUL_FILE] {duplicate}", err)
        self.assertNotIn(f"[IO_ADAPTOR_UNCOVERED_STATEFUL_FILE] {src}/channel.rs", err)
        write_json(self.root, path, {**row, "target_files": [f"{src}/channel.rs", duplicate]})
        self.assertEqual(run_cli(self.root, "--io-adaptor"), (0, ""))

    def test_io_adaptor_detects_drop_only_files_with_nested_type_arguments(self) -> None:
        path = "crates/actor/adaptor-tokio/src/cleanup.rs"
        for parameters in ("T", "T: Into<Vec<u8>>", "T: Fn() -> Vec<u8>"):
            with self.subTest(parameters=parameters):
                write_text(
                    self.root,
                    path,
                    f"struct Cleanup<{parameters}>(T);\n"
                    f"impl<{parameters}> Drop for Cleanup<T> {{ fn drop(&mut self) {{}} }}\n",
                )
                rc, err = run_cli(self.root, "--io-adaptor")
                self.assertEqual(rc, 1)
                self.assertIn(f"[IO_ADAPTOR_UNCOVERED_STATEFUL_FILE] {path}", err)

    def test_io_adaptor_detects_qualified_rust_drop_implementations(self) -> None:
        path = "crates/actor/adaptor-tokio/src/cleanup.rs"
        write_text(
            self.root, path, "struct Cleanup;\nmod custom { pub trait Drop {} }\nimpl custom::Drop for Cleanup {}\n"
        )
        self.assertEqual(run_cli(self.root, "--io-adaptor"), (0, ""))
        for declaration, implementation in (
            ("struct Cleanup;", "impl core::ops::Drop for Cleanup"),
            ("struct Cleanup<T: Into<Vec<u8>>>(T);", "impl<T: Into<Vec<u8>>> ::std::ops::Drop for Cleanup<T>"),
        ):
            with self.subTest(implementation=implementation):
                write_text(self.root, path, f"{declaration}\n{implementation} {{ fn drop(&mut self) {{}} }}\n")
                rc, err = run_cli(self.root, "--io-adaptor")
                self.assertEqual(rc, 1)
                self.assertIn(f"[IO_ADAPTOR_UNCOVERED_STATEFUL_FILE] {path}", err)

        registration = "mbt-replays/tokio-channel.json"
        row = json.loads((self.root / registration).read_text())
        write_json(self.root, registration, {**row, "target_files": [path]})
        self.assertEqual(run_cli(self.root, "--io-adaptor"), (0, ""))

    def test_io_adaptor_requires_a_code_reference_to_a_stateful_type(self) -> None:
        path = "crates/actor/adaptor-tokio/src/queue.rs"
        source = "crates/actor/adaptor-tokio/tests/channel_mbt_test.rs"
        write_text(self.root, path, "pub struct Queue(std::sync::Mutex<usize>);\n")
        write_text(self.root, source, VALID_IO_MBT_RS + '\nconst LABEL: &str = "Queue";\n')
        rc, err = run_cli(self.root, "--io-adaptor")
        self.assertEqual(rc, 1)
        self.assertIn(f"[IO_ADAPTOR_UNCOVERED_STATEFUL_FILE] {path}", err)
        write_text(self.root, source, VALID_IO_MBT_RS + "\nuse fraktor_actor_adaptor_tokio::Queue;\n")
        self.assertEqual(run_cli(self.root, "--io-adaptor"), (0, ""))


TOKIO_SPECS = "crates/actor/adaptor-tokio/specs"
PARENT_SPEC = f"{TOKIO_SPECS}/tokio_channel.qnt"
PART_SPEC = f"{TOKIO_SPECS}/tokio_channel_part.qnt"
PART_ENTRY = "quint-verify/tokio_channel_part.json"

PART_QNT = """\
module tokio_channel_part {
  import tokio_channel as model from "./tokio_channel"
  // A `var` and a `run` in a comment declare nothing: var x: int, run partTest = init
  action init = model::arrange
  action step = model::close
  val invariant = model::rulesKept
}
"""

PARENT_QNT = """\
module tokio_channel {
  var n: int
  action init = { n' = 0 }
  action arrange = { nondet i = Set(0, 1).oneOf() n' = i }
  action close = { n' = 0 }
  val rulesKept = n >= 0
  run channelTest = init
}
"""

CONNECT_IO_MBT_RS = """\
use fraktor_actor_adaptor_tokio::TokioChannel;
use quint_connect::runner::{run_test as replay_quint};

impl Driver for ChannelDriver {}

#[test]
fn channel_replays_positive() { let _ = TokioChannel::new(); replay_quint(driver(), config()).expect("replays"); }

fn replay() -> ReplayDifference { replay_quint(driver(), config()).expect_err("mutant") }

#[test]
fn channel_rejects_mutant() { assert_first_difference(replay, "close"); }
"""


class ProofPartTests(unittest.TestCase):
    """`proof_part_of`: every condition holds, or the part needs a replay of its own (#3212)."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        build_valid_repo(self.root)
        write_text(self.root, PARENT_SPEC, PARENT_QNT)
        write_text(self.root, PART_SPEC, PART_QNT)
        write_text(self.root, "crates/actor/adaptor-tokio/tests/channel_mbt_test.rs", CONNECT_IO_MBT_RS)
        for replay in ("tokio-channel", "tokio-channel-mutants"):
            self.edit(f"mbt-replays/{replay}.json", mode="quint-connect", fixture=None, generator=None)
        write_json(
            self.root,
            PART_ENTRY,
            {"spec": PART_SPEC, "max_steps": 1, "full_max_steps": 1, "proof_part_of": PARENT_SPEC},
        )

    def edit(self, rel: str, **changes) -> None:
        """Change fields of a registry file; None removes the field."""
        data = {**json.loads((self.root / rel).read_text(encoding="utf-8")), **changes}
        write_json(self.root, rel, {key: value for key, value in data.items() if value is not None})

    def assert_passes(self) -> None:
        for extra in ((), ("--io-adaptor",)):
            with self.subTest(mode=extra):
                self.assertEqual(run_cli(self.root, *extra), (0, ""))

    def assert_rejected(self, code: str, path: str, detail: str = "") -> None:
        """Both modes report exactly this proof-part code, and the part loses its exemption."""
        for extra in ((), ("--io-adaptor",)):
            with self.subTest(mode=extra, code=code):
                rc, err = run_cli(self.root, *extra)
                self.assertEqual(rc, 1, err)
                self.assertIn(f"[{code}] {path}: ", err)
                self.assertIn(detail, err)
                self.assertEqual({line.split("]")[0][1:] for line in err.splitlines() if "PROOF_PART" in line}, {code})
                self.assertIn(f"[UNREGISTERED_QNT] {PART_SPEC}: ", err)

    def test_a_valid_part_needs_no_replay_in_both_modes(self) -> None:
        self.assert_passes()
        self.edit(PART_ENTRY, full_max_steps=None)
        self.assert_passes()

    def test_without_the_declaration_the_part_is_unregistered(self) -> None:
        self.edit(PART_ENTRY, proof_part_of=None)
        for extra in ((), ("--io-adaptor",)):
            rc, err = run_cli(self.root, *extra)
            self.assertEqual(rc, 1)
            self.assertIn(f"[UNREGISTERED_QNT] {PART_SPEC}: executable `.qnt` is missing from mbt-replays", err)

    def test_only_one_step_is_allowed(self) -> None:
        for changes, detail in (
            ({"max_steps": 2}, "`max_steps` must be 1, got 2"),
            ({"max_steps": 0}, "`max_steps` must be 1, got 0"),
            ({"max_steps": True}, "`max_steps` must be 1, got True"),
            ({"max_steps": 1.0}, "`max_steps` must be 1, got 1.0"),
            ({"max_steps": 2**64 + 1}, "`max_steps` must be 1, got 18446744073709551617"),
            ({"max_steps": "1"}, "`max_steps` must be 1, got '1'"),
            ({"max_steps": None}, "`max_steps` must be 1, got None"),
            ({"full_max_steps": 2}, "`full_max_steps` must be 1, got 2"),
        ):
            with self.subTest(changes=changes):
                self.edit(PART_ENTRY, **{"max_steps": 1, "full_max_steps": 1, **changes})
                self.assert_rejected("PROOF_PART_NOT_ONE_STEP", PART_ENTRY, detail)

    def test_the_part_must_import_its_parent(self) -> None:
        line = '  import tokio_channel as model from "./tokio_channel"\n'
        for replacement in ("", f"  // {line.strip()}\n"):
            with self.subTest(replacement=replacement):
                write_text(self.root, PART_SPEC, PART_QNT.replace(line, replacement))
                self.assert_rejected("PROOF_PART_PARENT_NOT_IMPORTED", PART_SPEC, PARENT_SPEC)

    def test_the_parent_must_be_verified(self) -> None:
        (self.root / "quint-verify/tokio_channel.json").unlink()
        self.assert_rejected("PROOF_PART_PARENT_NOT_REGISTERED", PART_ENTRY, PARENT_SPEC)

    def test_the_parent_needs_a_valid_positive_quint_connect_replay(self) -> None:
        replay = "mbt-replays/tokio-channel.json"
        valid = json.loads((self.root / replay).read_text(encoding="utf-8"))
        fixture = {
            "mode": "fixture",
            "fixture": "crates/actor/adaptor-tokio/tests/channel_traces.json",
            "generator": "scripts/quint_run_fixtures.py",
        }
        for name, changes in (
            ("fixture", fixture),
            ("negative", {"role": "negative", "negative_controls": None}),
            ("no controls", {"negative_controls": []}),
            ("unknown control", {"negative_controls": ["gone"]}),
            ("positive control", {"negative_controls": ["tokio-channel"]}),
            ("dead test", {"test": "gone"}),
        ):
            with self.subTest(replay=name):
                write_json(self.root, replay, valid)
                self.edit(replay, **changes)
                self.assert_rejected("PROOF_PART_PARENT_WITHOUT_REPLAY", PART_ENTRY, PARENT_SPEC)
        (self.root / replay).unlink()
        self.assert_rejected("PROOF_PART_PARENT_WITHOUT_REPLAY", PART_ENTRY, PARENT_SPEC)

    def test_a_replay_of_another_spec_does_not_count_for_the_parent(self) -> None:
        self.edit("mbt-replays/sample.json", mode="quint-connect", fixture=None, generator=None)
        self.edit("mbt-replays/tokio-channel.json", mode="fixture")
        self.assert_rejected("PROOF_PART_PARENT_WITHOUT_REPLAY", PART_ENTRY, PARENT_SPEC)

    def test_a_part_cannot_have_a_part_as_its_parent(self) -> None:
        self.edit("quint-verify/tokio_channel.json", proof_part_of="crates/actor/bundle/specs/sample.qnt")
        rc, err = run_cli(self.root, "--io-adaptor")
        self.assertEqual(rc, 1)
        self.assertIn(f"[PROOF_PART_CHAINED] {PART_ENTRY}: parent `{PARENT_SPEC}` declares `proof_part_of` itself", err)
        self.assertIn(f"[UNREGISTERED_QNT] {PART_SPEC}: ", err)

    def test_no_verdict_exempts_no_part(self) -> None:
        silent = subprocess.CompletedProcess([], 0, stdout="[]", stderr="")
        broken = subprocess.CompletedProcess([], 1, stdout="", stderr="no verdict")
        for completed, detail in ((silent, "xtask must print 1 verdicts"), (broken, "no verdict")):
            with (
                self.subTest(detail=detail),
                unittest.mock.patch.object(gate_proof_parts.subprocess, "run", return_value=completed),
            ):
                found: list[gate_scan.Violation] = []
                entries = [(PART_ENTRY, json.loads((self.root / PART_ENTRY).read_text(encoding="utf-8")))]
                exempt = gate_proof_parts.replay_exempt_proof_parts(self.root, entries, [], found)
                self.assertEqual(exempt, set())
                self.assertEqual(found, [gate_scan.Violation("PROOF_PART_VERDICT_FAILED", "tools/xtask", detail)])

    def test_a_part_cannot_be_its_own_parent(self) -> None:
        self.edit(PART_ENTRY, proof_part_of=PART_SPEC)
        self.assert_rejected("PROOF_PART_SELF_REFERENCE", PART_ENTRY, PART_SPEC)

    def test_a_part_declares_no_state(self) -> None:
        write_text(self.root, PART_SPEC, PART_QNT.replace("  action init", "  var smuggled: int\n  action init"))
        self.assert_rejected("PROOF_PART_DECLARES_STATE", PART_SPEC, "declares `var smuggled`")

    def test_a_part_declares_no_run(self) -> None:
        write_text(self.root, PART_SPEC, PART_QNT.replace("  val inv", "  run smuggledTest = init\n  val inv"))
        self.assert_rejected("PROOF_PART_DECLARES_RUN", PART_SPEC, "declares `run smuggledTest`")

    def test_a_part_imports_no_state_that_its_parent_does_not_import(self) -> None:
        state_import = '  import channel_state as own from "./channel_state"\n'
        write_text(self.root, f"{TOKIO_SPECS}/channel_state.qnt", "module channel_state {\n  var x: int\n}\n")
        write_text(self.root, PART_SPEC, PART_QNT.replace("  action init", f"{state_import}  action init"))
        self.assert_rejected("PROOF_PART_DECLARES_STATE", PART_SPEC, "channel_state.qnt")
        write_text(self.root, PARENT_SPEC, PARENT_QNT.replace("  var n", f"{state_import}  var n"))
        self.assert_passes()

    def test_the_parent_must_be_an_existing_spec_in_the_repository(self) -> None:
        traversal = f"{TOKIO_SPECS}/../specs/tokio_channel.qnt"
        write_text(self.root, f"{TOKIO_SPECS}/notes.md", "")
        for parent in ("", "  ", 1, [PARENT_SPEC], f"{TOKIO_SPECS}/gone.qnt", f"{TOKIO_SPECS}/notes.md", traversal):
            with self.subTest(parent=parent):
                self.edit(PART_ENTRY, proof_part_of=parent)
                self.assert_rejected("PROOF_PART_INVALID_PARENT", PART_ENTRY, repr(parent))
        self.edit(PART_ENTRY, proof_part_of=str(self.root / PARENT_SPEC))
        self.assert_rejected("PROOF_PART_INVALID_PARENT", PART_ENTRY, "normalized repository-relative")
        entry = json.loads((self.root / PART_ENTRY).read_text(encoding="utf-8"))
        write_json(self.root, PART_ENTRY, {**entry, "proof_part_of": None})
        self.assert_rejected("PROOF_PART_INVALID_PARENT", PART_ENTRY, "got None")


class StripCommentsLexTest(unittest.TestCase):
    def test_char_literal_quote_does_not_start_fake_string(self) -> None:
        source = 'let q = \'"\'; // a "comment"\nlet s = "x"; // gone?\n'
        stripped = gate_scan.strip_comments(source)
        self.assertNotIn("comment", stripped)
        self.assertNotIn("gone?", stripped)
        self.assertIn("let q = '\"';", stripped)
        self.assertIn('let s = "x";', stripped)

    def test_char_literal_escapes_and_byte_chars_do_not_break_comments(self) -> None:
        source = (
            "let a = '\\''; // c1\n"
            "let b = '\\\"'; // c2\n"
            "let c = '\\\\'; // c3\n"
            'let d = b\'"\'; // "c4"\n'
            "let e = '\\x22'; // c5\n"
            "let f = '\\u{00_22}'; // c6\n"
        )
        stripped = gate_scan.strip_comments(source)
        for marker in ("c1", "c2", "c3", "c4", "c5", "c6"):
            self.assertNotIn(marker, stripped)

    def test_raw_strings_preserve_comment_tokens_and_raw_idents_do_not_open_strings(self) -> None:
        source = (
            'let a = r"// keep1"; // drop1\n'
            'let b = r#"/* keep2 */ "quoted""#; /* drop2 */\n'
            'let c = br#"// keep3"#; // drop3\n'
            'let d = cr#"/* keep4 */"#; // drop4\n'
            'let r#match = "ok"; // drop5\n'
        )
        stripped = gate_scan.strip_comments(source)
        for kept in ("keep1", "keep2", "keep3", "keep4", "r#match"):
            self.assertIn(kept, stripped)
        for dropped in ("drop1", "drop2", "drop3", "drop4", "drop5"):
            self.assertNotIn(dropped, stripped)

    def test_string_escapes_distinguish_escaped_quote_from_escaped_backslash(self) -> None:
        source = (
            'let a = "escaped \\" // keep_in_str"; // drop_after_str\nlet b = "escaped \\\\"; // drop_after_backslash\n'
        )
        stripped = gate_scan.strip_comments(source)
        self.assertIn("keep_in_str", stripped)
        self.assertNotIn("drop_after_str", stripped)
        self.assertNotIn("drop_after_backslash", stripped)

    def test_lifetimes_are_not_misread_as_char_literals(self) -> None:
        source = (
            "fn borrow<'a, 'b>(x: &'a str, y: &'b str) -> &'a str where 'a: 'b {\n"
            '  let _s: &\'static str = "// keep_static"; // drop_lifetime_comment\n'
            "  let _ = (x, y); // drop_end\n"
            "  x\n"
            "}\n"
        )
        stripped = gate_scan.strip_comments(source)
        self.assertIn("fn borrow<'a, 'b>", stripped)
        self.assertIn("keep_static", stripped)
        self.assertNotIn("drop_lifetime_comment", stripped)
        self.assertNotIn("drop_end", stripped)

    def test_nested_block_comments_are_stripped(self) -> None:
        source = "let x = /* outer /* inner */ still_comment */ 1; // tail\n"
        stripped = gate_scan.strip_comments(source)
        self.assertNotIn("outer", stripped)
        self.assertNotIn("inner", stripped)
        self.assertNotIn("still_comment", stripped)
        self.assertNotIn("tail", stripped)
        self.assertIn("let x =", stripped)
        self.assertIn("1;", stripped)

    def test_lex_rust_preserves_offsets_and_masks_literals_without_masking_lifetimes(self) -> None:
        source = "fn f<'a>(_s: &'a str) { let _ = ('}', '\\u{7d}', r#\"}\"#, \"}\"); // }\n}\n"
        code, masked = gate_scan.lex_rust(source)
        self.assertEqual(len(code), len(source))
        self.assertEqual(len(masked), len(source))
        self.assertIn("'a", masked)
        open_brace = masked.index("{") + 1
        self.assertEqual(
            gate_scan.extract_brace_body(code, open_brace).strip(), "let _ = ('}', '\\u{7d}', r#\"}\"#, \"}\");"
        )


class TestTwoLevelAndHiddenCrates(unittest.TestCase):
    """2-level crate layout and hidden-crate negative controls (#2184)."""

    def _build_two_level_repo(self, root: Path) -> None:
        members = (
            ("fraktor-actor", "crates/actor/bundle"),
            ("fraktor-actor-kernel", "crates/actor/kernel"),
            ("fraktor-actor-adaptor-std", "crates/actor/adaptor-std"),
            ("fraktor-actor-adaptor-tokio", "crates/actor/adaptor-tokio"),
        )
        write_text(
            root,
            "Cargo.toml",
            "[workspace]\nmembers = [\n" + "".join(f'  "{d}",\n' for _, d in members) + ']\nresolver = "2"\n',
        )
        for name, rel_dir in members:
            write_text(
                root, f"{rel_dir}/Cargo.toml", f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2021"\n'
            )
            write_text(root, f"{rel_dir}/src/lib.rs", "")
        write_text(
            root,
            "crates/actor/bundle/specs/sample.qnt",
            "module sample {\n  var x: int\n  action init = { x' = 0 }\n  run sampleRunTest = init\n}\n",
        )
        # Uses `crate::` from inside `crates/actor/bundle` to prove same-crate detection works in 2-level layout.
        same_crate_mbt = VALID_SAMPLE_MBT_RS.replace("use fraktor_actor::ActorSystem;", "use crate::ActorSystem;")
        write_text(root, "crates/actor/bundle/tests/sample_mbt_test.rs", same_crate_mbt)
        write_text(root, "crates/actor/bundle/tests/sample_traces.json", "[]\n")
        write_text(root, "scripts/quint_run_fixtures.py", "# generator\n")
        write_text(root, "crates/actor/adaptor-std/src/io_error.rs", "pub struct IoError;\n")
        write_text(
            root,
            "crates/actor/adaptor-tokio/src/channel.rs",
            "use std::sync::Mutex;\npub struct TokioChannel(Mutex<usize>);\n",
        )
        write_text(
            root,
            "crates/actor/adaptor-tokio/specs/tokio_channel.qnt",
            "module tokio_channel {\n  var n: int\n  action init = { n' = 0 }\n  run channelTest = init\n}\n",
        )
        write_text(root, "crates/actor/adaptor-tokio/tests/channel_mbt_test.rs", VALID_IO_MBT_RS)
        write_text(root, "crates/actor/adaptor-tokio/tests/channel_traces.json", "[]\n")
        base = {
            "spec": "crates/actor/bundle/specs/sample.qnt",
            "source": "crates/actor/bundle/tests/sample_mbt_test.rs",
            "layer": "runtime",
            "target_crate": "fraktor-actor",
            "mode": "fixture",
            "package": "fraktor-actor",
            "target": "sample_mbt_test",
            "job": "check",
            "step": "cargo test",
            "fixture": "crates/actor/bundle/tests/sample_traces.json",
            "generator": "scripts/quint_run_fixtures.py",
        }
        write_json(
            root,
            "mbt-replays/sample.json",
            {**base, "role": "positive", "negative_controls": ["sample-mutants"], "test": "sample_replays_positive"},
        )
        write_json(
            root, "mbt-replays/sample-mutants.json", {**base, "role": "negative", "test": "sample_rejects_mutant"}
        )
        io_base = {
            "spec": "crates/actor/adaptor-tokio/specs/tokio_channel.qnt",
            "source": "crates/actor/adaptor-tokio/tests/channel_mbt_test.rs",
            "layer": "io-adaptor",
            "target_crate": "fraktor-actor-adaptor-tokio",
            "mode": "fixture",
            "package": "fraktor-actor-adaptor-tokio",
            "target": "channel_mbt_test",
            "job": "check",
            "step": "cargo test",
            "fixture": "crates/actor/adaptor-tokio/tests/channel_traces.json",
            "generator": "scripts/quint_run_fixtures.py",
        }
        write_json(
            root,
            "mbt-replays/io-channel.json",
            {
                **io_base,
                "role": "positive",
                "negative_controls": ["io-channel-mut"],
                "test": "channel_replays_positive",
            },
        )
        write_json(
            root, "mbt-replays/io-channel-mut.json", {**io_base, "role": "negative", "test": "channel_rejects_mutant"}
        )
        write_json(root, "quint-verify/sample.json", {"spec": "crates/actor/bundle/specs/sample.qnt"})
        write_json(root, "quint-verify/io.json", {"spec": "crates/actor/adaptor-tokio/specs/tokio_channel.qnt"})

    def test_two_level_layout_passes_and_catches_io_uncovered_and_hidden_crate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._build_two_level_repo(root)
            self.assertEqual(gate.check_repository(root), [])
            self.assertEqual(gate.check_repository(root, io_adaptor_only=True), [])

            # Uncovered stateful file in 2-level adaptor-std fails.
            stateful = root / "crates/actor/adaptor-std/src/stateful.rs"
            stateful.write_text("use std::sync::Mutex;\npub struct S(Mutex<u8>);\n", encoding="utf-8")
            codes = {v.code for v in gate.check_repository(root, io_adaptor_only=True)}
            self.assertIn("IO_ADAPTOR_UNCOVERED_STATEFUL_FILE", codes)
            stateful.unlink()

            # Hidden crate under crates/ fails and names the manifest.
            write_text(
                root,
                "crates/stream/kernel/Cargo.toml",
                '[package]\nname = "fraktor-stream-kernel"\nversion = "0.1.0"\nedition = "2021"\n',
            )
            write_text(root, "crates/stream/kernel/src/lib.rs", "")
            violations = gate.check_repository(root)
            self.assertTrue(
                any(
                    v.code == "WORKSPACE_CRATES_ERROR" and "crates/stream/kernel/Cargo.toml" in v.detail
                    for v in violations
                ),
                violations,
            )

    def test_missing_io_adaptor_crate_fails_in_both_modes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._build_two_level_repo(root)
            shutil.rmtree(root / "crates/actor/adaptor-std")
            write_text(
                root,
                "Cargo.toml",
                '[workspace]\nmembers = [\n  "crates/actor/bundle",\n  "crates/actor/kernel",\n  "crates/actor/adaptor-tokio",\n]\nresolver = "2"\n',
            )
            for io_only in (False, True):
                with self.subTest(io_adaptor_only=io_only):
                    violations = gate.check_repository(root, io_adaptor_only=io_only)
                    self.assertTrue(
                        any(
                            v.code == "IO_ADAPTOR_CRATE_MISSING" and v.path == "fraktor-actor-adaptor-std"
                            for v in violations
                        ),
                        violations,
                    )

    def test_io_adaptor_crate_without_src_dir_fails_in_both_modes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._build_two_level_repo(root)
            shutil.rmtree(root / "crates/actor/adaptor-std/src")
            write_text(
                root,
                "crates/actor/adaptor-std/Cargo.toml",
                '[package]\nname = "fraktor-actor-adaptor-std"\nversion = "0.1.0"\nedition = "2021"\n\n'
                '[[bin]]\nname = "adaptor_std"\npath = "main.rs"\n',
            )
            write_text(root, "crates/actor/adaptor-std/main.rs", "fn main() {}\n")
            for io_only in (False, True):
                with self.subTest(io_adaptor_only=io_only):
                    violations = gate.check_repository(root, io_adaptor_only=io_only)
                    self.assertTrue(
                        any(
                            v.code == "IO_ADAPTOR_CRATE_MISSING"
                            and v.path == "crates/actor/adaptor-std/src"
                            and "fraktor-actor-adaptor-std" in v.detail
                            for v in violations
                        ),
                        violations,
                    )


if __name__ == "__main__":
    unittest.main()
