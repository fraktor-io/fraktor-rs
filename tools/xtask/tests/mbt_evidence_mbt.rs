// SPDX-License-Identifier: Apache-2.0
//! Real-path MBT replay of `tools/xtask/specs/mbt_evidence.qnt` (#1982).
//!
//! Every trace step creates a temporary repository and evidence directory,
//! invokes the compiled `mbt-evidence` binary (`record` and `verify`), and
//! compares the observed CLI verdict against the Quint model's verdict.

use serde_json::{json, Value};
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};
use tempfile::TempDir;

const EXPECTED_SPEC: &str = "tools/xtask/specs/sample.qnt";
const WRONG_SPEC: &str = "tools/xtask/specs/wrong.qnt";
const CONFLICT_SPEC: &str = "tools/xtask/specs/conflict.qnt";

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step: usize,
  action: String,
  field: &'static str,
  expected: String,
  actual: String,
}

fn binary() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .current_dir(env!("CARGO_MANIFEST_DIR"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "mbt-evidence", "--message-format=json"])
      .output()
      .expect("cargo build mbt-evidence");
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8_lossy(&output.stdout)
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| {
        if row["target"]["name"].as_str() == Some("mbt-evidence") {
          row["executable"].as_str().map(PathBuf::from)
        } else {
          None
        }
      })
      .expect("mbt-evidence executable path")
  })
}

fn run_cli(args: &[&str]) -> Output {
  Command::new(binary()).args(args).output().expect("execute mbt-evidence")
}

fn parse_verdict(output: &Output) -> String {
  if output.status.success() {
    return "ok".to_string();
  }
  assert_eq!(output.status.code(), Some(1), "unexpected exit status: {:?}", output.status);
  let stderr = String::from_utf8_lossy(&output.stderr);
  let first_line = stderr.lines().next().unwrap_or("");
  let rest = first_line.strip_prefix('[').unwrap_or_else(|| panic!("missing verdict bracket in stderr: {stderr}"));
  let (code, _) = rest.split_once(']').unwrap_or_else(|| panic!("unclosed verdict bracket in stderr: {stderr}"));
  code.to_string()
}

mod replay {
  use crate::{binary, parse_verdict, run_cli, Divergence, CONFLICT_SPEC, EXPECTED_SPEC, WRONG_SPEC};
  use serde_json::{json, Value};
  use std::fs;
  use tempfile::TempDir;

  pub(super) fn run_trace(trace_json: &str) -> Result<usize, Divergence> {
    let trace: Value = serde_json::from_str(trace_json).expect("valid Quint trace JSON");
    let states = trace["verdictsTest"].as_array().expect("verdictsTest array");
    assert!(!states.is_empty());

    for (step, state) in states.iter().enumerate() {
      let action = state["action"].as_str().expect("action");
      match action {
        | "init" | "step" => {},
        | other => panic!("unexpected Quint action `{other}` at step {step}"),
      }
      let expected = state["result"].as_str().expect("result");
      let current = &state["current"];
      let malformed = current["malformed"].as_bool().expect("malformed");
      let record_present = current["recordPresent"].as_bool().expect("recordPresent");
      let spec_matches = current["specMatches"].as_bool().expect("specMatches");
      let steps_replayed = current["stepsReplayed"].as_u64().expect("stepsReplayed");
      let conflicting_spec = current["conflictingSpec"].as_bool().expect("conflictingSpec");

      let dir = TempDir::new().expect("tempdir");
      let replays_dir = dir.path().join("mbt-replays");
      let evidence_dir = dir.path().join("evidence");
      fs::create_dir_all(&replays_dir).expect("create mbt-replays");
      fs::create_dir_all(&evidence_dir).expect("create evidence");

      let reg = json!({
        "spec": EXPECTED_SPEC,
        "manifest": "tools/xtask/Cargo.toml",
        "target": "sample_mbt",
        "test": "sample_replay"
      });
      fs::write(replays_dir.join("sample.json"), serde_json::to_string_pretty(&reg).expect("serialize reg"))
        .expect("write reg");

      let evidence_str = evidence_dir.to_str().expect("utf-8 evidence path");
      if record_present {
        let spec = if spec_matches { EXPECTED_SPEC } else { WRONG_SPEC };
        let steps_str = steps_replayed.to_string();
        let out = run_cli(&[
          "record",
          "--evidence",
          evidence_str,
          "--manifest",
          "tools/xtask/Cargo.toml",
          "--target",
          "sample_mbt",
          "--test",
          "sample_replay",
          "--spec",
          spec,
          "--steps",
          &steps_str,
          "--mode",
          "fixture",
          "--role",
          "positive",
        ]);
        assert!(out.status.success(), "record failed: {}", String::from_utf8_lossy(&out.stderr));
      }

      if conflicting_spec {
        let out = run_cli(&[
          "record",
          "--evidence",
          evidence_str,
          "--manifest",
          "tools/xtask/Cargo.toml",
          "--target",
          "sample_mbt",
          "--test",
          "sample_replay",
          "--spec",
          CONFLICT_SPEC,
          "--steps",
          "2",
        ]);
        assert!(out.status.success(), "conflict record failed: {}", String::from_utf8_lossy(&out.stderr));
      }

      if malformed {
        fs::write(evidence_dir.join("zz_corrupt.jsonl"), "{not-valid-json\n").expect("write corrupt jsonl");
      }

      let root_str = dir.path().to_str().expect("utf-8 root path");
      let verify = std::process::Command::new(binary())
        .args(["verify", root_str, "--evidence", evidence_str, "mbt-replays/sample.json"])
        .output()
        .expect("run verify");
      let actual = parse_verdict(&verify);

      if actual != expected {
        return Err(Divergence {
          step,
          action: action.to_string(),
          field: "result",
          expected: expected.to_string(),
          actual,
        });
      }
    }

    Ok(states.len())
  }
}

fn div(step: usize, field: &'static str, expected: &str, actual: &str) -> Divergence {
  Divergence { step, action: "step".into(), field, expected: expected.into(), actual: actual.into() }
}

#[test]
fn replays_mbt_evidence_trace() {
  assert_eq!(replay::run_trace(include_str!("mbt_evidence_traces.json")), Ok(8));
}

#[test]
fn zero_steps_accepted_diverges() {
  let err = replay::run_trace(include_str!("mbt_evidence_zero_steps_accepted_traces.json")).unwrap_err();
  assert_eq!(err, div(2, "result", "ok", "zero_steps"));
}

#[test]
fn wrong_spec_accepted_diverges() {
  let err = replay::run_trace(include_str!("mbt_evidence_wrong_spec_accepted_traces.json")).unwrap_err();
  assert_eq!(err, div(3, "result", "ok", "spec_mismatch"));
}

#[test]
fn missing_record_accepted_diverges() {
  let err = replay::run_trace(include_str!("mbt_evidence_missing_record_accepted_traces.json")).unwrap_err();
  assert_eq!(err, div(4, "result", "spec_mismatch", "missing_record"));
}

#[test]
fn malformed_ignored_diverges() {
  let err = replay::run_trace(include_str!("mbt_evidence_malformed_ignored_traces.json")).unwrap_err();
  assert_eq!(err, div(6, "result", "ok", "malformed_input"));
}

#[test]
fn env_var_single_file_and_package_scope_round_trip() {
  let dir = TempDir::new().expect("tempdir");
  let replays_dir = dir.path().join("mbt-replays");
  fs::create_dir_all(&replays_dir).expect("create mbt-replays");
  let reg = json!({
    "spec": EXPECTED_SPEC,
    "package": "fraktor-actor",
    "target": "bounded_stash_mbt_test",
    "test": "bounded_stash_replays_selected_runs"
  });
  fs::write(replays_dir.join("bounded-stash.json"), serde_json::to_string_pretty(&reg).expect("serialize"))
    .expect("write reg");

  let evidence_file = dir.path().join("evidence.jsonl");
  let record_out = Command::new(binary())
    .env("FRAKTOR_MBT_EVIDENCE_PATH", &evidence_file)
    .env_remove("FRAKTOR_MBT_EVIDENCE_DIR")
    .args([
      "record",
      "--package",
      "fraktor-actor",
      "--target",
      "bounded_stash_mbt_test",
      "--test",
      "bounded_stash_replays_selected_runs",
      "--spec",
      "./tools/xtask/specs/sample.qnt",
      "--steps",
      "12",
      "--mode",
      "quint-connect",
      "--role",
      "positive",
    ])
    .output()
    .expect("record via env");
  assert!(record_out.status.success(), "{}", String::from_utf8_lossy(&record_out.stderr));

  let verify_out = Command::new(binary())
    .env("FRAKTOR_MBT_EVIDENCE_PATH", &evidence_file)
    .env_remove("FRAKTOR_MBT_EVIDENCE_DIR")
    .args(["verify", dir.path().to_str().expect("utf-8 root"), "mbt-replays/bounded-stash.json"])
    .output()
    .expect("verify via env");
  assert!(verify_out.status.success(), "{}", String::from_utf8_lossy(&verify_out.stderr));
  let stdout = String::from_utf8_lossy(&verify_out.stdout);
  assert!(stdout.contains("verified 1 registration(s) against 1 evidence record(s)"), "{stdout}");
}
