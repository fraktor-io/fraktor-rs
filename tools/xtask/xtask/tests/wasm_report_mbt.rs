// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use serde_json::{json, Value};
use tempfile::tempdir;
use wasm_report_domain::{check_reports, GenerationCounts, RuntimeReport, Verdict};

fn cli() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .unwrap()
  })
}

fn run_cli(root: &Path, args: &[&str]) -> Output {
  Command::new(cli()).arg("wasm").args(args).current_dir(root).output().unwrap()
}

/// A change to the JSON report the CLI reads, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// Sets `ok: false` on the Node report where the trace has `ok: true`.
  OkFalse,
  /// Changes the browser report's `artifactSha256` where the trace has matching digests.
  DigestMismatch,
  /// Sets `openTimers: 1` on the Node report where the trace has `0`.
  OpenTimers,
  /// Sets `pendingPumps: 1` on the browser report where the trace has `0`.
  PendingPumps,
  /// Changes generation 1's `pongs` count in the browser report.
  GenerationCounts,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

fn parse_int(v: &Value) -> u64 {
  if let Some(n) = v.as_u64() {
    return n;
  }
  v["#bigint"].as_str().unwrap().parse::<u64>().unwrap()
}

fn decode_report(v: &Value) -> RuntimeReport {
  let generations = v["generations"]
    .as_array()
    .unwrap()
    .iter()
    .map(|g| GenerationCounts {
      generation: u32::try_from(parse_int(&g["gen"])).unwrap(),
      pongs:      parse_int(&g["pongs"]),
      ticks:      parse_int(&g["ticks"]),
    })
    .collect();
  RuntimeReport {
    artifact_sha256: v["digest"].as_str().unwrap().as_bytes().to_vec(),
    ok: v["ok"].as_bool().unwrap(),
    open_timers: parse_int(&v["openTimers"]),
    pending_pumps: parse_int(&v["pendingPumps"]),
    generations,
  }
}

fn verdict_str(v: Verdict) -> &'static str {
  match v {
    | Verdict::Pass => "pass",
    | Verdict::NodeNotOk => "node-not-ok",
    | Verdict::BrowserNotOk => "browser-not-ok",
    | Verdict::EmptyArtifactDigest => "empty-artifact-digest",
    | Verdict::ArtifactDigestMismatch => "artifact-digest-mismatch",
    | Verdict::OpenTimersRemaining => "open-timers-remaining",
    | Verdict::PendingPumpsRemaining => "pending-pumps-remaining",
    | Verdict::EmptyGenerations => "empty-generations",
    | Verdict::GenerationCountsMismatch => "generation-counts-mismatch",
  }
}

fn to_json(runtime: &str, report: &RuntimeReport) -> Value {
  let generations: Vec<Value> = report
    .generations
    .iter()
    .map(|g| json!({"generation": g.generation, "pongs": g.pongs, "ticks": g.ticks}))
    .collect();
  json!({
    "runtime": runtime,
    "artifactSha256": String::from_utf8_lossy(&report.artifact_sha256),
    "ok": report.ok,
    "openTimers": report.open_timers,
    "pendingPumps": report.pending_pumps,
    "generations": generations,
  })
}

fn apply_mutant(mut node: RuntimeReport, mut browser: RuntimeReport, mutant: Mutant) -> (RuntimeReport, RuntimeReport) {
  match mutant {
    | Mutant::None => {},
    | Mutant::OkFalse => {
      node.ok = false;
    },
    | Mutant::DigestMismatch => {
      browser.artifact_sha256 = b"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc".to_vec();
    },
    | Mutant::OpenTimers => {
      node.open_timers = 1;
    },
    | Mutant::PendingPumps => {
      browser.pending_pumps = 1;
    },
    | Mutant::GenerationCounts => {
      if let Some(first) = browser.generations.first_mut() {
        first.pongs = first.pongs.saturating_add(1);
      }
    },
  }
  (node, browser)
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/wasm_report.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 11);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let expected = state["result"].as_str().unwrap();
    let node = decode_report(&state["nodeReport"]);
    let browser = decode_report(&state["browserReport"]);

    let domain_verdict = verdict_str(check_reports(&node, &browser));
    if domain_verdict != expected {
      return Err(Divergence {
        step,
        action,
        field: "domain",
        expected: expected.to_string(),
        actual: domain_verdict.to_string(),
      });
    }

    let (cli_node, cli_browser) = apply_mutant(node, browser, mutant);
    let root = tempdir().unwrap();
    fs::write(root.path().join("node.json"), format!("{}\n", to_json("node", &cli_node))).unwrap();
    fs::write(root.path().join("browser.json"), format!("{}\n", to_json("browser", &cli_browser))).unwrap();
    let output = run_cli(root.path(), &["check-reports", "node.json", "browser.json"]);
    let want_exit = if expected == "pass" { Some(0) } else { Some(1) };
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    let reason_matches = expected == "pass" || stderr.contains(&format!("({expected})"));
    if output.status.code() != want_exit || !reason_matches {
      return Err(Divergence {
        step,
        action,
        field: "cli",
        expected: format!("{expected} (exit {want_exit:?})"),
        actual: format!("exit {:?}: {stderr}", output.status.code()),
      });
    }
  }
  Ok(())
}

#[test]
fn replays_wasm_report_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn ok_false_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "cli",
    expected: "pass (exit Some(0))".to_string(),
    actual:   "exit Some(1): wasm report check failed (node-not-ok): node=node.json browser=browser.json".to_string(),
  };
  assert_eq!(replay(Mutant::OkFalse), Err(divergence));
}

#[test]
fn digest_mismatch_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "cli",
    expected: "pass (exit Some(0))".to_string(),
    actual:   "exit Some(1): wasm report check failed (artifact-digest-mismatch): node=node.json browser=browser.json"
      .to_string(),
  };
  assert_eq!(replay(Mutant::DigestMismatch), Err(divergence));
}

#[test]
fn open_timers_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "cli",
    expected: "pass (exit Some(0))".to_string(),
    actual:   "exit Some(1): wasm report check failed (open-timers-remaining): node=node.json browser=browser.json"
      .to_string(),
  };
  assert_eq!(replay(Mutant::OpenTimers), Err(divergence));
}

#[test]
fn pending_pumps_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "cli",
    expected: "pass (exit Some(0))".to_string(),
    actual:   "exit Some(1): wasm report check failed (pending-pumps-remaining): node=node.json browser=browser.json"
      .to_string(),
  };
  assert_eq!(replay(Mutant::PendingPumps), Err(divergence));
}

#[test]
fn generation_counts_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "cli",
    expected: "pass (exit Some(0))".to_string(),
    actual:
      "exit Some(1): wasm report check failed (generation-counts-mismatch): node=node.json browser=browser.json"
        .to_string(),
  };
  assert_eq!(replay(Mutant::GenerationCounts), Err(divergence));
}
