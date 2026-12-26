// SPDX-License-Identifier: Apache-2.0
//! Replays tools/xtask/specs/quint_shards_balance.qnt against the real
//! `xtask quint-shards` (#1065): every state of every fixed run is fed to the
//! CLI as weights, and its report must equal the state's report. The mutant
//! traces come from broken copies of the spec (scripts/quint_fixtures/
//! quint_shards_balance.py), and the replay must reject each of them.
use quint_shards_domain::domain::{balanced_share, effective_shards, outlier_count, over_sharded, wall_floor};
use serde_json::Value;
use std::{
  io::Write,
  path::{Path, PathBuf},
  process::{Command, Stdio},
  sync::OnceLock,
};

const FIELD: &str = "quint_shards_balance_runs::quint_shards_balance::";

// The CI workflow replay package and xtask both run this test.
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

fn quint_shards(args: &[&str], input: &str) -> String {
  let mut child = Command::new(cli())
    .arg("quint-shards")
    .args(args)
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
  child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
  let output = child.wait_with_output().unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  String::from_utf8(output.stdout).unwrap()
}

fn value<'a>(report: &'a str, key: &str) -> &'a str {
  let prefix = format!("{key}=");
  report.lines().find_map(|line| line.strip_prefix(prefix.as_str())).unwrap_or_else(|| panic!("no {key} in {report}"))
}

fn outlier_names(report: &str) -> Vec<String> {
  report
    .lines()
    .filter_map(|line| line.strip_prefix("outlier="))
    .map(|rest| rest.split_once(' ').unwrap().1.to_string())
    .collect()
}

fn field<'a>(state: &'a Value, name: &str) -> &'a Value {
  &state[format!("{FIELD}{name}")]
}

fn number(value: &Value) -> u64 {
  value.as_u64().unwrap_or_else(|| panic!("not a number: {value}"))
}

/// The CLI's report for the state's weights and configuration, against the state's report.
fn check_state(run: &str, step: usize, state: &Value) -> Result<(), String> {
  let weights: Vec<u64> = field(state, "weights").as_array().unwrap().iter().map(number).collect();
  let input: String = weights.iter().enumerate().map(|(i, w)| format!("item{i} {w}\n")).collect();
  let (shards, workers, budget) =
    (number(field(state, "shards")), number(field(state, "workers")), number(field(state, "budget")));
  let report = quint_shards(
    &["--shards", &shards.to_string(), "--workers", &workers.to_string(), "--budget-ms", &budget.to_string()],
    &input,
  );
  let expected = field(state, "report");
  let outliers: Vec<String> =
    expected["outliers"].as_array().unwrap().iter().map(|i| format!("item{}", number(i))).collect();
  let domain = [
    ("share_ms", balanced_share(&weights, shards, workers).to_string()),
    ("floor_ms", wall_floor(&weights, shards, workers).to_string()),
    ("k_eff", effective_shards(&weights, workers).to_string()),
    ("over_sharded", over_sharded(&weights, shards, workers).to_string()),
    ("outliers", outlier_count(&weights, budget).to_string()),
  ];
  for (key, from_domain) in domain {
    if value(&report, key) != from_domain {
      return Err(format!("{run} step {step}: the CLI prints {key}={}, the domain {from_domain}", value(&report, key)));
    }
  }
  let pairs = [
    ("total_ms", number(&expected["total"]).to_string()),
    ("w_max_ms", number(&expected["wMax"]).to_string()),
    ("share_ms", number(&expected["share"]).to_string()),
    ("floor_ms", number(&expected["floor"]).to_string()),
    ("k_eff", number(&expected["kEff"]).to_string()),
    ("over_sharded", expected["overSharded"].as_bool().unwrap().to_string()),
    ("outliers", outliers.len().to_string()),
  ];
  for (key, want) in pairs {
    let got = value(&report, key);
    if got != want {
      return Err(format!("{run} step {step} ({}): {key} is {got}, the spec says {want}", state["action"]));
    }
  }
  if outlier_names(&report) != outliers {
    return Err(format!("{run} step {step}: outliers {:?}, the spec says {outliers:?}", outlier_names(&report)));
  }
  Ok(())
}

/// Every state of every run, in order; the number of states replayed.
fn replay(fixture: &str) -> Result<usize, String> {
  let runs: serde_json::Map<String, Value> = serde_json::from_str(fixture).unwrap();
  let mut steps = 0;
  for (run, states) in &runs {
    for (step, state) in states.as_array().unwrap().iter().enumerate() {
      check_state(run, step, state)?;
      steps += 1;
    }
  }
  Ok(steps)
}

#[test]
fn quint_shards_balance_replay() {
  let steps = replay(include_str!("data/quint_shards_balance_traces.json")).unwrap_or_else(|error| panic!("{error}"));
  assert_eq!(steps, 20);
}

#[test]
fn quint_shards_balance_replay_rejects_the_outlier_at_budget_mutant() {
  let error = replay(include_str!("data/quint_shards_balance_outlier_at_budget_traces.json"))
    .expect_err("the mutant must be rejected");
  assert!(error.contains("outliers"), "{error}");
}

#[test]
fn quint_shards_balance_replay_rejects_the_k_eff_ignores_workers_mutant() {
  let error = replay(include_str!("data/quint_shards_balance_k_eff_ignores_workers_traces.json"))
    .expect_err("the mutant must be rejected");
  assert!(error.contains("k_eff"), "{error}");
}

#[test]
fn quint_shards_balance_replay_rejects_the_over_sharded_at_k_eff_mutant() {
  let error = replay(include_str!("data/quint_shards_balance_over_sharded_at_k_eff_traces.json"))
    .expect_err("the mutant must be rejected");
  assert!(error.contains("over_sharded"), "{error}");
}

/// The spec timings of `quint (specs 1/4..4/4)` in CI run 50194080845 (main, 2026-12-18): 4 shards
/// of 4 workers each. fsm_timing.qnt alone outlasts the balanced share, and 3 shards reach the
/// same floor.
#[test]
fn real_spec_weights_flag_fsm_timing() {
  let weights = include_str!("data/quint_spec_weights.txt");
  let report = quint_shards(&["--shards", "4", "--workers", "4"], weights);
  assert_eq!(value(&report, "items"), "338");
  assert_eq!(value(&report, "w_max_ms"), "515000");
  assert_eq!(value(&report, "share_ms"), "372813");
  assert_eq!(value(&report, "floor_ms"), "515000");
  assert_eq!(value(&report, "k_eff"), "3");
  assert_eq!(value(&report, "over_sharded"), "true");
  assert_eq!(outlier_names(&report), ["crates/actor/kernel/specs/interface/fsm_timing_contract.qnt"]);

  // The 459 s that issue #1065 cites is still the only outlier, but then 4 shards are not too many.
  let issue: String = weights
    .lines()
    .map(|line| match line.split_once(' ') {
      | Some((name @ "crates/actor/kernel/specs/interface/fsm_timing_contract.qnt", _)) => format!("{name} 459000\n"),
      | _ => format!("{line}\n"),
    })
    .collect();
  let report = quint_shards(&["--shards", "4", "--workers", "4"], &issue);
  assert_eq!(outlier_names(&report), ["crates/actor/kernel/specs/interface/fsm_timing_contract.qnt"]);
  assert_eq!(value(&report, "k_eff"), "4");
  assert_eq!(value(&report, "over_sharded"), "false");
}

/// `--fixtures-log` reads the `[fixture]` lines of scripts/quint_run_fixtures.py out of a CI log.
#[test]
fn fixtures_log_lines_are_read() {
  let log = "2026-12-18T00:51:04.0Z ::group::scripts/quint_run_fixtures.py --check --shard=1/3\n\
             2026-12-18T00:52:04.0Z [fixture] actor_cell: 60000ms (60.0s)\n\
             2026-12-18T00:52:05.0Z [fixture] fsm_timing: 300000ms (300.0s)\n\
             2026-12-18T00:52:06.0Z [fixture] mailbox: 30000ms (30.0s)\n";
  let report = quint_shards(&["--shards", "3", "--workers", "1", "--fixtures-log"], log);
  assert_eq!(value(&report, "items"), "3");
  assert_eq!(value(&report, "total_ms"), "390000");
  assert_eq!(value(&report, "k_eff"), "2");
  assert_eq!(value(&report, "over_sharded"), "true");
  assert_eq!(outlier_names(&report), ["fsm_timing"]);
}
