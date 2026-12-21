// SPDX-License-Identifier: Apache-2.0
//! Real-path replay of `tools/xtask/specs/retry_backoff.qnt` (#2090).
//!
//! Each trace state is replayed through both `retry_backoff_domain::plan_wait` and the real
//! `xtask retry-backoff plan` CLI binary. Every negative-control mutant asserts the exact first
//! diverging step, action, field, expected value, and actual value.
use std::{
  path::{Path, PathBuf},
  process::Command,
  sync::OnceLock,
};

use retry_backoff_domain::{plan_wait, BackoffPolicy};
use serde_json::Value;

fn xtask() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    if let Some(path) = option_env!("CARGO_BIN_EXE_xtask") {
      return PathBuf::from(path);
    }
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
      .expect("built xtask CLI")
  })
}

fn opt_u64(value: i64) -> Option<u64> {
  if value < 0 {
    None
  } else {
    Some(value as u64)
  }
}

fn observe_cli(policy: BackoffPolicy, attempt: u32, total_waited_ms: u64, remaining_ms: Option<u64>) -> i64 {
  let mut cmd = Command::new(xtask());
  cmd.args([
    "retry-backoff",
    "plan",
    "--initial-ms",
    &policy.initial_delay_ms.to_string(),
    "--max-ms",
    &policy.max_delay_ms.to_string(),
    "--multiplier",
    &policy.multiplier.to_string(),
    "--max-attempts",
    &policy.max_attempts.to_string(),
    "--attempt",
    &attempt.to_string(),
    "--waited-ms",
    &total_waited_ms.to_string(),
  ]);
  if let Some(cap) = policy.max_total_wait_ms {
    cmd.args(["--max-total-ms", &cap.to_string()]);
  }
  if let Some(rem) = remaining_ms {
    cmd.args(["--remaining-ms", &rem.to_string()]);
  }
  let output = cmd.output().unwrap();
  assert_eq!(output.status.code(), Some(0), "retry-backoff: {}", String::from_utf8_lossy(&output.stderr));
  let stdout = String::from_utf8(output.stdout).unwrap();
  let trimmed = stdout.trim();
  if trimmed == "stop" {
    -1
  } else if let Some(rest) = trimmed.strip_prefix("wait=") {
    rest.parse::<i64>().expect("numeric wait output")
  } else {
    panic!("unexpected CLI output: {trimmed}");
  }
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step: usize,
  action: String,
  field: String,
  expected: i64,
  actual: i64,
}

fn replay(trace: &str) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(trace).expect("expected a Quint retry_backoff trace");
  let states = trace["scheduleTest"].as_array().unwrap();
  assert_eq!(states.len(), 14);
  for (step, state) in states.iter().enumerate() {
    let action = state["action"].as_str().unwrap();
    let current = &state["current"];
    let expected = state["result"].as_i64().unwrap();

    let policy = BackoffPolicy::new(
      current["initialDelayMs"].as_u64().unwrap(),
      current["maxDelayMs"].as_u64().unwrap(),
      current["multiplier"].as_u64().unwrap() as u32,
      current["maxAttempts"].as_u64().unwrap() as u32,
      opt_u64(current["maxTotalWaitMs"].as_i64().unwrap()),
    );
    let attempt = current["attemptIdx"].as_u64().unwrap() as u32;
    let total_waited_ms = current["totalWaitedMs"].as_u64().unwrap();
    let remaining_ms = opt_u64(current["remainingMs"].as_i64().unwrap());

    let actual_domain = plan_wait(policy, attempt, total_waited_ms, remaining_ms).map_or(-1, |ms| ms as i64);
    if actual_domain != expected {
      return Err(Divergence { step, action: action.into(), field: "result".into(), expected, actual: actual_domain });
    }

    let actual_cli = observe_cli(policy, attempt, total_waited_ms, remaining_ms);
    if actual_cli != expected {
      return Err(Divergence { step, action: action.into(), field: "cli.result".into(), expected, actual: actual_cli });
    }
  }
  Ok(())
}

#[test]
fn replays_retry_backoff_trace() {
  assert_eq!(replay(include_str!("data/retry_backoff_traces.json")), Ok(()));
}

#[test]
fn no_max_cap_diverges() {
  assert_eq!(
    replay(include_str!("data/retry_backoff_no_max_cap_traces.json")),
    Err(Divergence { step: 5, action: "step".into(), field: "result".into(), expected: 320, actual: 250 })
  );
}

#[test]
fn ignore_attempt_cap_diverges() {
  assert_eq!(
    replay(include_str!("data/retry_backoff_ignore_attempt_cap_traces.json")),
    Err(Divergence { step: 10, action: "step".into(), field: "result".into(), expected: 100, actual: -1 })
  );
}

#[test]
fn ignore_total_wait_cap_diverges() {
  assert_eq!(
    replay(include_str!("data/retry_backoff_ignore_total_wait_cap_traces.json")),
    Err(Divergence { step: 8, action: "step".into(), field: "result".into(), expected: 4000, actual: 500 })
  );
}

#[test]
fn ignore_remaining_cap_diverges() {
  assert_eq!(
    replay(include_str!("data/retry_backoff_ignore_remaining_cap_traces.json")),
    Err(Divergence { step: 6, action: "step".into(), field: "result".into(), expected: 20, actual: 15 })
  );
}

#[test]
fn constant_no_doubling_diverges() {
  assert_eq!(
    replay(include_str!("data/retry_backoff_constant_no_doubling_traces.json")),
    Err(Divergence { step: 1, action: "step".into(), field: "result".into(), expected: 1000, actual: 2000 })
  );
}
