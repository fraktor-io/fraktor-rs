// SPDX-License-Identifier: Apache-2.0
// Replays claude_review_keys.qnt through the real `xtask claude-review order` and
// `xtask claude-review next`: the try order for the time and the registered keys, then one
// `next` per attempt, fed the conclusion and execution log that attempt would leave behind.
use serde_json::{json, Value};
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::id,
  sync::atomic::{AtomicUsize, Ordering},
};
use workflow_verify::xtask_cli;

/// A world in which one input disagrees with the trace on purpose.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  /// Reports key 2 as registered although the trace has it unset.
  RegisterKey2,
  /// Repeats the first key in the order handed to `next`.
  ReuseFailedKey,
  /// Reports the attempt's own failure as a rate limit.
  OtherAsKeyFailure,
  /// Reports a key failure as a failure of the review itself.
  KeyFailureAsOther,
  /// Keeps the clock at zero, so the order never rotates.
  FrozenClock,
}

fn scratch() -> PathBuf {
  static RUNS: AtomicUsize = AtomicUsize::new(0);
  let dir = env::temp_dir().join(format!("claude-review-keys-{}-{}", id(), RUNS.fetch_add(1, Ordering::Relaxed)));
  fs::create_dir(&dir).unwrap();
  dir
}

fn int(value: &Value) -> u64 {
  value["#bigint"].as_str().unwrap().parse().unwrap()
}

fn strings(value: &Value) -> Vec<String> {
  value.as_array().unwrap().iter().map(|v| v.as_str().unwrap().to_owned()).collect()
}

fn outputs(file: &Path) -> Vec<(String, String)> {
  fs::read_to_string(file)
    .unwrap()
    .lines()
    .filter_map(|line| line.split_once('=').map(|(k, v)| (k.to_owned(), v.to_owned())))
    .collect()
}

fn get(lines: &[(String, String)], key: &str) -> String {
  lines.iter().rev().find(|(k, _)| k == key).map(|(_, v)| v.clone()).unwrap_or_default()
}

fn order(dir: &Path, unix: u64, flags: [bool; 3]) -> (bool, String) {
  let out_file = dir.join("order.out");
  fs::write(&out_file, "").unwrap();
  let out = xtask_cli()
    .args(["claude-review", "order"])
    .env_clear()
    .env("UNIX_SECONDS", unix.to_string())
    .env("KEY_1_SET", flags[0].to_string())
    .env("KEY_2_SET", flags[1].to_string())
    .env("KEY_3_SET", flags[2].to_string())
    .env("GITHUB_OUTPUT", &out_file)
    .output()
    .unwrap();
  (out.status.success(), get(&outputs(&out_file), "order"))
}

/// The conclusion and execution log an attempt with this result leaves behind.
fn attempt_log(dir: &Path, result: &str, tried: usize) -> (String, PathBuf) {
  let log = dir.join(format!("execution-{tried}.json"));
  let messages = match result {
    | "ok" => json!([{"type": "result", "subtype": "success", "is_error": false}]),
    | "key" => json!([
      {"type": "system", "subtype": "api_retry", "error": "rate_limit", "error_status": 429},
      {"type": "assistant", "error": "rate_limit", "message": {}},
      {"type": "result", "subtype": "success", "is_error": true},
    ]),
    | _ => json!([{"type": "result", "subtype": "error_max_turns", "is_error": true, "errors": ["max turns"]}]),
  };
  fs::write(&log, messages.to_string()).unwrap();
  (if result == "ok" { "success" } else { "failure" }.to_owned(), log)
}

/// Runs `next` for attempt `tried` and returns `(go, key, reason)`.
fn next(dir: &Path, order: &str, tried: usize, last: Option<(String, PathBuf)>) -> (String, String, String) {
  let out_file = dir.join(format!("next-{tried}.out"));
  let summary = dir.join("summary.md");
  fs::write(&out_file, "").unwrap();
  let mut cmd = xtask_cli();
  cmd
    .args(["claude-review", "next"])
    .env_clear()
    .env("ORDER", order)
    .env("TRIED", tried.to_string())
    .env("GITHUB_OUTPUT", &out_file)
    .env("GITHUB_STEP_SUMMARY", &summary);
  if let Some((conclusion, log)) = last {
    cmd.env("CONCLUSION", conclusion).env("EXECUTION_FILE", log);
  }
  let out = cmd.output().unwrap();
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
  let lines = outputs(&out_file);
  (get(&lines, "go"), get(&lines, "key"), get(&lines, "reason"))
}

fn final_code(reason: &str) -> &'static str {
  match reason {
    | "reviewed" => "reviewed",
    | r if r.starts_with("stopped") => "stopped",
    | r if r.contains("every registered key failed") => "exhausted",
    | r if r.contains("no CLAUDE_API_KEY_1") => "unconfigured",
    | _ => "unknown",
  }
}

/// One run: the order, the attempts, and why it ended.
fn execute(state: &Value, mutant: Option<Mutant>) -> (String, Vec<String>, String) {
  let dir = scratch();
  let run = &state["run"];
  let flags: Vec<bool> = run["flags"].as_array().unwrap().iter().map(|f| f.as_bool().unwrap()).collect();
  let mut flags = [flags[0], flags[1], flags[2]];
  if mutant == Some(Mutant::RegisterKey2) {
    flags[1] = true;
  }
  let unix = if mutant == Some(Mutant::FrozenClock) { 0 } else { int(&run["unix"]) };
  let results = strings(&run["results"]);
  let (ok, mut listed) = order(&dir, unix, flags);
  assert!(ok, "order failed");
  if mutant == Some(Mutant::ReuseFailedKey) {
    let places: Vec<&str> = listed.split(',').collect();
    listed = format!("{},{},{}", places[0], places[0], places[2]);
  }
  let mut attempts = vec![];
  let mut last = None;
  let reason = loop {
    let (go, key, reason) = next(&dir, &listed, attempts.len(), last.take());
    if go != "true" {
      break reason;
    }
    let index: usize = key.parse().unwrap();
    let mut result = results[index - 1].clone();
    match mutant {
      | Some(Mutant::OtherAsKeyFailure) if result == "other" => result = "key".into(),
      | Some(Mutant::KeyFailureAsOther) if result == "key" => result = "other".into(),
      | _ => (),
    }
    attempts.push(key);
    last = Some(attempt_log(&dir, &result, attempts.len()));
    assert!(attempts.len() <= 3, "a fourth attempt");
  };
  fs::remove_dir_all(dir).unwrap();
  let shown: Vec<&str> = listed.split(',').filter(|code| *code != "none").collect();
  (shown.join(","), attempts, final_code(&reason).to_owned())
}

fn replay(mutation: Option<(usize, Mutant)>) -> Result<(), usize> {
  let states: Vec<Value> = serde_json::from_str(include_str!("claude_review_keys.json")).unwrap();
  assert_eq!(states.len(), 14);
  for (i, state) in states.iter().enumerate() {
    let mutant = mutation.filter(|(at, _)| *at == i).map(|(_, m)| m);
    let (order, attempts, final_reason) = execute(state, mutant);
    let expected =
      (strings(&state["order"]).join(","), strings(&state["attempts"]), state["final"].as_str().unwrap().to_owned());
    if (order, attempts, final_reason) != expected {
      return Err(i);
    }
  }
  Ok(())
}

#[test]
fn claude_review_keys_replays() {
  assert_eq!(replay(None), Ok(()));
}

#[test]
fn rejects_claude_review_keys_mutants() {
  // Step 7 registers keys 1 and 3; step 4 fails key 1 then succeeds with key 2; step 6 fails the
  // review itself with key 2; step 1 is the second interval.
  for (index, mutant) in [
    (7, Mutant::RegisterKey2),
    (4, Mutant::ReuseFailedKey),
    (6, Mutant::OtherAsKeyFailure),
    (4, Mutant::KeyFailureAsOther),
    (1, Mutant::FrozenClock),
  ] {
    assert_eq!(replay(Some((index, mutant))), Err(index));
  }
}

#[test]
fn order_handles_the_whole_clock_and_rejects_malformed_input() {
  let dir = scratch();
  // 2^64 - 1 seconds is interval 307445734561825860, which is 0 modulo 3.
  assert_eq!(order(&dir, u64::MAX, [true, true, true]), (true, "1,2,3".to_owned()));
  assert_eq!(order(&dir, 59, [true, true, true]), (true, "1,2,3".to_owned()));
  assert_eq!(order(&dir, 60, [false, true, true]), (true, "3,2,none".to_owned()));
  let out = xtask_cli()
    .args(["claude-review", "order"])
    .env_clear()
    .env("UNIX_SECONDS", "1")
    .env("KEY_1_SET", "yes")
    .env("KEY_2_SET", "true")
    .env("KEY_3_SET", "true")
    .env("GITHUB_OUTPUT", dir.join("bad.out"))
    .output()
    .unwrap();
  assert_eq!(out.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&out.stderr).contains("KEY_1_SET must be true or false"));
  fs::remove_dir_all(dir).unwrap();
}
