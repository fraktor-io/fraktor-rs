// SPDX-License-Identifier: Apache-2.0
// Replays claude_review_keys.qnt through the real `xtask claude-review gate` and
// `xtask claude-review next`, the way `.github/workflows/claude-review.yml` calls them: the gate
// writes the try order and `key_1` to `key_3`, attempt N uses `key_N`, and after each attempt
// `next` reads the conclusion and the execution log the action leaves at one fixed path.
use serde_json::{json, Value};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::id,
  sync::atomic::{AtomicUsize, Ordering},
};
use workflow_verify::xtask_cli;

const REPO: &str = "org/project";
const SHA: &str = "0123456789abcdef0123456789abcdef01234567";
const BASE: &str = "89abcdef0123456789abcdef0123456789abcdef";
/// The log claude-code-action wrote for a rejected key: captured from Claude Code 2.1.345, the
/// version the pinned action installs, run with an invalid `ANTHROPIC_API_KEY`.
const REJECTED_KEY: &str = include_str!("claude_review_rejected_key.json");
const GH: &str = r#"#!/bin/sh
case "$*" in
  "api --paginate repos/org/project/pulls/42") cat "$MOCK/pull.json" ;;
  "api --paginate repos/org/project/pulls/42/files") echo '[{"filename":"crates/fraktor-actor/src/lib.rs"}]' ;;
  "api --paginate repos/org/project/issues/42/comments") echo '[]' ;;
  *) exit 1 ;;
esac
"#;

/// A world in which one input disagrees with the trace on purpose.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  /// Reports key 2 as registered although the trace has it unset.
  RegisterKey2,
  /// Runs attempt 2 with the key attempt 1 already used.
  ReuseFailedKey,
  /// Reports the review's own failure as a rate limit.
  OtherAsKeyFailure,
  /// Reports a rejected key as a failure of the review itself.
  KeyFailureAsOther,
  /// Keeps the clock at zero, so the order never rotates.
  FrozenClock,
  /// Leaves the previous attempt's log at the fixed path when an attempt fails before its session.
  StaleLog,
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
    .unwrap_or_default()
    .lines()
    .filter_map(|line| line.split_once('=').map(|(k, v)| (k.to_owned(), v.to_owned())))
    .collect()
}

fn get(lines: &[(String, String)], key: &str) -> String {
  lines.iter().rev().find(|(k, _)| k == key).map(|(_, v)| v.clone()).unwrap_or_default()
}

/// The real rejected-key log with its error code and HTTP status changed: the SDK declares the
/// same `error` field for all three (`SDKAssistantMessageError`), and only the code differs.
fn api_error_log(code: &str, status: u16, kind: &str) -> Value {
  let mut log: Value = serde_json::from_str(REJECTED_KEY).unwrap();
  for message in log.as_array_mut().unwrap() {
    if message["type"] == "assistant" {
      message["error"] = json!(code);
    }
    if message["type"] == "assistant" || message["type"] == "result" {
      message["api_error_status"] = json!(status);
      message["api_error_type"] = json!(kind);
    }
  }
  log
}

/// The real rejected-key log with `edit` applied to each of its messages.
fn rejected_with(edit: impl Fn(&mut Value)) -> Value {
  let mut log: Value = serde_json::from_str(REJECTED_KEY).unwrap();
  log.as_array_mut().unwrap().iter_mut().for_each(edit);
  log
}

/// The real rejected-key log with `extra` inserted at `index`.
fn rejected_inserting(index: usize, extra: Value) -> Value {
  let mut log: Value = serde_json::from_str(REJECTED_KEY).unwrap();
  log.as_array_mut().unwrap().insert(index, extra);
  log
}

/// The log an attempt with this result leaves, or `None` for a failure before the session.
fn attempt_log(result: &str) -> Option<Value> {
  let assistant = json!({"type": "assistant", "message": {"model": "claude-opus-5-5", "content": []}});
  Some(match result {
    // Work, then the rejected key's API-error message and error result: the key failed.
    | "midauth" => rejected_inserting(1, assistant),
    // The API-error message, then more work, then an error result: the review failed, not the key.
    | "recovered" => {
      let mut log = rejected_inserting(2, assistant);
      log.as_array_mut().unwrap()[3] = json!({"type": "result", "subtype": "error_max_turns", "is_error": true});
      log
    },
    // A key code on the last assistant message without the CLI's API-error marker.
    | "unmarked" => rejected_with(|m| {
      if let Some(fields) = m.as_object_mut().filter(|f| f["type"] == "assistant") {
        fields.remove("is_api_error_message");
      }
    }),
    // The API-error message, but a result that is not an error.
    | "noerror" => rejected_with(|m| {
      if m["type"] == "result" {
        m["is_error"] = json!(false);
      }
    }),
    | "ok" => json!([assistant, {"type": "result", "subtype": "success", "is_error": false}]),
    | "auth" => serde_json::from_str(REJECTED_KEY).unwrap(),
    | "limit" => api_error_log("rate_limit", 429, "rate_limit_error"),
    | "credit" => api_error_log("billing_error", 400, "invalid_request_error"),
    | "retried" => json!([
      {"type": "system", "subtype": "api_retry", "attempt": 1, "max_retries": 10, "retry_delay_ms": 500,
        "error_status": 429, "error": "rate_limit"},
      assistant,
      {"type": "result", "subtype": "error_max_turns", "is_error": true, "errors": ["max turns"]},
    ]),
    | "other" => json!([assistant, {"type": "result", "subtype": "error_max_turns", "is_error": true}]),
    | "setup" => return None,
    | other => panic!("unknown result {other}"),
  })
}

fn stub(dir: &Path) {
  let bin = dir.join("bin");
  fs::create_dir(&bin).unwrap();
  fs::write(bin.join("gh"), GH).unwrap();
  #[cfg(unix)]
  fs::set_permissions(bin.join("gh"), fs::Permissions::from_mode(0o755)).unwrap();
  fs::write(dir.join("pull.json"), json!({"head": {"sha": SHA, "repo": {"full_name": REPO}}, "base": {"sha": BASE}}).to_string())
    .unwrap();
  fs::write(dir.join("event.json"), json!({"action": "opened", "pull_request": {"number": 42}}).to_string()).unwrap();
}

/// Runs the gate as the workflow does and returns its outputs.
fn gate(dir: &Path, unix: u64, flags: [&str; 3]) -> (bool, Vec<(String, String)>, String) {
  let out_file = dir.join("gate.out");
  fs::write(&out_file, "").unwrap();
  let out = xtask_cli()
    .args(["claude-review", "gate"])
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", dir.join("bin").display()))
    .env("MOCK", dir)
    .env("GITHUB_EVENT_NAME", "pull_request")
    .env("GITHUB_EVENT_PATH", dir.join("event.json"))
    .env("GITHUB_REPOSITORY", REPO)
    .env("GITHUB_OUTPUT", &out_file)
    .env("UNIX_SECONDS", unix.to_string())
    .env("KEY_1_SET", flags[0])
    .env("KEY_2_SET", flags[1])
    .env("KEY_3_SET", flags[2])
    .output()
    .unwrap();
  (out.status.success(), outputs(&out_file), String::from_utf8_lossy(&out.stderr).into_owned())
}

/// Runs `next` after attempt `tried` and returns `(go, key, reason)`.
fn next(dir: &Path, order: &str, tried: usize, conclusion: &str) -> (String, String, String) {
  let out_file = dir.join(format!("next-{tried}.out"));
  fs::write(&out_file, "").unwrap();
  // The action exports the log only when the file is there.
  let log = dir.join("claude-execution-output.json");
  let execution_file = if log.exists() { log.display().to_string() } else { String::new() };
  let out = xtask_cli()
    .args(["claude-review", "next"])
    .env_clear()
    .env("ORDER", order)
    .env("TRIED", tried.to_string())
    .env("CONCLUSION", conclusion)
    .env("EXECUTION_FILE", execution_file)
    .env("GITHUB_OUTPUT", &out_file)
    .env("GITHUB_STEP_SUMMARY", dir.join("summary.md"))
    .output()
    .unwrap();
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
  let lines = outputs(&out_file);
  (get(&lines, "go"), get(&lines, "key"), get(&lines, "reason"))
}

fn final_code(reason: &str) -> &'static str {
  match reason {
    | "reviewed" => "reviewed",
    | "stopped after all attempts (authentication, rate limit, or billing)" => "exhausted",
    | "stopped: the review failed without a retryable API error" => "stopped",
    | r if r.contains("no CLAUDE_API_KEY_1") => "unconfigured",
    | _ => "unknown",
  }
}

/// One run: the gate's order, the keys the attempts used, and why the run ended.
fn execute(state: &Value, mutant: Option<Mutant>) -> (String, Vec<String>, String) {
  let dir = scratch();
  stub(&dir);
  let run = &state["run"];
  let flags: Vec<bool> = run["flags"].as_array().unwrap().iter().map(|f| f.as_bool().unwrap()).collect();
  let registered_2 = flags[1] || mutant == Some(Mutant::RegisterKey2);
  let flags = [flags[0].to_string(), registered_2.to_string(), flags[2].to_string()];
  // The model keeps a run's time as its interval and the seconds into it, so the rotation needs no
  // symbolic division; the gate is given the wall-clock seconds those make.
  let unix = if mutant == Some(Mutant::FrozenClock) { 0 } else { int(&run["interval"]) * 60 + int(&run["offset"]) };
  let results = strings(&run["results"]);
  let (ok, gated, stderr) = gate(&dir, unix, [&flags[0], &flags[1], &flags[2]]);
  assert!(ok, "gate failed: {stderr}");
  let order = get(&gated, "order");
  let shown: Vec<&str> = order.split(',').filter(|code| !code.is_empty() && *code != "none").collect();
  if get(&gated, "run") != "true" {
    fs::remove_dir_all(dir).unwrap();
    let reason = if get(&gated, "reason") == "no_key" { "unconfigured" } else { "unknown" };
    return (shown.join(","), vec![], reason.to_owned());
  }
  let log = dir.join("claude-execution-output.json");
  let mut attempts: Vec<String> = vec![];
  let mut key = get(&gated, "key_1");
  let reason = loop {
    let result = results[key.parse::<usize>().unwrap() - 1].clone();
    let result = match (mutant, result.as_str()) {
      | (Some(Mutant::OtherAsKeyFailure), "other") => "limit".to_owned(),
      | (Some(Mutant::KeyFailureAsOther), "auth") => "other".to_owned(),
      | _ => result,
    };
    attempts.push(key.clone());
    match attempt_log(&result) {
      | Some(messages) => fs::write(&log, messages.to_string()).unwrap(),
      | None if mutant == Some(Mutant::StaleLog) => {
        fs::write(&log, attempt_log(&results[attempts[0].parse::<usize>().unwrap() - 1]).unwrap().to_string()).unwrap()
      },
      | None => (),
    }
    let conclusion = match result.as_str() {
      | "ok" => "success",
      | "setup" => "",
      | _ => "failure",
    };
    let (go, chosen, reason) = next(&dir, &order, attempts.len(), conclusion);
    if go != "true" {
      break reason;
    }
    // The workflow's next attempt reads the gate's output for its place, not `next`'s answer.
    let place = if mutant == Some(Mutant::ReuseFailedKey) { 1 } else { attempts.len() + 1 };
    key = get(&gated, &format!("key_{place}"));
    if mutant != Some(Mutant::ReuseFailedKey) {
      assert_eq!(chosen, key, "next and the gate disagree on attempt {place}");
    }
    assert!(attempts.len() < 3, "a fourth attempt");
  };
  fs::remove_dir_all(dir).unwrap();
  (shown.join(","), attempts, final_code(&reason).to_owned())
}

fn replay(mutation: Option<(usize, Mutant)>) -> Result<(), usize> {
  let states: Vec<Value> = serde_json::from_str(include_str!("claude_review_keys.json")).unwrap();
  assert_eq!(states.len(), 20);
  for (i, state) in states.iter().enumerate() {
    let mutant = mutation.filter(|(at, _)| *at == i).map(|(_, m)| m);
    let actual = execute(state, mutant);
    let expected =
      (strings(&state["order"]).join(","), strings(&state["attempts"]), state["final"].as_str().unwrap().to_owned());
    if actual != expected {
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
  // Step 7 registers keys 1 and 3; step 4 rejects key 1 then reviews with key 2; step 6 fails the
  // review itself with key 2; step 1 is the second interval; step 15 rate-limits key 1, then
  // attempt 2 fails before its session starts.
  for (index, mutant) in [
    (7, Mutant::RegisterKey2),
    (4, Mutant::ReuseFailedKey),
    (6, Mutant::OtherAsKeyFailure),
    (4, Mutant::KeyFailureAsOther),
    (1, Mutant::FrozenClock),
    (15, Mutant::StaleLog),
  ] {
    assert_eq!(replay(Some((index, mutant))), Err(index));
  }
}

#[test]
fn gate_order_covers_the_whole_clock_and_rejects_malformed_input() {
  let dir = scratch();
  stub(&dir);
  let order = |unix: u64, flags: [&str; 3]| get(&gate(&dir, unix, flags).1, "order");
  // 2^64 - 1 seconds is interval 307445734561825860, which is 0 modulo 3.
  assert_eq!(order(u64::MAX, ["true", "true", "true"]), "1,2,3");
  assert_eq!(order(59, ["true", "true", "true"]), "1,2,3");
  assert_eq!(order(60, ["false", "true", "true"]), "3,2,none");
  let (ok, _, stderr) = gate(&dir, 1, ["yes", "true", "true"]);
  assert!(!ok && stderr.contains("KEY_1_SET must be true or false"), "{stderr}");
  fs::remove_dir_all(dir).unwrap();
}
