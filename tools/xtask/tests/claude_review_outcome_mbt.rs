// SPDX-License-Identifier: Apache-2.0
// Replays claude_review_diagnosis.qnt through the real `xtask claude-review gate` and `next`, the
// way `.github/workflows/claude-review.yml` wires them: the gate writes `checks` from the shape
// flags of each secret, and every `next` writes the attempt's `error` and `diagnosis`.
use claude_review_domain::ApiError;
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
/// The log claude-code-action wrote for a rejected key (Claude Code 2.1.345, invalid
/// `ANTHROPIC_API_KEY`): its init message has `apiKeySource` `ANTHROPIC_API_KEY`.
const REJECTED_KEY: &str = include_str!("claude_review_rejected_key.json");
const GH: &str = r#"#!/bin/sh
case "$*" in
  "api --paginate repos/org/project/pulls/42") cat "$MOCK/pull.json" ;;
  "api --paginate repos/org/project/pulls/42/files") echo '[{"filename":"crates/fraktor-actor/src/lib.rs"}]' ;;
  "api --paginate repos/org/project/issues/42/comments") echo '[]' ;;
  *) exit 1 ;;
esac
"#;

fn scratch() -> PathBuf {
  static RUNS: AtomicUsize = AtomicUsize::new(0);
  let dir = env::temp_dir().join(format!("claude-review-outcome-{}-{}", id(), RUNS.fetch_add(1, Ordering::Relaxed)));
  fs::create_dir(&dir).unwrap();
  let bin = dir.join("bin");
  fs::create_dir(&bin).unwrap();
  fs::write(bin.join("gh"), GH).unwrap();
  #[cfg(unix)]
  fs::set_permissions(bin.join("gh"), fs::Permissions::from_mode(0o755)).unwrap();
  fs::write(dir.join("pull.json"), json!({"head": {"sha": SHA, "repo": {"full_name": REPO}}, "base": {"sha": BASE}}).to_string())
    .unwrap();
  fs::write(dir.join("event.json"), json!({"action": "opened", "pull_request": {"number": 42}}).to_string()).unwrap();
  dir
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

/// The log of a session that saw its key from `source` and ended on API error `error` (any SDK
/// error code, or any text), or on a failure of the review itself for `none`.
fn session_log(source: &str, error: &str) -> Value {
  let mut log: Value = serde_json::from_str(REJECTED_KEY).unwrap();
  let messages = log.as_array_mut().unwrap();
  let status = match error {
    | "authentication_failed" => Some((401, "authentication_error")),
    | "billing_error" => Some((400, "invalid_request_error")),
    | "rate_limit" => Some((429, "rate_limit_error")),
    | "model_not_found" => Some((404, "not_found_error")),
    | "account_on_hold" => Some((403, "permission_error")),
    | "none" => None,
    | _ => Some((400, "invalid_request_error")),
  };
  for message in messages.iter_mut() {
    if message["type"] == "system" {
      message["apiKeySource"] = json!(source);
    }
    if let Some((code, kind)) = status {
      if message["type"] == "assistant" {
        message["error"] = json!(error);
      }
      if message["type"] == "assistant" || message["type"] == "result" {
        message["api_error_status"] = json!(code);
        message["api_error_type"] = json!(kind);
      }
    }
  }
  if status.is_none() {
    messages.retain(|m| m["type"] == "system");
    messages.push(json!({"type": "assistant", "message": {"model": "claude-opus-5-5", "content": []}}));
    messages.push(json!({"type": "result", "subtype": "error_max_turns", "is_error": true}));
  }
  log
}

/// Runs `next` after attempt 1 of `order` with the gate's `checks`, as the workflow does, and
/// returns its outputs.
fn next(dir: &Path, order: &str, checks: Option<&str>, conclusion: &str, log: Option<Value>) -> Vec<(String, String)> {
  let out_file = dir.join("next.out");
  fs::write(&out_file, "").unwrap();
  let execution_file = dir.join("claude-execution-output.json");
  if let Some(log) = log {
    fs::write(&execution_file, log.to_string()).unwrap();
  }
  let mut command = xtask_cli();
  command
    .args(["claude-review", "next"])
    .env_clear()
    .env("ORDER", order)
    .env("TRIED", "1")
    .env("CONCLUSION", conclusion)
    .env("EXECUTION_FILE", &execution_file)
    .env("GITHUB_OUTPUT", &out_file)
    .env("GITHUB_STEP_SUMMARY", dir.join("summary.md"));
  if let Some(checks) = checks {
    command.env("CHECKS", checks);
  }
  let out = command.output().unwrap();
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
  outputs(&out_file)
}

/// A world in which one input disagrees with the diagnosis trace on purpose.
#[derive(Clone, Copy, PartialEq)]
enum DiagnosisMutant {
  /// The workflow hands secret 2's shape flags to secret 1.
  SwapFlags,
  /// The workflow passes no shape flags at all.
  DropFlags,
  /// The CLI reports another key source than the row's.
  OtherSource,
  /// The SDK reports an error code this version does not know.
  UnknownCode,
  /// The SDK reports a used-up budget as a rate limit.
  CreditAsRateLimit,
}

/// What the real `gate` and `next` reported for one trace row.
#[derive(Debug, PartialEq)]
struct Observed {
  checks: String,
  diagnosis: String,
  error: String,
  /// The job summary names the attempt's error code.
  journal_names_error: bool,
}

/// Runs the gate with the row's shape flags and returns its `checks`.
fn gate_checks(dir: &Path, shapes: &[Value], mutant: Option<DiagnosisMutant>) -> String {
  let out_file = dir.join("gate.out");
  fs::write(&out_file, "").unwrap();
  let mut command = xtask_cli();
  command
    .args(["claude-review", "gate"])
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", dir.join("bin").display()))
    .env("MOCK", dir)
    .env("GITHUB_EVENT_NAME", "pull_request")
    .env("GITHUB_EVENT_PATH", dir.join("event.json"))
    .env("GITHUB_REPOSITORY", REPO)
    .env("GITHUB_OUTPUT", &out_file)
    .env("UNIX_SECONDS", "0");
  for n in 1..=3 {
    let from = if mutant == Some(DiagnosisMutant::SwapFlags) && n <= 2 { 3 - n } else { n };
    let (own, shape) = (&shapes[n - 1], &shapes[from - 1]);
    command.env(format!("KEY_{n}_SET"), own["registered"].to_string());
    if shape["checked"] == true && mutant != Some(DiagnosisMutant::DropFlags) {
      command.env(format!("KEY_{n}_API_PREFIX"), shape["apiPrefix"].to_string());
      command.env(format!("KEY_{n}_WHITESPACE"), shape["whitespace"].to_string());
    }
  }
  let out = command.output().unwrap();
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
  get(&outputs(&out_file), "checks")
}

/// The gate's `checks`, and `next`'s `diagnosis`, `error` and job summary, for one trace row.
fn diagnose_row(row: &Value, mutant: Option<DiagnosisMutant>) -> Observed {
  let dir = scratch();
  let checks = gate_checks(&dir, row["shapes"].as_array().unwrap(), mutant);
  let source = match (row["source"].as_str().unwrap(), mutant) {
    | (_, Some(DiagnosisMutant::OtherSource)) => "apiKeyHelper",
    | ("env", _) => "ANTHROPIC_API_KEY",
    | ("none", _) => "none",
    | _ => "apiKeyHelper",
  };
  let key = row["key"]["#bigint"].as_str().unwrap();
  let error = match mutant {
    | Some(DiagnosisMutant::UnknownCode) => "brand_new_code",
    | Some(DiagnosisMutant::CreditAsRateLimit) => "rate_limit",
    | _ => row["error"].as_str().unwrap(),
  };
  let lines = next(&dir, &format!("{key},none,none"), Some(&checks), "failure", Some(session_log(source, error)));
  let journal = fs::read_to_string(dir.join("summary.md")).unwrap_or_default();
  fs::remove_dir_all(&dir).unwrap();
  let error = get(&lines, "error");
  Observed { checks, diagnosis: get(&lines, "diagnosis"), journal_names_error: journal.contains(&format!("API error `{error}`")), error }
}

fn replay_diagnosis(mutation: Option<(usize, DiagnosisMutant)>) -> Result<(), usize> {
  let states: Vec<Value> = serde_json::from_str(include_str!("claude_review_diagnosis.json")).unwrap();
  assert_eq!(states.len(), 16);
  for (i, state) in states.iter().enumerate() {
    let mutant = mutation.filter(|(at, _)| *at == i).map(|(_, m)| m);
    let expected_checks: Vec<&str> = state["checks"].as_array().unwrap().iter().map(|c| c.as_str().unwrap()).collect();
    let expected = Observed {
      checks: expected_checks.join(","),
      diagnosis: state["diagnosis"].as_str().unwrap().to_owned(),
      error: state["reportedError"].as_str().unwrap().to_owned(),
      journal_names_error: true,
    };
    if diagnose_row(&state["row"], mutant) != expected {
      return Err(i);
    }
  }
  Ok(())
}

#[test]
fn claude_review_diagnosis_replays() {
  assert_eq!(replay_diagnosis(None), Ok(()));
}

#[test]
fn rejects_claude_review_diagnosis_mutants() {
  let row = |at: usize| serde_json::from_str::<Vec<Value>>(include_str!("claude_review_diagnosis.json")).unwrap()[at]["row"].clone();
  // Row 1 attempts secret 2, which has whitespace; row 0 attempts a well-formed secret 1 that the
  // CLI read from `ANTHROPIC_API_KEY`; row 12 ends on `model_not_found`; row 14 on a used-up
  // budget. Each mutant names the checks, diagnosis and error code it must produce.
  for (index, mutant, checks, diagnosis, error) in [
    (1, DiagnosisMutant::SwapFlags, "whitespace,well_formed,well_formed", "revoked", "authentication_failed"),
    (1, DiagnosisMutant::DropFlags, "unchecked,unchecked,unchecked", "unchecked", "authentication_failed"),
    (0, DiagnosisMutant::OtherSource, "well_formed,well_formed,well_formed", "not_passed", "authentication_failed"),
    (12, DiagnosisMutant::UnknownCode, "well_formed,well_formed,well_formed", "not_authentication", "unrecognized"),
    (14, DiagnosisMutant::CreditAsRateLimit, "well_formed,well_formed,well_formed", "not_authentication", "rate_limit"),
  ] {
    assert_eq!(replay_diagnosis(Some((index, mutant))), Err(index));
    let expected = Observed { checks: checks.into(), diagnosis: diagnosis.into(), error: error.into(), journal_names_error: true };
    assert_eq!(diagnose_row(&row(index), Some(mutant)), expected);
  }
}

#[test]
fn gate_never_echoes_a_misplaced_shape_flag() {
  let dir = scratch();
  let out_file = dir.join("gate.out");
  fs::write(&out_file, "").unwrap();
  let out = xtask_cli()
    .args(["claude-review", "gate"])
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", dir.join("bin").display()))
    .env("MOCK", &dir)
    .env("GITHUB_EVENT_NAME", "pull_request")
    .env("GITHUB_EVENT_PATH", dir.join("event.json"))
    .env("GITHUB_REPOSITORY", REPO)
    .env("GITHUB_OUTPUT", &out_file)
    .env("UNIX_SECONDS", "0")
    .env("KEY_1_SET", "true")
    .env("KEY_2_SET", "false")
    .env("KEY_3_SET", "false")
    .env("KEY_1_API_PREFIX", "sk-ant-api03-LEAK")
    .env("KEY_1_WHITESPACE", "false")
    .output()
    .unwrap();
  let (stdout, stderr) = (String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
  assert!(!out.status.success() && stderr.contains("KEY_1_API_PREFIX must be true or false"), "{stderr}");
  assert!(!stdout.contains("LEAK") && !stderr.contains("LEAK"), "{stdout}{stderr}");
  fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn every_documented_sdk_error_keeps_its_own_code() {
  // An unavailable model and an account on hold must never read as `unrecognized`, and only the
  // three key errors move a run to the next key.
  for error in ApiError::DOCUMENTED {
    assert_eq!(ApiError::parse(error.code()), error, "{}", error.code());
    let key_error = matches!(error.code(), "authentication_failed" | "rate_limit" | "billing_error");
    assert_eq!(error.is_key_error(), key_error, "{}", error.code());
  }
  assert_eq!(ApiError::parse("model_not_found"), ApiError::ModelNotFound);
  assert_eq!(ApiError::parse("account_on_hold"), ApiError::AccountOnHold);
  assert_eq!(ApiError::parse("brand_new_code"), ApiError::Unrecognized);
  assert_eq!(ApiError::parse(""), ApiError::Absent);
}

#[test]
fn a_review_after_a_failed_key_stays_in_the_job_summary() {
  let dir = scratch();
  next(&dir, "1,2,none", None, "failure", Some(session_log("ANTHROPIC_API_KEY", "rate_limit")));
  next(&dir, "1,2,none", None, "success", Some(json!([{"type": "result", "is_error": false}])));
  let summary = fs::read_to_string(dir.join("summary.md")).unwrap();
  fs::remove_dir_all(&dir).unwrap();
  assert!(summary.contains("API error `rate_limit`") && summary.ends_with("Claude Review: reviewed\n"), "{summary}");
}
