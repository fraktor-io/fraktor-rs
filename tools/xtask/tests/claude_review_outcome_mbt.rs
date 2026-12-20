// SPDX-License-Identifier: Apache-2.0
// Replays claude_review_diagnosis.qnt through `xtask claude-review gate`, `next` and `post`.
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
const EXHAUSTED: &str = "stopped after all attempts (authentication, rate limit, or billing)";
const STOPPED: &str = "stopped: the review failed without a retryable API error";
const GH: &str = r#"#!/bin/sh
case "$*" in
  "api --paginate repos/org/project/pulls/42") cat "$MOCK/pull.json" ;;
  "api --paginate repos/org/project/pulls/42/files") echo '[{"filename":"crates/fraktor-actor/src/lib.rs"}]' ;;
  "api --paginate repos/org/project/issues/42/comments") echo '[]' ;;
  "pr comment 42 --repo org/project --body-file $MOCK/claude-review.md") cat "$MOCK/claude-review.md" >> "$MOCK/posted"; echo sent >> "$MOCK/count" ;;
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
  fs::write(
    dir.join("pull.json"),
    json!({"head": {"sha": SHA, "repo": {"full_name": REPO}}, "base": {"sha": BASE}}).to_string(),
  )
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

fn session_log(source: &str, error: &str) -> Value {
  json!([
    {"type": "system", "subtype": "init", "apiKeySource": source},
    {"type": "assistant", "is_api_error_message": error != "none", "error": error},
    {"type": "result", "is_error": true}
  ])
}

fn post(dir: &Path, report: &str, failure: &str) -> (usize, String) {
  let out = xtask_cli()
    .args(["claude-review", "post"])
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", dir.join("bin").display()))
    .env("MOCK", dir)
    .env("RUNNER_TEMP", dir)
    .env("GITHUB_REPOSITORY", REPO)
    .env("PR_NUMBER", "42")
    .env("SHA", SHA)
    .env("REPORT", report)
    .env("FAILURE", failure)
    .env("SUMMARY", r#"{"summary":"synthetic review"}"#)
    .output()
    .unwrap();
  assert!(out.status.success(), "post exit {:?}: {}", out.status.code(), String::from_utf8_lossy(&out.stderr));
  let count = fs::read_to_string(dir.join("count")).unwrap_or_default().lines().count();
  let body = fs::read_to_string(dir.join("posted")).unwrap_or_default();
  (count, body)
}

fn expected_failure(reason: &str, error: &str, diagnosis: &str) -> String {
  format!(
    "Claude Review could not complete this review.\n\n\
     | End reason | Last API error | Diagnosis |\n\
     | --- | --- | --- |\n\
     | {reason} | `{error}` | `{diagnosis}` |\n"
  )
}

#[test]
fn failure_comment_names_the_terminal_evidence() {
  let dir = scratch();
  let checks = Some("prefix_match,prefix_match,unset");
  let auth = session_log("ANTHROPIC_API_KEY", "authentication_failed");
  let first = next(&dir, ("1,2,none", 1), checks, "failure", Some(auth));
  assert_eq!(get(&first, "go"), "true");
  assert_eq!(get(&first, "failure"), "");
  assert_eq!(post(&dir, &get(&first, "report"), &get(&first, "failure")), (0, String::new()));
  let billing = session_log("ANTHROPIC_API_KEY", "billing_error");
  let last = next(&dir, ("1,2,none", 2), checks, "failure", Some(billing));
  let publication = post(&dir, &get(&last, "report"), &get(&last, "failure"));
  let summary = fs::read_to_string(dir.join("summary.md")).unwrap();
  fs::remove_dir_all(&dir).unwrap();
  assert_eq!(get(&last, "go"), "false");
  assert_eq!(publication, (1, expected_failure(EXHAUSTED, "billing_error", "billing_rejected")));
  assert!(summary.contains("API error `authentication_failed`") && summary.contains("API error `billing_error`"));
  assert!(summary.ends_with(&format!("Claude Review: {EXHAUSTED}\n")));
}

#[test]
fn unknown_failure_values_stay_out_of_the_summary_and_comment() {
  let dir = scratch();
  let mut log = session_log("synthetic_key_source", "synthetic_error_code");
  log[2]["result"] = json!("synthetic_raw_output");
  let lines = next(&dir, ("1,none,none", 1), None, "failure", Some(log));
  let publication = post(&dir, &get(&lines, "report"), &get(&lines, "failure"));
  let summary = fs::read_to_string(dir.join("summary.md")).unwrap();
  fs::remove_dir_all(&dir).unwrap();
  assert_eq!(publication, (1, expected_failure(STOPPED, "unknown", "unknown")));
  assert!(summary.contains("API error `unrecognized`"));
  assert!(summary.ends_with(&format!("Claude Review: {STOPPED}\n")));
  for raw in ["synthetic_key_source", "synthetic_error_code", "synthetic_raw_output"] {
    assert!(!summary.contains(raw), "job summary copied {raw}");
  }
}

/// Runs `next` after an attempt with the gate's `checks`, and returns its outputs.
fn next(
  dir: &Path,
  attempt: (&str, u8),
  checks: Option<&str>,
  conclusion: &str,
  log: Option<Value>,
) -> Vec<(String, String)> {
  let (order, tried) = attempt;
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
    .env("TRIED", tried.to_string())
    .env("CONCLUSION", conclusion)
    .env("EXECUTION_FILE", &execution_file)
    .env("GITHUB_OUTPUT", &out_file)
    .env("GITHUB_STEP_SUMMARY", dir.join("summary.md"));
  if let Some(checks) = checks {
    command.env("CHECKS", checks);
  }
  let out = command.output().unwrap();
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
  let lines = outputs(&out_file);
  if conclusion == "failure" {
    let notice = String::from_utf8(out.stdout).unwrap();
    assert!(notice.contains(&format!("diagnosis `{}`", get(&lines, "diagnosis"))), "diagnosis notice");
  }
  lines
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
  /// The SDK reports a billing rejection as a rate limit.
  BillingAsRateLimit,
  MarkFailure,
  DropFailureEvidence,
  /// A failed run emits no report, so `post` publishes nothing.
  SilentFailure,
}

/// What the real `gate` and `next` reported for one trace row.
#[derive(Debug, PartialEq)]
struct Observed {
  checks: String,
  diagnosis: String,
  error: String,
  /// The job summary names the attempt's error code.
  journal_names_error: bool,
  publication: (usize, bool),
  failure_comment: String,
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
  let checks = get(&outputs(&out_file), "checks");
  assert!(String::from_utf8(out.stdout).unwrap().contains(&format!("key shapes {checks}")));
  checks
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
    | Some(DiagnosisMutant::BillingAsRateLimit) => "rate_limit",
    | _ => row["error"].as_str().unwrap(),
  };
  let order = if row["more"] == true { "1,2,none".to_owned() } else { format!("{key},none,none") };
  let success = row["succeeded"] == true;
  let (conclusion, log) = if success {
    ("success", json!([{"type":"result","is_error":false}]))
  } else {
    ("failure", session_log(source, error))
  };
  let lines = next(&dir, (&order, 1), Some(&checks), conclusion, Some(log));
  let journal = fs::read_to_string(dir.join("summary.md")).unwrap_or_default();
  let report = match mutant {
    | Some(DiagnosisMutant::MarkFailure) => "reviewed".to_owned(),
    | Some(DiagnosisMutant::SilentFailure) => String::new(),
    | _ => get(&lines, "report"),
  };
  let failure = match mutant {
    | Some(DiagnosisMutant::DropFailureEvidence) => String::new(),
    | _ => get(&lines, "failure"),
  };
  let (count, body) = post(&dir, &report, &failure);
  fs::remove_dir_all(&dir).unwrap();
  let error = get(&lines, "error");
  let journal_names_error =
    if success { journal.ends_with("reviewed\n") } else { journal.contains(&format!("API error `{error}`")) };
  let marked = body.starts_with(&format!("<!-- claude-review sha={SHA} -->"));
  let failure_comment = if marked { String::new() } else { body };
  Observed {
    checks,
    diagnosis: get(&lines, "diagnosis"),
    journal_names_error,
    error,
    publication: (count, marked),
    failure_comment,
  }
}

fn replay_diagnosis(mutation: Option<(usize, DiagnosisMutant)>) -> Result<(), usize> {
  let states: Vec<Value> = serde_json::from_str(include_str!("claude_review_diagnosis.json")).unwrap();
  assert_eq!(states.len(), 20);
  for (i, state) in states.iter().enumerate() {
    let mutant = mutation.filter(|(at, _)| *at == i).map(|(_, m)| m);
    let expected_checks: Vec<&str> = state["checks"].as_array().unwrap().iter().map(|c| c.as_str().unwrap()).collect();
    let failure_comment = match state["failure"]["end"].as_str().unwrap() {
      | "" => String::new(),
      | end => expected_failure(
        end,
        state["failure"]["error"].as_str().unwrap(),
        state["failure"]["diagnosis"].as_str().unwrap(),
      ),
    };
    let expected = Observed {
      checks: expected_checks.join(","),
      diagnosis: state["diagnosis"].as_str().unwrap().to_owned(),
      error: state["reportedError"].as_str().unwrap().to_owned(),
      journal_names_error: true,
      publication: (
        state["comments"]["#bigint"].as_str().unwrap().parse().unwrap(),
        state["marked"].as_bool().unwrap(),
      ),
      failure_comment,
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
  let row = |at: usize| {
    serde_json::from_str::<Vec<Value>>(include_str!("claude_review_diagnosis.json")).unwrap()[at]["row"].clone()
  };
  for (index, mutant, checks, diagnosis, error) in [
    (
      0,
      DiagnosisMutant::MarkFailure,
      "prefix_match,prefix_match,prefix_match",
      "authentication_rejected",
      "authentication_failed",
    ),
    (
      1,
      DiagnosisMutant::SwapFlags,
      "whitespace,prefix_match,prefix_match",
      "authentication_rejected",
      "authentication_failed",
    ),
    (1, DiagnosisMutant::DropFlags, "unchecked,unchecked,unchecked", "unchecked", "authentication_failed"),
    (
      0,
      DiagnosisMutant::OtherSource,
      "prefix_match,prefix_match,prefix_match",
      "source_unconfirmed",
      "authentication_failed",
    ),
    (12, DiagnosisMutant::UnknownCode, "prefix_match,prefix_match,prefix_match", "not_authentication", "unrecognized"),
    (
      14,
      DiagnosisMutant::BillingAsRateLimit,
      "prefix_match,prefix_match,prefix_match",
      "not_authentication",
      "rate_limit",
    ),
  ] {
    assert_eq!(replay_diagnosis(Some((index, mutant))), Err(index));
    let failure_comment = match mutant {
      | DiagnosisMutant::MarkFailure => String::new(),
      | DiagnosisMutant::UnknownCode => expected_failure(STOPPED, "unknown", "unknown"),
      | _ => expected_failure(EXHAUSTED, error, diagnosis),
    };
    let expected = Observed {
      checks: checks.into(),
      diagnosis: diagnosis.into(),
      error: error.into(),
      journal_names_error: true,
      publication: (1, mutant == DiagnosisMutant::MarkFailure),
      failure_comment,
    };
    assert_eq!(diagnose_row(&row(index), Some(mutant)), expected);
  }
  assert_eq!(replay_diagnosis(Some((8, DiagnosisMutant::DropFailureEvidence))), Err(8), "row 8 lost terminal evidence");
  let omitted = diagnose_row(&row(8), Some(DiagnosisMutant::DropFailureEvidence));
  assert_eq!(omitted.publication, (1, false), "row 8 still posts one unmarked failure");
  assert_eq!(
    omitted.failure_comment,
    expected_failure("unknown", "unknown", "unknown"),
    "row 8 has no usable comment evidence",
  );
  assert_eq!(replay_diagnosis(Some((0, DiagnosisMutant::SilentFailure))), Err(0), "row 0 ended silent");
  let silent = diagnose_row(&row(0), Some(DiagnosisMutant::SilentFailure));
  assert_eq!(silent.publication, (0, false), "row 0 posted no comment when silent");
  assert_eq!(silent.failure_comment, "", "row 0 produced no failure comment body");
}

#[test]
fn rejection_reports_evidence_without_guessing_key_identity_or_balance() {
  for (identity, prefix, error, diagnosis) in [
    ("personal", false, "authentication_failed", "authentication_rejected"),
    ("service account", false, "authentication_failed", "authentication_rejected"),
    ("legacy workspace", true, "authentication_failed", "authentication_rejected"),
    ("unknown", false, "billing_error", "billing_rejected"),
  ] {
    let dir = scratch();
    let shape = json!({"registered": true, "checked": true, "apiPrefix": prefix, "whitespace": false});
    let checks = gate_checks(&dir, &[shape.clone(), shape.clone(), shape], None);
    let log = session_log("ANTHROPIC_API_KEY", error);
    let lines = next(&dir, ("1,none,none", 1), Some(&checks), "failure", Some(log));
    let summary = fs::read_to_string(dir.join("summary.md")).unwrap();
    fs::remove_dir_all(&dir).unwrap();
    let observed = if prefix { "prefix_match" } else { "prefix_mismatch" };
    assert_eq!(checks, [observed; 3].join(","), "{identity} shape");
    assert_eq!(get(&lines, "error"), error, "{identity} API error");
    assert_eq!(get(&lines, "diagnosis"), diagnosis, "{identity} diagnosis");
    assert!(summary.contains(&format!("diagnosis `{diagnosis}`")), "{identity} summary");
    for claim in ["not_api_key", "revoked", "out_of_credit", "budget is used up"] {
      assert!(!summary.contains(claim), "{identity} unsupported claim: {claim}");
    }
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
    .env("KEY_1_API_PREFIX", "nonboolean-LEAK")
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
  next(&dir, ("1,2,none", 1), None, "failure", Some(session_log("ANTHROPIC_API_KEY", "rate_limit")));
  let last = next(&dir, ("1,2,none", 2), None, "success", Some(json!([{"type": "result", "is_error": false}])));
  let (count, body) = post(&dir, &get(&last, "report"), &get(&last, "failure"));
  let summary = fs::read_to_string(dir.join("summary.md")).unwrap();
  fs::remove_dir_all(&dir).unwrap();
  assert!(summary.contains("API error `rate_limit`") && summary.ends_with("Claude Review: reviewed\n"), "{summary}");
  assert_eq!(get(&last, "failure"), "");
  assert_eq!(count, 1);
  assert!(body.starts_with(&format!("<!-- claude-review sha={SHA} -->\n")) && body.ends_with("synthetic review\n"));
}
