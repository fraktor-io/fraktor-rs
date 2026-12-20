// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::atomic::{AtomicUsize, Ordering},
};

use serde::Deserialize;
use serde_json::{Value, json};

const SOURCE: &str = "crates/demo/src/lib.rs";
const RULE: &str = "function-complexity";
const LEDGER: &str = "tools/syn-check/rules.json";

fn test_ledger(complexity_severity: &str, type_file_name_severity: &str) -> String {
  json!({
    "function-complexity": {
      "cyclomatic": {"limit": 15, "severity": complexity_severity},
      "cognitive": {"limit": 15, "severity": complexity_severity}
    },
    "type-file-name": {"severity": type_file_name_severity}
  })
  .to_string()
}

struct Sandbox(PathBuf);

impl Sandbox {
  fn new() -> Self {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let index = NEXT.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("syn-check-policy-{}-{index}", std::process::id()));
    fs::create_dir(&path).unwrap();
    let sandbox = Self(path);
    sandbox.write(LEDGER, &test_ledger("warn", "warn"));
    sandbox.write("tools/syn-check/cohesion.lock", "");
    sandbox
  }

  fn write(&self, relative: &str, text: &str) {
    let file = self.0.join(relative);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(file, text).unwrap();
  }

  fn scan(&self, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_syn-check")).current_dir(&self.0).args(args).output().unwrap()
  }
}

impl Drop for Sandbox {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).expect("remove complexity fixture");
  }
}

fn source(cyclomatic: usize, cognitive: usize) -> String {
  let branches = (cyclomatic - 1).min(cognitive);
  let elses = cognitive - branches;
  let body = format!(
    "{}{}{}",
    "if flag {} else {}\n".repeat(elses),
    "if flag {}\n".repeat(branches - elses),
    "value?;\n".repeat(cyclomatic - 1 - branches)
  );
  format!(
    "struct Worker;\nimpl Worker {{\nfn sample(flag: bool, value: Option<u8>) -> Option<u8> {{\n{body}value\n}}\n}}\n"
  )
}

fn report(output: &Output) -> Value {
  serde_json::from_slice(&output.stdout)
    .unwrap_or_else(|error| panic!("{error}: {}", String::from_utf8_lossy(&output.stderr)))
}

#[test]
fn default_warnings_repeat_and_the_same_findings_fail_under_the_error_policy() {
  let sandbox = Sandbox::new();
  sandbox.write(SOURCE, &source(16, 16));
  sandbox.write("crates/demo/src/route.rs", &format!("fn route(flag: bool) {{ {} }}", "if flag {} ".repeat(15)));
  let first = sandbox.scan(&["crates"]);
  let second = sandbox.scan(&["crates"]);
  assert_eq!(first.status.code(), Some(0));
  assert_eq!(second.status.code(), Some(0));
  let warnings = report(&first)["warnings"].clone();
  assert_eq!(report(&second)["warnings"], warnings);
  assert_eq!(report(&first)["summary"]["warnings_by_rule"], json!({"function-complexity": 3}));
  assert_eq!(warnings.as_array().unwrap().len(), 3);
  assert_eq!(warnings[0]["path"], SOURCE);
  assert_eq!(warnings[0]["line"], 3);
  assert_eq!(warnings[0]["message"], "Worker::sample cyclomatic 16, limit 15");
  assert_eq!(warnings[1]["message"], "Worker::sample cognitive 16, limit 15");
  assert_eq!(warnings[2]["path"], "crates/demo/src/route.rs");
  assert_eq!(warnings[2]["message"], "route cyclomatic 16, limit 15");
  assert!(!warnings[0]["help"].as_str().unwrap().is_empty());
  let text = sandbox.scan(&["--format", "text", "crates"]);
  let stdout = String::from_utf8_lossy(&text.stdout);
  assert!(stdout.contains("warning[function-complexity]: Worker::sample"));
  assert!(stdout.contains("warnings by rule: function-complexity=3"));

  sandbox.write(LEDGER, &test_ledger("error", "warn"));
  let changed = sandbox.scan(&["crates"]);
  assert_eq!(changed.status.code(), Some(1));
  assert_eq!(report(&changed)["violations"], warnings);
  let text = sandbox.scan(&["--format", "text", "crates"]);
  assert!(String::from_utf8_lossy(&text.stdout).contains("error[function-complexity]: Worker::sample"));
}

#[test]
fn type_file_name_policy_handles_warnings_and_errors_for_real_violation() {
  let sandbox = Sandbox::new();
  sandbox.write("crates/demo/src/journal/port.rs", "pub trait JournalPort {}\n");

  sandbox.write(LEDGER, &test_ledger("warn", "warn"));
  let warn_json = sandbox.scan(&["crates"]);
  assert_eq!(warn_json.status.code(), Some(0), "{}", String::from_utf8_lossy(&warn_json.stderr));
  let report_warn = report(&warn_json);
  assert_eq!(report_warn["clean"], true);
  assert_eq!(report_warn["summary"]["violations"], 0);
  assert_eq!(report_warn["summary"]["warnings"], 1);
  assert_eq!(report_warn["summary"]["warnings_by_rule"], json!({"type-file-name": 1}));
  let warning = &report_warn["warnings"][0];
  assert_eq!(warning["rule"], "type-file-name");
  assert_eq!(warning["path"], "crates/demo/src/journal/port.rs");
  let warning_message = warning["message"].as_str().unwrap();
  assert!(warning_message.contains("`JournalPort`") && warning_message.contains("`journal_port.rs`"));
  assert!(!warning["help"].as_str().unwrap().is_empty());
  let warn_text = sandbox.scan(&["--format", "text", "crates"]);
  assert_eq!(warn_text.status.code(), Some(0));
  let warn_stdout = String::from_utf8_lossy(&warn_text.stdout);
  assert!(warn_stdout.contains("warning[type-file-name]: Move public `JournalPort` (trait) to `journal_port.rs`."));
  assert!(warn_stdout.contains("warnings by rule: type-file-name=1"));

  sandbox.write(LEDGER, &test_ledger("warn", "error"));
  let error_json = sandbox.scan(&["crates"]);
  assert_eq!(error_json.status.code(), Some(1), "{}", String::from_utf8_lossy(&error_json.stderr));
  let report_error = report(&error_json);
  assert_eq!(report_error["clean"], false);
  assert_eq!(report_error["summary"]["violations"], 1);
  assert_eq!(report_error["summary"]["violations_by_rule"], json!({"type-file-name": 1}));
  assert_eq!(report_error["summary"]["warnings"], 0);
  let violation = &report_error["violations"][0];
  assert_eq!(violation["rule"], "type-file-name");
  assert_eq!(violation["path"], "crates/demo/src/journal/port.rs");
  let violation_message = violation["message"].as_str().unwrap();
  assert!(violation_message.contains("`JournalPort`") && violation_message.contains("`journal_port.rs`"));
  assert!(!violation["help"].as_str().unwrap().is_empty());
  let error_text = sandbox.scan(&["--format", "text", "crates"]);
  assert_eq!(error_text.status.code(), Some(1));
  let error_stdout = String::from_utf8_lossy(&error_text.stdout);
  assert!(error_stdout.contains("error[type-file-name]: Move public `JournalPort` (trait) to `journal_port.rs`."));
  assert!(error_stdout.contains("warnings by rule: none"));
}

#[test]
fn type_file_name_key_is_required_and_unknown_keys_fail() {
  let sandbox = Sandbox::new();
  sandbox.write(SOURCE, &source(16, 16));
  let valid: Value = serde_json::from_str(&test_ledger("warn", "warn")).unwrap();
  sandbox.write(LEDGER, &valid.to_string());
  let accepted = sandbox.scan(&["crates"]);
  assert_eq!(accepted.status.code(), Some(0), "{}", String::from_utf8_lossy(&accepted.stderr));

  let mut missing_key = valid.clone();
  missing_key.as_object_mut().unwrap().remove("type-file-name");
  let mut unknown_top_level = valid.clone();
  unknown_top_level["unknown-rule"] = json!({"severity": "warn"});
  let mut unknown_nested = valid.clone();
  unknown_nested["type-file-name"]["extra"] = json!(true);
  let mut invalid_severity = valid.clone();
  invalid_severity["type-file-name"]["severity"] = json!("ignore");
  let mut null_section = valid.clone();
  null_section["type-file-name"] = Value::Null;
  for (label, invalid) in [
    ("missing key", missing_key),
    ("unknown top-level key", unknown_top_level),
    ("unknown nested key", unknown_nested),
    ("invalid severity", invalid_severity),
    ("null section", null_section),
  ] {
    sandbox.write(LEDGER, &invalid.to_string());
    let output = sandbox.scan(&["crates"]);
    assert_eq!(output.status.code(), Some(2), "{label}: {invalid}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("rules.json"), "{label}: {stderr}");
  }
}

#[test]
fn invalid_or_missing_ledger_and_empty_scan_fail() {
  let sandbox = Sandbox::new();
  sandbox.write(SOURCE, &source(15, 15));
  let valid = test_ledger("warn", "warn");
  for text in [
    "{}".to_string(),
    valid.replace("\"warn\"", "\"ignore\""),
    valid.replace("\"limit\":15", "\"limit\":0"),
    valid.replace("\"limit\":15", "\"limit\":15,\"limit\":16"),
  ] {
    sandbox.write(LEDGER, &text);
    let output = sandbox.scan(&["crates"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("rules.json"));
  }
  fs::remove_file(sandbox.0.join(LEDGER)).unwrap();
  let missing = sandbox.scan(&["crates"]);
  assert_eq!(missing.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&missing.stderr).contains("rules.json"));
  sandbox.write(LEDGER, &valid);
  fs::create_dir(sandbox.0.join("empty")).unwrap();
  let empty = sandbox.scan(&["empty"]);
  assert_eq!(empty.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&empty.stderr).contains("no Rust files discovered"));
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Scan {
  event: String,
  cyclomatic: usize,
  cognitive: usize,
  cyclomatic_policy: String,
  cognitive_policy: String,
  source: String,
  cyclomatic_finding: String,
  cognitive_finding: String,
  status: i32,
}

#[derive(Deserialize)]
struct State {
  scan: Scan,
}

#[derive(Clone, Copy)]
enum Fault {
  None,
  AdmitSixteen,
  ErrorOnWarning,
  HideStructureFailure,
  HideParseFailure,
}

fn observe(sandbox: &Sandbox, scan: &Scan, fault: Fault) -> [Value; 5] {
  let text = source(scan.cyclomatic, scan.cognitive);
  sandbox.write(SOURCE, &text);
  let scores = syn_check::metrics::analyze_source(Path::new(SOURCE), &text);
  let metric = &scores.functions[0];
  sandbox.write(
    "crates/demo/src/other.rs",
    match (scan.source.as_str(), fault) {
      | ("structure", Fault::HideStructureFailure) | ("parse", Fault::HideParseFailure) => "fn low() {}",
      | ("structure", _) => "pub struct First;\npub struct Second;",
      | ("parse", _) => "fn broken( {",
      | _ => "fn low() {}",
    },
  );
  let limit = if matches!(fault, Fault::AdmitSixteen) { 16 } else { 15 };
  let severity = if matches!(fault, Fault::ErrorOnWarning) { "error" } else { &scan.cyclomatic_policy };
  sandbox.write(
    LEDGER,
    &json!({
      "function-complexity": {
        "cyclomatic": {"limit": limit, "severity": severity},
        "cognitive": {"limit": 15, "severity": scan.cognitive_policy}
      },
      "type-file-name": {"severity": "warn"}
    })
    .to_string(),
  );
  let output = sandbox.scan(&["crates"]);
  let diagnostics = report(&output);
  [
    json!(metric.cyclomatic),
    json!(metric.cognitive),
    json!(classification(&diagnostics, "cyclomatic", scan.cyclomatic)),
    json!(classification(&diagnostics, "cognitive", scan.cognitive)),
    json!(output.status.code()),
  ]
}

fn classification(report: &Value, metric: &str, score: usize) -> &'static str {
  let expected = format!("Worker::sample {metric} {score}, limit 15");
  for (collection, grade) in [("warnings", "warn"), ("violations", "error")] {
    for finding in report[collection].as_array().unwrap() {
      if finding["rule"] == RULE && finding["message"] == expected {
        return grade;
      }
    }
  }
  "within"
}

fn replay(fault: Fault) -> Result<(), Value> {
  let traces: Vec<Vec<State>> = serde_json::from_str(include_str!("complexity_policy_trace.json")).unwrap();
  let [states] = traces.as_slice() else { panic!("the policy fixture must contain one Quint trace") };
  let sandbox = Sandbox::new();
  for (step, State { scan: state }) in states.iter().enumerate() {
    let actual = observe(&sandbox, state, fault);
    let expected = [
      json!(state.cyclomatic),
      json!(state.cognitive),
      json!(state.cyclomatic_finding),
      json!(state.cognitive_finding),
      json!(state.status),
    ];
    let fields = ["cyclomatic score", "cognitive score", "cyclomatic", "cognitive", "status"];
    for ((name, actual), expected) in fields.into_iter().zip(actual).zip(expected) {
      if actual != expected {
        return Err(json!([step, state.event, name, expected, actual]));
      }
    }
  }
  Ok(())
}

#[test]
fn replay_complexity_policy() {
  assert_eq!(replay(Fault::None), Ok(()));
}

#[test]
fn admitting_sixteen_changes_the_first_warning() {
  assert_eq!(replay(Fault::AdmitSixteen), Err(json!([1, "cyclomatic", "cyclomatic", "warn", "within"])));
}

#[test]
fn promoting_warn_early_changes_the_first_warning() {
  assert_eq!(replay(Fault::ErrorOnWarning), Err(json!([1, "cyclomatic", "cyclomatic", "warn", "error"])));
}

#[test]
fn dropping_the_structural_error_changes_the_status() {
  assert_eq!(replay(Fault::HideStructureFailure), Err(json!([7, "structure", "status", 1, 0])));
}

#[test]
fn dropping_the_parse_error_changes_the_status() {
  assert_eq!(replay(Fault::HideParseFailure), Err(json!([8, "parse", "status", 1, 0])));
}
