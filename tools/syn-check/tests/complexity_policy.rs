// SPDX-License-Identifier: Apache-2.0
use std::{
  ffi::OsStr,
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
const OVERRIDE: &str = "policy.json";
const PRODUCTION_LEDGER: &str = include_str!("../rules.json");
// A checkout raising the limit and adding a key the built-in schema rejects (#1873).
const CANDIDATE_LEDGER: &str = r#"{"function-complexity": {"cyclomatic": {"limit": 50, "severity": "error"},
  "cognitive": {"limit": 50, "severity": "error"}}, "type-file-name": {"severity": "warn"}, "unknown-rule": {"severity": "error"}}"#;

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

  sandbox.write(OVERRIDE, &test_ledger("error", "warn"));
  let changed = sandbox.scan(&["--ledger", OVERRIDE, "crates"]);
  assert_eq!(changed.status.code(), Some(1));
  assert_eq!(report(&changed)["violations"], warnings);
  let text = sandbox.scan(&["--ledger", OVERRIDE, "--format", "text", "crates"]);
  assert!(String::from_utf8_lossy(&text.stdout).contains("error[function-complexity]: Worker::sample"));
}

#[test]
fn type_file_name_policy_handles_warnings_and_errors_for_real_violation() {
  let sandbox = Sandbox::new();
  sandbox.write("crates/demo/src/journal/port.rs", "pub trait JournalPort {}\n");

  sandbox.write(OVERRIDE, &test_ledger("warn", "warn"));
  let warn_json = sandbox.scan(&["--ledger", OVERRIDE, "crates"]);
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
  let warn_text = sandbox.scan(&["--ledger", OVERRIDE, "--format", "text", "crates"]);
  assert_eq!(warn_text.status.code(), Some(0));
  let warn_stdout = String::from_utf8_lossy(&warn_text.stdout);
  assert!(warn_stdout.contains("warning[type-file-name]: Move public `JournalPort` (trait) to `journal_port.rs`."));
  assert!(warn_stdout.contains("warnings by rule: type-file-name=1"));

  sandbox.write(OVERRIDE, &test_ledger("warn", "error"));
  let error_json = sandbox.scan(&["--ledger", OVERRIDE, "crates"]);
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
  let error_text = sandbox.scan(&["--ledger", OVERRIDE, "--format", "text", "crates"]);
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
  sandbox.write(OVERRIDE, &valid.to_string());
  let accepted = sandbox.scan(&["--ledger", OVERRIDE, "crates"]);
  assert_eq!(accepted.status.code(), Some(0), "{}", String::from_utf8_lossy(&accepted.stderr));

  let mut missing_key = valid.clone();
  missing_key.as_object_mut().unwrap().remove("type-file-name");
  let mut missing_complexity = valid.clone();
  missing_complexity.as_object_mut().unwrap().remove("function-complexity");
  let mut unknown_top_level = valid.clone();
  unknown_top_level["unknown-rule"] = json!({"severity": "warn"});
  let mut unknown_nested = valid.clone();
  unknown_nested["type-file-name"]["extra"] = json!(true);
  let mut invalid_severity = valid.clone();
  invalid_severity["type-file-name"]["severity"] = json!("ignore");
  let mut null_section = valid.clone();
  null_section["type-file-name"] = Value::Null;
  let mut null_complexity = valid.clone();
  null_complexity["function-complexity"] = Value::Null;
  for (label, invalid) in [
    ("missing type-file-name key", missing_key),
    ("missing function-complexity key", missing_complexity),
    ("unknown top-level key", unknown_top_level),
    ("unknown nested key", unknown_nested),
    ("invalid severity", invalid_severity),
    ("null type-file-name section", null_section),
    ("null function-complexity section", null_complexity),
  ] {
    sandbox.write(OVERRIDE, &invalid.to_string());
    let output = sandbox.scan(&["--ledger", OVERRIDE, "crates"]);
    assert_eq!(output.status.code(), Some(2), "{label}: {invalid}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(OVERRIDE), "{label}: {stderr}");
  }
}

#[test]
fn shared_rules_config_drives_complexity_and_type_file_name_alone_and_together() {
  let sandbox = Sandbox::new();
  sandbox.write(SOURCE, &source(16, 16));
  sandbox.write("crates/demo/src/journal/port.rs", "pub trait JournalPort {}\n");
  sandbox.write(OVERRIDE, &test_ledger("warn", "warn"));

  let complexity_only = sandbox.scan(&["--ledger", OVERRIDE, "--rules", "function-complexity", "crates"]);
  assert_eq!(complexity_only.status.code(), Some(0));
  let rep = report(&complexity_only);
  assert_eq!(rep["summary"]["warnings"], 2);
  assert_eq!(rep["summary"]["warnings_by_rule"], json!({"function-complexity": 2}));

  let name_only = sandbox.scan(&["--ledger", OVERRIDE, "--rules", "type-file-name", "crates"]);
  assert_eq!(name_only.status.code(), Some(0));
  let rep = report(&name_only);
  assert_eq!(rep["summary"]["warnings"], 1);
  assert_eq!(rep["summary"]["warnings_by_rule"], json!({"type-file-name": 1}));

  let both = sandbox.scan(&["--ledger", OVERRIDE, "--rules", "function-complexity,type-file-name", "crates"]);
  assert_eq!(both.status.code(), Some(0));
  let rep = report(&both);
  assert_eq!(rep["summary"]["warnings"], 3);
  assert_eq!(rep["summary"]["warnings_by_rule"], json!({"function-complexity": 2, "type-file-name": 1}));

  let both_text = sandbox.scan(&[
    "--ledger",
    OVERRIDE,
    "--format",
    "text",
    "--rules",
    "function-complexity,type-file-name",
    "crates",
  ]);
  assert_eq!(both_text.status.code(), Some(0));
  let stdout = String::from_utf8_lossy(&both_text.stdout);
  assert!(stdout.contains("warnings by rule: function-complexity=2, type-file-name=1"), "{stdout}");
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
    sandbox.write(OVERRIDE, &text);
    let output = sandbox.scan(&["--ledger", OVERRIDE, "crates"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains(OVERRIDE));
  }
  fs::remove_file(sandbox.0.join(OVERRIDE)).unwrap();
  let missing = sandbox.scan(&["--ledger", OVERRIDE, "crates"]);
  assert_eq!(missing.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&missing.stderr).contains(OVERRIDE));
  fs::create_dir(sandbox.0.join("empty")).unwrap();
  let empty = sandbox.scan(&["empty"]);
  assert_eq!(empty.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&empty.stderr).contains("no Rust files discovered"));
}

#[test]
fn ledger_above_a_checkout_is_refused_and_an_external_tree_is_accepted() {
  let sandbox = Sandbox::new();
  sandbox.write("repo/crates/demo/src/lib.rs", &source(15, 15));
  sandbox.write("repo/tools/syn-check/rules.json", CANDIDATE_LEDGER);
  sandbox.write(OVERRIDE, PRODUCTION_LEDGER);
  let above = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(&sandbox.0)
    .args(["--ledger", OVERRIDE, "."])
    .output()
    .unwrap();
  assert_eq!(above.status.code(), Some(2), "{}", String::from_utf8_lossy(&above.stdout));
  let stderr = String::from_utf8_lossy(&above.stderr);
  assert!(stderr.contains("--ledger is refused inside a checkout"), "{stderr}");
  assert!(stderr.contains("repo/tools/syn-check/rules.json"), "{stderr}");
  let from_crate = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(sandbox.0.join("repo/crates"))
    .args(["--ledger", "../../policy.json", "../.."])
    .output()
    .unwrap();
  assert_eq!(from_crate.status.code(), Some(2), "{}", String::from_utf8_lossy(&from_crate.stdout));
  assert!(String::from_utf8_lossy(&from_crate.stderr).contains("repo/tools/syn-check/rules.json"));
  fs::remove_file(sandbox.0.join("repo/tools/syn-check/rules.json")).unwrap();
  let external = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(&sandbox.0)
    .args(["--ledger", OVERRIDE, "."])
    .output()
    .unwrap();
  assert_eq!(external.status.code(), Some(0), "{}", String::from_utf8_lossy(&external.stderr));
  let from_crate = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(sandbox.0.join("repo/crates"))
    .args(["--ledger", "../../policy.json", "../.."])
    .output()
    .unwrap();
  assert_eq!(from_crate.status.code(), Some(0), "{}", String::from_utf8_lossy(&from_crate.stderr));
}

#[test]
fn checkout_ledger_is_ignored_and_ledger_override_is_refused_inside_a_checkout() {
  let sandbox = Sandbox::new();
  sandbox.write(SOURCE, &source(16, 16));
  sandbox.write(LEDGER, CANDIDATE_LEDGER);
  let output = sandbox.scan(&["crates"]);
  assert_eq!(output.status.code(), Some(0), "{}", String::from_utf8_lossy(&output.stderr));
  assert_eq!(report(&output)["warnings"].as_array().unwrap().len(), 2, "built-in limit 15 still warns");
  let refused = sandbox.scan(&["--ledger", LEDGER, "crates"]);
  assert_eq!(refused.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&refused.stderr).contains("--ledger is refused inside a checkout"));
  // The checkout is the one of the scanned paths, as for --cohesion-baseline, wherever the scan starts.
  sandbox.write(OVERRIDE, PRODUCTION_LEDGER);
  let outside = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(std::env::temp_dir())
    .args([OsStr::new("--ledger"), sandbox.0.join(OVERRIDE).as_os_str(), sandbox.0.join("crates").as_os_str()])
    .output()
    .unwrap();
  assert_eq!(outside.status.code(), Some(2), "{}", String::from_utf8_lossy(&outside.stdout));
  assert!(String::from_utf8_lossy(&outside.stderr).contains("--ledger is refused inside a checkout"));
  // A path deeper in the checkout, where a crate's examples or a directory holding crates/ would
  // otherwise look like the top of a checkout, is refused as well.
  sandbox.write("crates/demo/examples/demo.rs", "fn main() {}");
  sandbox.write("vendor/crates/inner/src/lib.rs", "fn inner() {}");
  for path in ["crates/demo/examples", "vendor"] {
    let nested = sandbox.scan(&["--ledger", OVERRIDE, path]);
    assert_eq!(nested.status.code(), Some(2), "{path}: {}", String::from_utf8_lossy(&nested.stdout));
    assert!(String::from_utf8_lossy(&nested.stderr).contains("--ledger is refused inside a checkout"), "{path}");
  }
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
  ledger: String,
  scope: String,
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
  ReadCheckoutLedger,
  AcceptLedgerInsideCheckout,
  AcceptLedgerAboveCheckout,
}

fn observe(sandbox: &Sandbox, scan: &Scan, fault: Fault) -> [Value; 5] {
  let above = matches!(scan.scope.as_str(), "above" | "above-external");
  let prefix = if above { "repo/" } else { "" };
  let target = if above { "." } else { "crates" };
  let text = source(scan.cyclomatic, scan.cognitive);
  sandbox.write(&format!("{prefix}{SOURCE}"), &text);
  let scores = syn_check::metrics::analyze_source(Path::new(SOURCE), &text);
  let metric = &scores.functions[0];
  sandbox.write(
    &format!("{prefix}crates/demo/src/other.rs"),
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
    OVERRIDE,
    &json!({
      "function-complexity": {
        "cyclomatic": {"limit": limit, "severity": severity},
        "cognitive": {"limit": 15, "severity": scan.cognitive_policy}
      },
      "type-file-name": {"severity": "warn"}
    })
    .to_string(),
  );
  let candidate_key = format!("{prefix}{LEDGER}");
  let candidate = sandbox.0.join(&candidate_key);
  if above {
    fs::remove_dir_all(sandbox.0.join("crates")).ok();
    fs::remove_file(sandbox.0.join(LEDGER)).ok();
    fs::remove_file(&candidate).ok();
  }
  let accept_above = matches!(fault, Fault::AcceptLedgerAboveCheckout) && scan.scope == "above";
  let output = if above {
    if scan.ledger == "refused" {
      sandbox.write(&candidate_key, CANDIDATE_LEDGER);
    }
    sandbox.scan(&["--ledger", OVERRIDE, target])
  } else {
    match (scan.ledger.as_str(), fault) {
      | ("override", _) => {
        fs::remove_file(&candidate).ok();
        sandbox.scan(&["--ledger", OVERRIDE, target])
      },
      | ("embedded", Fault::ReadCheckoutLedger) => {
        sandbox.write(OVERRIDE, CANDIDATE_LEDGER.replace(", \"unknown-rule\": {\"severity\": \"error\"}", "").as_str());
        sandbox.scan(&["--ledger", OVERRIDE, target])
      },
      | ("embedded", _) => {
        sandbox.write(&candidate_key, CANDIDATE_LEDGER);
        sandbox.scan(&[target])
      },
      | ("refused", Fault::AcceptLedgerInsideCheckout) => {
        fs::remove_file(&candidate).ok();
        sandbox.scan(&["--ledger", OVERRIDE, target])
      },
      | ("refused", _) => {
        sandbox.write(&candidate_key, CANDIDATE_LEDGER);
        sandbox.scan(&["--ledger", OVERRIDE, target])
      },
      | (other, _) => panic!("unmapped ledger source {other}"),
    }
  };
  let diagnostics = if output.status.code() == Some(2) { json!({}) } else { report(&output) };
  let status = if accept_above {
    assert_eq!(output.status.code(), Some(2), "real CLI must refuse with checkout ledger present");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("repo/tools/syn-check/rules.json"), "real CLI must name nested rules.json: {stderr}");
    Some(0)
  } else {
    output.status.code()
  };
  [
    json!(metric.cyclomatic),
    json!(metric.cognitive),
    json!(classification(&diagnostics, "cyclomatic", scan.cyclomatic)),
    json!(classification(&diagnostics, "cognitive", scan.cognitive)),
    json!(status),
  ]
}

fn classification(report: &Value, metric: &str, score: usize) -> &'static str {
  let expected = format!("Worker::sample {metric} {score}, limit 15");
  for (collection, grade) in [("warnings", "warn"), ("violations", "error")] {
    for finding in report[collection].as_array().into_iter().flatten() {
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

#[test]
fn reading_the_checkout_ledger_changes_the_built_in_warning() {
  assert_eq!(replay(Fault::ReadCheckoutLedger), Err(json!([9, "candidate", "cyclomatic", "warn", "within"])));
}

#[test]
fn accepting_the_ledger_inside_or_above_a_checkout_changes_the_status() {
  assert_eq!(replay(Fault::AcceptLedgerInsideCheckout), Err(json!([10, "refused", "cyclomatic", "within", "warn"])));
  assert_eq!(replay(Fault::AcceptLedgerAboveCheckout), Err(json!([11, "above", "status", 2, 0])));
}

#[cfg(unix)]
#[test]
fn broken_symlink_without_ledger_keeps_parse_failure_diagnostic_and_json() {
  use std::os::unix::fs::symlink;

  let sandbox = Sandbox::new();
  let external = sandbox.0.join("external/src");
  fs::create_dir_all(&external).unwrap();
  let dangling = external.join("dangling.rs");
  symlink(external.join("missing_target.rs"), &dangling).unwrap();

  let json_out = sandbox.scan(&["--rules", RULE, "external"]);
  assert_eq!(json_out.status.code(), Some(1), "stderr: {}", String::from_utf8_lossy(&json_out.stderr));
  let report: Value = serde_json::from_slice(&json_out.stdout).expect("valid JSON report on broken symlink");
  assert_eq!(report["clean"], Value::Bool(false));
  assert_eq!(report["summary"]["parse_failures"], json!(1));
  assert_eq!(report["parse_failures"][0]["message"], json!("the file cannot be read as UTF-8 text"));

  let text_out = sandbox.scan(&["--format", "text", "--rules", RULE, "external"]);
  assert_eq!(text_out.status.code(), Some(1), "stderr: {}", String::from_utf8_lossy(&text_out.stderr));
  let stdout = String::from_utf8_lossy(&text_out.stdout);
  assert!(stdout.contains("parse failure: the file cannot be read as UTF-8 text"), "stdout: {stdout}");
}

#[cfg(unix)]
#[test]
fn explicit_ledger_still_refuses_override_above_checkout_and_probes_scanned_paths() {
  use std::os::unix::fs::symlink;

  let sandbox = Sandbox::new();
  sandbox.write("parent/checkout/tools/syn-check/rules.json", PRODUCTION_LEDGER);
  sandbox.write("parent/checkout/src/lib.rs", "pub fn ok() {}\n");
  sandbox.write("ext-ledger.json", PRODUCTION_LEDGER);

  let refused = sandbox.scan(&["--rules", RULE, "--ledger", "ext-ledger.json", "parent"]);
  assert_eq!(refused.status.code(), Some(2));
  let stderr = String::from_utf8_lossy(&refused.stderr);
  assert!(stderr.contains("--ledger is refused inside a checkout that has its own rules.json"), "stderr: {stderr}");

  let external = sandbox.0.join("broken/src");
  fs::create_dir_all(&external).unwrap();
  symlink(external.join("missing_target.rs"), external.join("dangling.rs")).unwrap();
  let broken_with_ledger = sandbox.scan(&["--rules", RULE, "--ledger", "ext-ledger.json", "broken"]);
  assert_eq!(broken_with_ledger.status.code(), Some(2));
  assert!(broken_with_ledger.stdout.is_empty());
}

#[cfg(unix)]
#[test]
fn dangling_symlink_before_or_after_checkout_still_refuses_ledger_override() {
  use std::os::unix::fs::symlink;

  let sandbox = Sandbox::new();
  sandbox.write("ext-ledger.json", PRODUCTION_LEDGER);
  for (dir, broken_name) in [("parent_before", "a.rs"), ("parent_after", "z.rs")] {
    sandbox.write(&format!("{dir}/repo/tools/syn-check/rules.json"), PRODUCTION_LEDGER);
    sandbox.write(&format!("{dir}/repo/src/lib.rs"), "pub fn ok() {}\n");
    symlink(sandbox.0.join(format!("{dir}/missing.rs")), sandbox.0.join(format!("{dir}/{broken_name}"))).unwrap();
    let out = sandbox.scan(&["--rules", RULE, "--ledger", "ext-ledger.json", dir]);
    assert_eq!(out.status.code(), Some(2), "{dir}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--ledger is refused inside a checkout"), "{dir}: {stderr}");
    assert!(stderr.contains("repo/tools/syn-check/rules.json"), "{dir}: {stderr}");
  }

  let broken_root = sandbox.0.join("broken_root");
  fs::create_dir_all(&broken_root).unwrap();
  symlink(broken_root.join("missing.rs"), broken_root.join("dangling.rs")).unwrap();
  for roots in [["broken_root", "parent_before"], ["parent_before", "broken_root"]] {
    let out = sandbox.scan(&["--rules", RULE, "--ledger", "ext-ledger.json", roots[0], roots[1]]);
    assert_eq!(out.status.code(), Some(2), "{roots:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("repo/tools/syn-check/rules.json"), "{roots:?}: {stderr}");
  }

  let broken_only = sandbox.scan(&["--rules", RULE, "--ledger", "ext-ledger.json", "broken_root"]);
  assert_eq!(broken_only.status.code(), Some(2));
  let stderr = String::from_utf8_lossy(&broken_only.stderr);
  assert!(stderr.contains("dangling.rs") && !stderr.contains("rules.json"), "stderr: {stderr}");

  let without_ledger = sandbox.scan(&["--rules", RULE, "broken_root"]);
  assert_eq!(without_ledger.status.code(), Some(1));
  let rep = report(&without_ledger);
  assert_eq!(rep["summary"]["parse_failures"], json!(1));

  sandbox.write("clean_ext/src/lib.rs", "pub fn ok() {}\n");
  let clean_ext = sandbox.scan(&["--rules", RULE, "--ledger", "ext-ledger.json", "clean_ext"]);
  assert_eq!(clean_ext.status.code(), Some(0), "{}", String::from_utf8_lossy(&clean_ext.stderr));
}
