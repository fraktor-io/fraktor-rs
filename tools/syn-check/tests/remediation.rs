// SPDX-License-Identifier: Apache-2.0

//! Verifies that every rule in `syn-check` emits non-empty, actionable
//! remediation guidance (`help`) without recommending suppressions, lock cap
//! increases, or compatibility re-export shims.

use std::{
  collections::BTreeSet,
  env, fs,
  path::{Path, PathBuf},
  process::Command,
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;
use syn_check::{layout::Layout, options::Options, remediation::Remediation, report::Report};

fn sandbox(label: &str) -> PathBuf {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root = env::temp_dir().join(format!(
    "syn-check-remediation-{label}-{}-{}",
    std::process::id(),
    NEXT.fetch_add(1, Ordering::Relaxed)
  ));
  fs::create_dir_all(&root).expect("create sandbox");
  root
}

/// Checks that remediation guidance does not suggest bypassing rules via
/// suppression comments, `#[allow(...)]`, raising `cohesion.lock`, or keeping
/// compatibility re-export shims.
fn validate_no_bypass_guidance(help: &str) -> Result<(), String> {
  if help.trim().is_empty() {
    return Err("help text is empty".to_string());
  }
  let lower = help.to_ascii_lowercase();
  let forbidden_phrases = [
    "syn-check: allow",
    "#[allow(",
    "#![allow(",
    "raise the lock",
    "raise lock",
    "increase the lock",
    "increase cohesion.lock",
    "bump cohesion.lock",
    "keep a compatibility re-export",
    "keep compatibility re-export",
    "add a compatibility re-export",
    "add a backward-compatibility re-export",
    "add a suppression",
    "suppress this rule",
    "silence this",
  ];
  for phrase in forbidden_phrases {
    if lower.contains(phrase) {
      return Err(format!("help text suggests forbidden bypass `{phrase}`: {help}"));
    }
  }
  Ok(())
}

fn assert_report_has_valid_help(report: &Report) {
  let json = report.to_json();
  let text = report.to_text();
  for (collection, findings) in [("violations", &report.violations), ("warnings", &report.warnings)] {
    let entries = json[collection].as_array().unwrap_or_else(|| panic!("{collection} array in JSON"));
    assert_eq!(entries.len(), findings.len());
    for (finding, json_entry) in findings.iter().zip(entries.iter()) {
      validate_no_bypass_guidance(finding.help.as_str()).unwrap_or_else(|err| panic!("rule `{}`: {err}", finding.rule));
      let json_help = json_entry["help"].as_str().unwrap_or_else(|| panic!("string `help` field in JSON {collection}"));
      assert_eq!(json_help, finding.help.as_str());
      let expected_line = format!("  help: {}", finding.help);
      assert!(text.lines().any(|line| line == expected_line), "expected `{expected_line}` in text output:\n{text}");
    }
  }
}

fn write_file(path: &Path, content: &str) {
  if let Some(parent) = path.parent() {
    fs::create_dir_all(parent).expect("create parent dirs");
  }
  fs::write(path, content).expect("write fixture");
}

fn has_warn_severity(value: &Value) -> bool {
  match value {
    | Value::String(text) => text == "warn",
    | Value::Object(fields) => fields.values().any(has_warn_severity),
    | Value::Array(items) => items.iter().any(has_warn_severity),
    | _ => false,
  }
}

#[test]
fn remediation_rejects_empty_and_whitespace() {
  assert!(Remediation::new("").is_none());
  assert!(Remediation::new("   \t\n  ").is_none());
  let valid = Remediation::new("Move the extra type into its own snake_case file.").expect("valid remediation");
  assert_eq!(valid.as_str(), "Move the extra type into its own snake_case file.");
}

#[test]
fn every_registered_rule_has_non_empty_actionable_help() {
  let ids = syn_check::rule_ids();
  let helps = syn_check::rule_helps();
  assert_eq!(ids.len(), 28);
  assert!(ids.contains(&("function-complexity", true)));
  assert!(ids.contains(&("type-file-name", true)));
  assert_eq!(helps.len(), ids.len());

  for ((id, _), (help_id, help)) in ids.iter().zip(helps.iter()) {
    assert_eq!(id, help_id);
    validate_no_bypass_guidance(help).unwrap_or_else(|err| panic!("rule `{id}`: {err}"));
  }
}

#[test]
fn severity_configured_rule_set_is_fixed() {
  let config: Value = serde_json::from_str(include_str!("../rules.json")).expect("rules.json");
  let configured: BTreeSet<&str> = config.as_object().expect("object").keys().map(String::as_str).collect();
  let expected: BTreeSet<&str> = BTreeSet::from(["function-complexity", "type-file-name"]);
  assert_eq!(configured, expected);
  let registered: BTreeSet<&str> = syn_check::rule_ids().into_iter().map(|(id, _)| id).collect();
  assert!(configured.is_subset(&registered));
}

#[test]
fn bypass_guidance_detector_rejects_negative_controls() {
  let bad_samples = [
    "Add `// syn-check: allow(type-per-file)` above the struct.",
    "Silence this warning with `#[allow(dead_code)]`.",
    "Raise the lock cap in `tools/syn-check/cohesion.lock`.",
    "Increase cohesion.lock limit for this directory.",
    "Keep a compatibility re-export shim in the parent module.",
    "Add a backward-compatibility re-export so callers keep compiling.",
    "Suppress this rule on the module.",
    "   ",
  ];
  for sample in bad_samples {
    assert!(validate_no_bypass_guidance(sample).is_err(), "negative control must reject bypass guidance: {sample}");
  }
}

#[test]
fn every_rule_emits_violation_with_non_empty_help_in_json_and_text() {
  let root = sandbox("all-rules");
  let lock = root.join("cohesion.lock");
  write_file(
    &lock,
    "crates/cohesion-growth/src - 21\ncrates/cohesion-tighten/src - 23\ncrates/cohesion-stale/src - 22\n",
  );

  // 1. mod-file
  write_file(&root.join("crates/demo/src/sub/mod.rs"), "pub struct Sub;\n");
  // 2. module-examples
  write_file(&root.join("crates/demo/examples/demo.rs"), "fn main() {}\n");
  // 3. type-per-file
  write_file(&root.join("crates/demo/src/two_types.rs"), "pub struct First;\npub struct Second;\n");
  // 4. tests-location (inline mod tests, cfg(test) item, #[test], and inner #![cfg(test)])
  write_file(
    &root.join("crates/demo/src/inline_tests.rs"),
    "#[cfg(test)]\nfn test_helper() {}\n#[test]\nfn direct_test() {}\nmod tests {}\n",
  );
  write_file(&root.join("crates/demo/src/inline_tests_test.rs"), "#![cfg(test)]\nfn t() {}\n");
  // 5. use-placement (late use + block-local use)
  write_file(
    &root.join("crates/demo/src/use_order.rs"),
    "pub struct S;\nuse core::fmt;\nfn f() { use core::mem; let _ = mem::size_of::<u8>(); }\n",
  );
  // 6. ambiguous-suffix
  write_file(&root.join("crates/demo/src/actor_manager.rs"), "pub struct ActorManager;\n");
  // 7. rustdoc (Japanese comment + ignore fence)
  write_file(
    &root.join("crates/demo/src/bad_doc.rs"),
    "/// 日本語コメント\n/// ```ignore\n/// let _ = 1;\n/// ```\npub struct BadDoc;\n",
  );
  // 8. module-wiring (#[path], include!, pub mod leaf, disallowed pub use)
  write_file(&root.join("crates/demo/src/leaf_child.rs"), "pub struct LeafChild;\n");
  write_file(
    &root.join("crates/demo/src/wiring.rs"),
    "#[path = \"leaf_child.rs\"]\nmod renamed;\npub mod leaf_child;\npub use crate::other::Thing;\nmod included { include!(\"leaf_child.rs\"); }\n",
  );
  // 9. port-adaptor-boundary
  write_file(
    &root.join("crates/demo/src/adaptor/bad_adaptor.rs"),
    "use crate::kernel::ActorApi;\npub struct BadAdaptor { api: ActorApi }\n",
  );
  // 10. cfg-std-forbid (cfg(feature = "std"), use std::, use alloc::sync::Arc)
  write_file(
    &root.join("crates/demo/src/kernel/bad_kernel.rs"),
    "use std::vec::Vec;\nuse alloc::sync::Arc;\n#[cfg(feature = \"std\")]\nfn uses_std() -> Vec<Arc<u8>> { Vec::new() }\n",
  );
  // 11. lock-callback
  write_file(
    &root.join("crates/demo/src/lock_bad.rs"),
    "struct Mutex<T>(T);\nstruct MutexGuard<'a, T>(&'a T);\nimpl<T> Mutex<T> { fn lock(&self) -> MutexGuard<'_, T> { MutexGuard(&self.0) } }\nfn invoke(m: &Mutex<u32>, cb: impl Fn()) { let _guard = m.lock(); cb(); }\n",
  );
  // 12. inline-qualified-path
  write_file(
    &root.join("crates/demo/src/inline_path.rs"),
    "fn make() -> core::option::Option<u32> { core::option::Option::None }\n",
  );
  // 13. internal-pub-fn
  write_file(&root.join("crates/demo/src/internal/helper.rs"), "pub fn unused_internal_helper() {}\n");
  // 14. tell-self-sender
  write_file(&root.join("crates/demo/src/self_sender.rs"), "fn send(actor: &ActorRef) { actor.tell(1, actor); }\n");
  // 15. no-compat-shim
  write_file(&root.join("crates/demo/src/shim.rs"), "pub type Thing = inner::Thing;\n");
  // 16. package-cohesion (overflow, growth, tighten, stale)
  for i in 0..21 {
    write_file(&root.join(format!("crates/cohesion-overflow/src/leaf_{i}.rs")), "");
  }
  for i in 0..22 {
    write_file(&root.join(format!("crates/cohesion-growth/src/leaf_{i}.rs")), "");
  }
  for i in 0..22 {
    write_file(&root.join(format!("crates/cohesion-tighten/src/leaf_{i}.rs")), "");
  }
  for i in 0..3 {
    write_file(&root.join(format!("crates/cohesion-stale/src/leaf_{i}.rs")), "");
  }
  // 17. hand-over-order
  write_file(
    &root.join("crates/actor/kernel/src/kernel/dispatch/mailbox/waiting_run.rs"),
    "use portable_atomic::{AtomicU64, Ordering};\nfn is_waiting(word: &AtomicU64) -> bool { word.load(Ordering::Acquire) != 0 }\n",
  );
  // 18. suppression
  write_file(
    &root.join("crates/demo/src/suppressed.rs"),
    "// syn-check: allow(type-per-file) -- forbidden\npub struct Suppressed;\n",
  );

  // 19. exception-type-name
  write_file(&root.join("crates/demo/src/foo_exception.rs"), "pub struct FooException;\n");

  // 20. generic-exception-usage
  write_file(&root.join("crates/demo/src/generic.rs"), "const TAG: &str = \"IllegalStateException\";\n");

  // 21. direct-context-id
  write_file(
    &root.join("crates/demo/src/caller.rs"),
    "fn caller(host: &dyn ExecutionHost) -> Option<usize> { host.context_id() }\n",
  );

  // 22. drop-isolated-field
  write_file(&root.join("crates/demo/kernel/src/queue.rs"), "struct Queue<T> { values: Vec<T> }\n");

  // 23. raw-mdc-key-literal
  write_file(&root.join("crates/demo/src/mdc.rs"), "const SOURCE: &str = \"pekkoSource\";\n");

  // 24. testkit-assertion-drop
  write_file(
    &root.join("crates/demo-testkit/bundle/src/inbox.rs"),
    "fn expect_message<T>(expected: T) { assert!(is_next(&expected)); }\n",
  );

  // 25. drop-isolated-local
  write_file(&root.join("crates/demo/kernel/src/failure.rs"), "fn fail(error: ActorError) { report(error.text()); }\n");

  // 26. drop-isolated-functions
  write_file(&root.join("crates/demo/kernel/src/pair.rs"), "struct Pair { f: Box<dyn Fn()>, g: Box<dyn Fn()> }\n");

  // 27. drop-isolated-unwind
  write_file(&root.join("crates/demo/kernel/src/rethrow.rs"), "fn run(f: impl FnOnce()) { resume_unwind(failure); }\n");

  write_file(&root.join("crates/demo/src/complex.rs"), &format!("fn sample() {{ {} }}", "if true {} ".repeat(15)));
  let rules = syn_check::rule_ids().into_iter().map(|(id, _)| id.to_owned()).collect();
  let options = Options { layout: Layout::Ng, rules: Some(rules) };
  let report = syn_check::run_with_baseline(&[root.join("crates")], &options, Some(&lock)).expect("run syn-check");
  assert!(report.parse_failures.is_empty(), "{:?}", report.parse_failures);
  assert_report_has_valid_help(&report);

  let observed_rules: BTreeSet<&str> =
    report.violations.iter().chain(&report.warnings).map(|v| v.rule.as_str()).collect();
  let mut expected_rules: BTreeSet<&str> = syn_check::rule_ids().into_iter().map(|(id, _)| id).collect();
  expected_rules.insert("suppression");
  assert_eq!(observed_rules, expected_rules, "every rule plus suppression must be covered");
  let config: Value = serde_json::from_str(include_str!("../rules.json")).expect("rules.json");
  let expected_warning_rules: BTreeSet<&str> = config
    .as_object()
    .expect("object")
    .iter()
    .filter(|(_, policy)| has_warn_severity(policy))
    .map(|(rule, _)| rule.as_str())
    .collect();
  let observed_warning_rules: BTreeSet<&str> = report.warnings.iter().map(|v| v.rule.as_str()).collect();
  assert_eq!(observed_warning_rules, expected_warning_rules);
  assert_eq!(report.warnings.iter().filter(|v| v.rule == "function-complexity").count(), 1);

  // Also verify package-cohesion emitted all 4 action variants with valid help.
  let cohesion_msgs: Vec<&str> =
    report.violations.iter().filter(|v| v.rule == "package-cohesion").map(|v| v.message.as_str()).collect();
  assert!(cohesion_msgs.iter().any(|m| m.contains("limit 20")));
  assert!(cohesion_msgs.iter().any(|m| m.contains("exceeds lock 21")));
  assert!(cohesion_msgs.iter().any(|m| m.contains("lower lock 23")));
  assert!(cohesion_msgs.iter().any(|m| m.contains("remove stale lock 22")));

  fs::remove_dir_all(root).expect("clean sandbox");
}

#[test]
fn cli_outputs_help_in_json_and_text_formats() {
  let root = sandbox("cli-format");
  let file = root.join("crates/demo/src/two.rs");
  write_file(&file, "pub struct One;\npub struct Two;\n");

  let json_output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .args(["--rules", "type-per-file", "--format", "json"])
    .arg(&file)
    .output()
    .expect("run syn-check json");
  assert_eq!(json_output.status.code(), Some(1));
  let parsed: Value = serde_json::from_slice(&json_output.stdout).expect("valid json");
  let help = parsed["violations"][0]["help"].as_str().expect("json help");
  validate_no_bypass_guidance(help).expect("valid json help");

  let text_output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .args(["--rules", "type-per-file", "--format", "text"])
    .arg(&file)
    .output()
    .expect("run syn-check text");
  assert_eq!(text_output.status.code(), Some(1));
  let stdout = String::from_utf8(text_output.stdout).expect("utf8 stdout");
  assert!(stdout.contains(&format!("  help: {help}\n")), "missing help line in text output:\n{stdout}");

  fs::remove_dir_all(root).expect("clean sandbox");
}

#[cfg(unix)]
#[test]
fn internal_pub_fn_scan_error_emits_scan_error_help() {
  use std::os::unix::fs::PermissionsExt;

  let root = sandbox("internal-pub-fn-scan-err");
  write_file(&root.join("crates/demo/src/lib.rs"), "pub mod internal;\n");
  write_file(&root.join("crates/demo/src/internal/helper.rs"), "pub fn helper() {}\n");
  let blocked_dir = root.join("crates/demo/src/blocked");
  fs::create_dir_all(&blocked_dir).expect("create blocked dir");
  fs::set_permissions(&blocked_dir, fs::Permissions::from_mode(0o000)).expect("chmod 000");

  let options = Options { layout: Layout::Ng, rules: Some(vec!["internal-pub-fn".to_string()]) };
  let report = syn_check::run(&[root.join("crates/demo/src/internal/helper.rs")], &options).expect("run syn-check");
  fs::set_permissions(&blocked_dir, fs::Permissions::from_mode(0o755)).expect("restore permissions");

  assert_eq!(report.violations.len(), 1);
  let violation = &report.violations[0];
  assert!(violation.message.contains("cannot verify `internal-pub-fn` callers"));
  assert!(violation.help.contains("file I/O or directory scan error"), "got: {}", violation.help);
  assert!(!violation.help.contains("Remove the unused"), "got: {}", violation.help);
  validate_no_bypass_guidance(violation.help.as_str()).expect("valid help");

  fs::remove_dir_all(root).expect("clean sandbox");
}

#[test]
fn module_wiring_alias_reexport_emits_alias_specific_help() {
  let root = sandbox("module-wiring-alias");
  write_file(&root.join("crates/demo/src/leaf.rs"), "pub struct Item;\n");
  write_file(&root.join("crates/demo/src/lib.rs"), "mod leaf;\npub use leaf::Item as Alias;\n");

  let options = Options { layout: Layout::Ng, rules: Some(vec!["module-wiring".to_string()]) };
  let report = syn_check::run(&[root.join("crates/demo/src/lib.rs")], &options).expect("run syn-check");
  assert_eq!(report.violations.len(), 1);
  let help = report.violations[0].help.as_str();
  assert!(help.contains("Remove the `as` alias"), "got: {help}");
  assert!(!help.contains("import the item from its defining"), "got: {help}");
  validate_no_bypass_guidance(help).expect("valid help");

  fs::remove_dir_all(root).expect("clean sandbox");
}

#[test]
fn tests_location_non_test_cfg_emits_branch_removal_help() {
  let root = sandbox("tests-location-cfg");
  let file = root.join("crates/demo/src/sample.rs");
  write_file(
    &file,
    "#[cfg(test)]\nfn only_test() {}\n#[cfg(not(test))]\nfn prod_only() {}\n#[cfg(any(test, feature = \"extra\"))]\nfn mixed() {}\n",
  );

  let options = Options { layout: Layout::Ng, rules: Some(vec!["tests-location".to_string()]) };
  let report = syn_check::run(&[file], &options).expect("run syn-check");
  assert_eq!(report.violations.len(), 3);
  assert_report_has_valid_help(&report);

  assert!(report.violations[0].help.contains("Move test-only items into `<module>_test.rs`"));
  assert!(report.violations[1].help.contains("Remove `not(test)` / `any(test, ...)`"));
  assert!(report.violations[2].help.contains("Remove `not(test)` / `any(test, ...)`"));

  fs::remove_dir_all(root).expect("clean sandbox");
}

#[test]
fn port_adaptor_boundary_legacy_layout_emits_core_boundary_help() {
  let root = sandbox("port-adaptor-legacy");
  let file = root.join("modules/actor-adaptor-std/src/bad.rs");
  write_file(&file, "use fraktor_actor_core::ActorApi;\npub struct Bad { api: ActorApi }\n");

  let options = Options { layout: Layout::Legacy, rules: Some(vec!["port-adaptor-boundary".to_string()]) };
  let report = syn_check::run(&[file], &options).expect("run syn-check");
  assert_eq!(report.violations.len(), 1);
  let help = report.violations[0].help.as_str();
  assert!(help.contains("core boundary") && help.contains("std adapter"), "got: {help}");
  assert!(!help.contains("kernel"), "got: {help}");
  validate_no_bypass_guidance(help).expect("valid help");

  fs::remove_dir_all(root).expect("clean sandbox");
}

#[test]
fn package_cohesion_custom_baseline_names_custom_lock_file() {
  let root = sandbox("cohesion-custom-lock");
  let lock = root.join("custom/my.lock");
  write_file(&lock, "crates/demo/src - 22\n");
  for i in 0..3 {
    write_file(&root.join(format!("crates/demo/src/leaf_{i}.rs")), "");
  }

  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(&root)
    .args(["--rules", "package-cohesion", "--cohesion-baseline", "custom/my.lock", "--format", "json", "crates"])
    .output()
    .expect("run syn-check");
  assert_eq!(output.status.code(), Some(1));
  let parsed: Value = serde_json::from_slice(&output.stdout).expect("valid json");
  let help = parsed["violations"][0]["help"].as_str().expect("help");
  assert!(help.contains("`custom/my.lock`"), "got: {help}");
  assert!(!help.contains("tools/syn-check/cohesion.lock"), "got: {help}");
  validate_no_bypass_guidance(help).expect("valid help");

  fs::remove_dir_all(root).expect("clean sandbox");
}
