// SPDX-License-Identifier: Apache-2.0
use std::sync::atomic::{AtomicU64, Ordering};

use super::*;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_dir(label: &str) -> PathBuf {
  let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
  let dir = env::temp_dir().join(format!("coverage-workspace-{label}-{}-{seq}", std::process::id()));
  fs::create_dir_all(&dir).unwrap();
  dir
}

fn write_launch(raw: &Path, name: &str, owner: &Path, passed: Option<&str>, completed: bool) {
  let dir = raw.join(name);
  fs::create_dir(&dir).unwrap();
  fs::write(dir.join("owner"), owner.to_str().unwrap()).unwrap();
  if let Some(count) = passed {
    fs::write(dir.join("passed"), count).unwrap();
  }
  if completed {
    fs::write(dir.join("completed"), "").unwrap();
  }
}

#[test]
fn parse_test_result_uses_final_summary_when_child_reexec_leaks_stdout() {
  let stdout = "\
running 123 tests
running 1 test
test host::tests::utc_offset_follows_new_york_transitions_at_the_supplied_instant ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 122 filtered out; finished in 0.00s

test host::tests::utc_offset_follows_new_york_transitions_at_the_supplied_instant ... ok

test result: ok. 123 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.55s
";
  assert_eq!(parse_test_result(stdout), Some(123));
}

#[test]
fn parse_test_result_rejects_filtered_failed_and_missing_summaries() {
  let filtered_only =
    "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 122 filtered out; finished in 0.00s\n";
  assert_eq!(parse_test_result(filtered_only), None);

  let child_ok_parent_failed = "\
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 122 filtered out; finished in 0.00s
test result: FAILED. 122 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.55s
";
  assert_eq!(parse_test_result(child_ok_parent_failed), None);

  assert_eq!(parse_test_result("running 0 tests\n"), None);
  assert_eq!(
    parse_test_result(
      "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n"
    ),
    Some(0)
  );
}

#[test]
fn verify_workspace_results_accepts_complete_per_launch_records() {
  let root = temp_dir("ok");
  let one = root.join("bin-one");
  let two = root.join("bin-two");
  let expected = BTreeSet::from([one.clone(), two.clone()]);

  write_launch(&root, "launch-1", &one, Some("123"), true);
  write_launch(&root, "launch-2", &two, Some("0"), true);

  assert_eq!(verify_workspace_results(true, &root, &expected).expect("complete launches should pass"), 123);
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn verify_workspace_results_sums_the_passed_tests_of_every_binary() {
  let root = temp_dir("sum");
  let binaries = ["bin-one", "bin-two", "bin-three"].map(|name| root.join(name));

  for (binary, passed) in binaries.iter().zip(["2", "3", "1"]) {
    write_launch(&root, &format!("launch-{passed}"), binary, Some(passed), true);
  }

  assert_eq!(verify_workspace_results(true, &root, &BTreeSet::from(binaries)).expect("every binary completed"), 6);
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn verify_workspace_results_rejects_incomplete_or_mismatched_launches() {
  let root = temp_dir("reject");
  let one = root.join("bin-one");
  let two = root.join("bin-two");
  let expected = BTreeSet::from([one.clone(), two.clone()]);

  // Missing passed record (e.g. binary emitted only filtered child output or no summary).
  let missing_passed = root.join("missing-passed");
  fs::create_dir(&missing_passed).unwrap();
  write_launch(&missing_passed, "l1", &one, None, true);
  write_launch(&missing_passed, "l2", &two, Some("5"), true);
  assert!(verify_workspace_results(true, &missing_passed, &expected).is_err());

  // Missing completed marker.
  let missing_completed = root.join("missing-completed");
  fs::create_dir(&missing_completed).unwrap();
  write_launch(&missing_completed, "l1", &one, Some("123"), false);
  write_launch(&missing_completed, "l2", &two, Some("5"), true);
  assert!(verify_workspace_results(true, &missing_completed, &expected).is_err());

  // Unexecuted expected binary.
  let unexecuted = root.join("unexecuted");
  fs::create_dir(&unexecuted).unwrap();
  write_launch(&unexecuted, "l1", &one, Some("123"), true);
  assert!(verify_workspace_results(true, &unexecuted, &expected).unwrap_err().to_string().contains("unexecuted tests"));

  // Duplicate launch for the same binary.
  let duplicate = root.join("duplicate");
  fs::create_dir(&duplicate).unwrap();
  write_launch(&duplicate, "l1", &one, Some("123"), true);
  write_launch(&duplicate, "l2", &one, Some("123"), true);
  assert!(verify_workspace_results(true, &duplicate, &expected).is_err());

  // Launch of a binary that the build did not produce.
  let unknown = root.join("unknown");
  fs::create_dir(&unknown).unwrap();
  write_launch(&unknown, "l1", &one, Some("123"), true);
  write_launch(&unknown, "l2", &two, Some("5"), true);
  write_launch(&unknown, "l3", &root.join("bin-unknown"), Some("1"), true);
  assert!(verify_workspace_results(true, &unknown, &expected)
    .unwrap_err()
    .to_string()
    .contains("incomplete workspace test results"));

  // Zero total passed across workspace.
  let zero_total = root.join("zero-total");
  fs::create_dir(&zero_total).unwrap();
  write_launch(&zero_total, "l1", &one, Some("0"), true);
  write_launch(&zero_total, "l2", &two, Some("0"), true);
  assert!(verify_workspace_results(true, &zero_total, &expected).is_err());

  // Cargo test process failure.
  let failed_status = root.join("failed-status");
  fs::create_dir(&failed_status).unwrap();
  write_launch(&failed_status, "l1", &one, Some("123"), true);
  write_launch(&failed_status, "l2", &two, Some("5"), true);
  assert!(verify_workspace_results(false, &failed_status, &expected).is_err());

  fs::remove_dir_all(root).unwrap();
}

fn build_events(artifacts: &[(&str, &Path)]) -> String {
  let mut events: Vec<String> = artifacts
    .iter()
    .map(|(package, exe)| {
      serde_json::json!({
        "reason": "compiler-artifact",
        "package_id": package,
        "features": [],
        "profile": {"test": true},
        "target": {"kind": ["lib"], "name": package.replace('-', "_")},
        "executable": exe,
      })
      .to_string()
    })
    .collect();
  events.push(serde_json::json!({"reason": "build-finished", "success": true}).to_string());
  events.join("\n")
}

fn workspace_metadata(packages: &[&str]) -> Value {
  let packages: Vec<Value> = packages
    .iter()
    .map(|name| {
      serde_json::json!({
        "id": name,
        "name": name,
        "targets": [{"kind": ["lib"], "name": name.replace('-', "_"), "test": true}],
      })
    })
    .collect();
  serde_json::json!({ "packages": packages })
}

#[test]
fn plan_requires_the_test_target_of_the_remote_port_crate() {
  let root = temp_dir("plan-port");
  let demo = root.join("demo-bin");
  fs::write(&demo, "").unwrap();
  let events = build_events(&[("demo", &demo)]);

  let error = plan(&events, &workspace_metadata(&["demo", "fraktor-remote-port"])).unwrap_err();

  assert!(error.to_string().contains(r#"missing Cargo target "fraktor_remote_port""#), "{error}");
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn plan_still_requires_every_measured_test_target() {
  let root = temp_dir("plan-missing");
  let demo = root.join("demo-bin");
  fs::write(&demo, "").unwrap();
  let events = build_events(&[("demo", &demo)]);

  let error = plan(&events, &workspace_metadata(&["demo", "other"])).unwrap_err();

  assert!(error.to_string().contains(r#"missing Cargo target "other""#), "{error}");
  fs::remove_dir_all(root).unwrap();
}

fn metadata_with_target(target: Value) -> Value {
  let mut metadata = workspace_metadata(&["demo"]);
  metadata["packages"][0]["targets"].as_array_mut().unwrap().push(target);
  metadata
}

#[test]
fn plan_excludes_targets_that_cargo_does_not_test() {
  let root = temp_dir("plan-excluded");
  let demo = root.join("demo-bin");
  fs::write(&demo, "").unwrap();
  let events = build_events(&[("demo", &demo)]);

  for target in [
    serde_json::json!({"kind": ["test"], "name": "optional", "test": true, "required-features": ["tracing"]}),
    serde_json::json!({"kind": ["bin"], "name": "disabled", "test": false}),
  ] {
    let expected = plan(&events, &metadata_with_target(target.clone())).unwrap_or_else(|e| panic!("{target}: {e}"));
    assert_eq!(expected, BTreeSet::from([demo.canonicalize().unwrap()]), "{target}");
  }
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn plan_requires_a_target_whose_required_feature_is_enabled() {
  let root = temp_dir("plan-feature");
  let demo = root.join("demo-bin");
  fs::write(&demo, "").unwrap();
  let disabled = build_events(&[("demo", &demo)]);
  let enabled = disabled.replace(r#""features":[]"#, r#""features":["tracing"]"#);
  assert_ne!(enabled, disabled);
  let logger = serde_json::json!({"kind": ["test"], "name": "logger", "test": true, "required-features": ["tracing"]});

  let error = plan(&enabled, &metadata_with_target(logger)).unwrap_err();

  assert!(error.to_string().contains(r#"missing Cargo target "logger""#), "{error}");
  fs::remove_dir_all(root).unwrap();
}

fn scope_metadata(root: &Path) -> Value {
  serde_json::json!({
    "packages": [
      { "name": "fraktor-actor", "manifest_path": root.join("crates/actor/bundle/Cargo.toml") },
      { "name": "fraktor-testkit-pbt", "manifest_path": root.join("tools/fraktor-testkit-pbt/Cargo.toml") },
      { "name": "fraktor-examples", "manifest_path": root.join("examples/Cargo.toml") },
      { "name": "fraktor-remote-port", "manifest_path": root.join("crates/remote/port/Cargo.toml") },
    ]
  })
}

#[test]
fn verify_scope_accepts_tools_member_and_preserves_omitted_exclusions() {
  let root = Path::new("/workspace");
  let metadata = scope_metadata(root);
  let mut lines = super::super::report::Coverage::new();
  lines.insert("/workspace/crates/actor/bundle/src/lib.rs".into(), BTreeMap::from([(1, true)]));
  lines.insert("/workspace/tools/fraktor-testkit-pbt/src/lib.rs".into(), BTreeMap::from([(1, true)]));
  lines.insert("/workspace/crates/remote/port/src/tls/tls_error.rs".into(), BTreeMap::from([(1, true)]));

  verify_scope(&lines, &metadata).expect("crates/ and tools/ members should satisfy workspace scope");
}

#[test]
fn verify_scope_rejects_missing_tools_member_and_out_of_scope_sources() {
  let root = Path::new("/workspace");
  let metadata = scope_metadata(root);

  let measured = super::super::report::Coverage::from([
    ("/workspace/crates/actor/bundle/src/lib.rs".into(), BTreeMap::from([(1, true)])),
    ("/workspace/tools/fraktor-testkit-pbt/src/lib.rs".into(), BTreeMap::from([(1, true)])),
    ("/workspace/crates/remote/port/src/tls/tls_error.rs".into(), BTreeMap::from([(1, true)])),
  ]);
  for (file, name) in [
    ("/workspace/tools/fraktor-testkit-pbt/src/lib.rs", "fraktor-testkit-pbt"),
    ("/workspace/crates/remote/port/src/tls/tls_error.rs", "fraktor-remote-port"),
  ] {
    let mut missing = measured.clone();
    missing.remove(file);
    let missing_err = verify_scope(&missing, &metadata).unwrap_err();
    assert!(missing_err.to_string().contains(&format!("no instrumented lines for {name}")), "{missing_err}");
  }

  for bad in [
    "/workspace/tools/fraktor-testkit-pbt/tests/negative_control_test.rs",
    "/workspace/examples/src/main.rs",
    "/workspace/crates/remote/port/tests/tls_error.rs",
    "/outside/tools/fraktor-testkit-pbt/src/lib.rs",
  ] {
    let mut lines = measured.clone();
    lines.insert(bad.into(), BTreeMap::from([(1, true)]));
    let err = verify_scope(&lines, &metadata).unwrap_err();
    assert!(err.to_string().contains("coverage outside the workspace inventory"), "{bad}: {err}");
  }
}
