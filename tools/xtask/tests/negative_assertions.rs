// SPDX-License-Identifier: Apache-2.0
//! `xtask mbt-negative` (#1119) rejects a negative MBT control that asserts
//! only failure, and accepts one that names the divergence.
use std::{
  env, fs,
  path::Path,
  process::id,
  sync::atomic::{AtomicUsize, Ordering},
};

use workflow_verify::xtask_cli;

/// `remote_association_rejects_mutants` before #1119.
const REMOTE_ASSOCIATION_BEFORE: &str = r#"
fn replay_run(name: &str, steps: &[TraceState]) -> Result<(), String> { Ok(()) }

#[test]
fn remote_association_rejects_mutants() {
  for (mutant_name, raw_json) in mutants {
    for (run_name, steps) in &traces {
      assert!(
        replay_run(run_name, steps).is_err(),
        "mutant {mutant_name} ({run_name}) unexpectedly matched the real runtime AssociationRegistry"
      );
    }
  }
}
"#;

/// `rejects_merge_group_gate_mutants` before #1119: the replay mutants name the
/// diverging scenario, the audit mutant only a non-zero exit.
const MERGE_GROUP_GATE_BEFORE: &str = r#"
fn replay(mutation: Option<(usize, &str)>) -> Result<(), usize> { Ok(()) }

#[test]
fn rejects_merge_group_gate_mutants() {
  assert_eq!(replay(Some((index, mutant))), Err(index), "mutant ({index}, {mutant}) must fail");
  assert!(!cli()
    .args(["merge-group-gate", "audit-workflows", dir.to_str().unwrap()])
    .output()
    .unwrap()
    .status
    .success());
}
"#;

const NAMED_DIVERGENCES: &str = r#"
fn replay_run(steps: &[TraceState]) -> Result<(), Divergence> { Ok(()) }

#[test]
fn rejects_mutants() {
  let divergence = replay_run(steps).map_err(|d| (d.step, d.action, d.field));
  assert_eq!(divergence, Err((step, action.to_owned(), field)));
  let audit = cli().args(["audit-workflows"]).output().unwrap();
  assert_eq!((audit.status.code(), audit.stderr.len()), (Some(1), 52));
  let result = replay_run(steps);
  assert!(result.is_err());
  assert_eq!(result.unwrap_err().step, 3);
  assert!(requests.try_recv().is_err());
  assert!(Attributes::input_buffer(0, 0).is_err());
  assert!(cli().output().unwrap().status.success());
  let refused = cmd.output().unwrap();
  assert!(!refused.status.success());
  assert_eq!(String::from_utf8_lossy(&refused.stderr), "missing success for fmt\n");
}
"#;

const BOUND_STATUS_ONLY: &str = r#"
fn replay(trace: &str) -> Result<(), String> { Ok(()) }

mod tests {
  #[test]
  fn rejects_mutant() {
    let result = replay("mutant");
    assert!(!(result.is_ok()));
    replay("other").unwrap_err();
    let output = cmd.output().unwrap();
    assert!(!output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let shown = replay("shown");
    assert!(shown.is_err(), "{:?}", shown);
    assert!(!cmd.status().unwrap().success());
    let status = cmd.status()?;
    assert!(!status.success());
  }
}
"#;

/// A top-level test and helper share names with the registered `tests::rejects`
/// and the helper it calls; only the nested ones are the control.
const SHADOWED_NAMES: &str = r#"
fn replay() -> Result<(), String> { Ok(()) }
fn rejects() { assert_eq!(replay(), Err("diverged".to_owned())); }
fn check() { assert_eq!(replay(), Err("diverged".to_owned())); }

mod tests {
  use super::*;
  #[test]
  fn rejects() { check(); assert!(replay().is_err()); }
  fn check() { assert!(!replay().is_ok()); }
}
"#;

const STATUS_ONLY_EQUALITIES: &str = r#"
fn replay() -> Result<(), usize> { Ok(()) }

#[test]
fn rejects() {
  assert_eq!(replay().is_err(), true);
  assert_ne!(true, replay().is_ok());
  assert!(matches!(replay(), Err(_)));
  assert!(!matches!(replay(), Ok(..)));
  assert_ne!(replay(), Ok(()));
  assert_eq!(replay().is_err(), false);
  assert!(matches!(replay(), Err(3)));
  assert_eq!(replay(), Err(3));
  assert_ne!(replay(), Err(4));
}
"#;

fn run(sources: &[(&str, &str, &str)]) -> (bool, String) {
  static RUNS: AtomicUsize = AtomicUsize::new(0);
  let root = env::temp_dir().join(format!("mbt-negative-{}-{}", id(), RUNS.fetch_add(1, Ordering::SeqCst)));
  fs::create_dir_all(root.join("mbt-replays")).unwrap();
  for (index, (role, test, source)) in sources.iter().enumerate() {
    let file = format!("case_{index}.rs");
    fs::write(root.join(&file), source).unwrap();
    let mut entry = serde_json::json!({"role": role, "source": file, "test": test, "spec": "sample.qnt"});
    if *role == "positive" {
      entry["negative_controls"] = serde_json::json!(["case-1"]);
    }
    fs::write(root.join(format!("mbt-replays/case-{index}.json")), entry.to_string()).unwrap();
  }
  let out = xtask_cli().args(["mbt-negative"]).arg(&root).output().unwrap();
  fs::remove_dir_all(&root).unwrap();
  (out.status.success(), String::from_utf8(out.stderr).unwrap())
}

#[test]
fn rejects_the_status_only_controls_fixed_by_1119() {
  let (ok, stderr) = run(&[
    ("negative", "remote_association_rejects_mutants", REMOTE_ASSOCIATION_BEFORE),
    ("negative", "rejects_merge_group_gate_mutants", MERGE_GROUP_GATE_BEFORE),
  ]);
  assert!(!ok);
  let lines: Vec<_> = stderr.lines().collect();
  assert_eq!(lines.len(), 4, "{stderr}");
  assert!(lines[0].starts_with("mbt-replays/case-0.json: `remote_association_rejects_mutants` in `case_0.rs` line 8"));
  assert!(lines[0].contains("replay_run (run_name , steps) . is_err ()"), "{}", lines[0]);
  assert!(lines[1].starts_with("mbt-replays/case-1.json: `rejects_merge_group_gate_mutants` in `case_1.rs` line 7"));
  assert!(lines[1].contains(". status . success ()"), "{}", lines[1]);
  assert_eq!(
    lines[2],
    "2 negative MBT control(s) assert only failure; assert the diverging step, action or field (#1119)"
  );
}

#[test]
fn rejects_a_status_only_local_and_a_discarded_error() {
  let (ok, stderr) = run(&[("negative", "tests::rejects_mutant", BOUND_STATUS_ONLY)]);
  assert!(!ok);
  assert!(stderr.contains("line 8 asserts only failure: `assert ! (! (result . is_ok ()))`"), "{stderr}");
  assert!(stderr.contains("line 9 asserts only failure: `replay (\"other\") . unwrap_err () ;`"), "{stderr}");
  for line in [11, 13, 14, 16] {
    assert!(stderr.contains(&format!("`case_0.rs` line {line} asserts only failure")), "line {line}: {stderr}");
  }
  assert!(stderr.contains("6 negative MBT control(s) assert only failure"), "{stderr}");
}

#[test]
fn accepts_named_divergences_and_other_status_checks() {
  let (ok, stderr) = run(&[("negative", "rejects_mutants", NAMED_DIVERGENCES)]);
  assert!(ok, "{stderr}");
}

#[test]
fn positive_assertions_are_out_of_scope() {
  let (ok, stderr) = run(&[
    ("positive", "remote_association_rejects_mutants", REMOTE_ASSOCIATION_BEFORE),
    ("negative", "rejects_mutants", NAMED_DIVERGENCES),
  ]);
  assert!(ok, "{stderr}");
}

#[test]
fn resolves_the_registered_module_path_and_its_scoped_calls() {
  let (ok, stderr) = run(&[("negative", "shadowed_mbt_test::tests::rejects", SHADOWED_NAMES)]);
  assert!(!ok);
  let lines: Vec<_> = stderr.lines().filter(|line| line.contains("asserts only failure")).collect();
  assert_eq!(lines.len(), 2, "{stderr}");
  assert!(lines.iter().any(|line| line.contains("line 9 asserts only failure: `assert ! (replay () . is_err ())`")));
  assert!(lines.iter().any(|line| line.contains("line 10 asserts only failure: `assert ! (! replay () . is_ok ())`")));
  let (ok, stderr) = run(&[("negative", "rejects", SHADOWED_NAMES)]);
  assert!(ok, "{stderr}");
}

#[test]
fn rejects_failure_only_equalities_and_patterns() {
  let (ok, stderr) = run(&[("negative", "rejects", STATUS_ONLY_EQUALITIES)]);
  assert!(!ok);
  for line in [6, 7, 8, 9, 10] {
    assert!(stderr.contains(&format!("`case_0.rs` line {line} asserts only failure")), "line {line}: {stderr}");
  }
  assert!(stderr.contains("5 negative MBT control(s) assert only failure"), "{stderr}");
}

#[test]
fn reports_a_registration_whose_test_is_missing() {
  let (ok, stderr) = run(&[("negative", "renamed_test", NAMED_DIVERGENCES)]);
  assert!(!ok);
  assert!(stderr.starts_with("mbt-replays/case-0.json: `renamed_test` is not a function in `case_0.rs`"), "{stderr}");
}

#[test]
fn every_negative_registration_in_the_repository_names_its_divergence() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let out = xtask_cli().args(["mbt-negative"]).arg(&root).output().unwrap();
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn every_control_must_resolve_even_after_a_valid_link() {
  let root = tempfile::tempdir().unwrap();
  let directory = root.path().join("mbt-replays");
  fs::create_dir(&directory).unwrap();
  fs::write(directory.join("control.json"), r#"{"role":"negative","spec":"x.qnt"}"#).unwrap();
  for (controls, reason) in [
    ("null", "MISSING_NEGATIVE_CONTROL"),
    (r#""control""#, "MISSING_NEGATIVE_CONTROL"),
    (r#"["control",42]"#, "INVALID_NEGATIVE_CONTROL_REF"),
    (r#"["control","absent"]"#, "INVALID_NEGATIVE_CONTROL_REF"),
  ] {
    let entry = format!(r#"{{"role":"positive","spec":"x.qnt","negative_controls":{controls}}}"#);
    fs::write(directory.join("positive.json"), entry).unwrap();
    let out = xtask_cli().arg("mbt-negative").arg(root.path()).output().unwrap();
    let err = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(1), "{controls}: {err}");
    assert!(err.starts_with(&format!("[{reason}] mbt-replays/positive.json:")), "{controls}: {err}");
  }
}

#[test]
fn malformed_registration_cannot_disappear_from_the_registry() {
  let root = tempfile::tempdir().unwrap();
  let directory = root.path().join("mbt-replays");
  fs::create_dir(&directory).unwrap();
  for (raw, reason) in [
    ("{", "parse mbt-replays/broken.json:"),
    ("[]", "[DEAD_REGISTRATION] mbt-replays/broken.json: registry entry must be a JSON object"),
  ] {
    fs::write(directory.join("broken.json"), raw).unwrap();
    let out = xtask_cli().arg("mbt-negative").arg(root.path()).output().unwrap();
    let err = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(1), "{raw}: {err}");
    assert!(err.starts_with(reason), "{raw}: {err}");
  }
}
