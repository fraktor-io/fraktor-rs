// SPDX-License-Identifier: Apache-2.0
//! Integration tests and negative controls for `xtask mbt-replay-policy` (#2158).
use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

use serde_json::{json, Value};
use tempfile::{tempdir, TempDir};
use workflow_verify::xtask_cli;

const EMPTY_INVENTORY: &str = "\
# MBT Fixture Exceptions Inventory

<!-- mbt-fixture-exceptions:start -->
| Registration | Kind | Generator | Reason |
|---|---|---|---|
<!-- mbt-fixture-exceptions:end -->
";

fn write_file(root: &Path, rel: &str, content: &str) {
  let path = root.join(rel);
  if let Some(parent) = path.parent() {
    fs::create_dir_all(parent).unwrap();
  }
  fs::write(path, content).unwrap();
}

fn git(root: &Path, args: &[&str]) {
  let output = Command::new("git")
    .arg("-C")
    .arg(root)
    .args(["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"])
    .args(args)
    .env_remove("GIT_DIR")
    .env_remove("GIT_WORK_TREE")
    .env_remove("GIT_INDEX_FILE")
    .output()
    .unwrap();
  assert!(output.status.success(), "git {:?} failed: {}", args, String::from_utf8_lossy(&output.stderr));
}

fn run_policy(root: &Path, extra_args: &[&str]) -> Output {
  xtask_cli().arg("mbt-replay-policy").arg("--root").arg(root).args(extra_args).output().unwrap()
}

fn fixture_entry(spec: &str, test: &str, fixture: &str, generator: &str) -> Value {
  json!({
    "spec": spec,
    "source": "crates/demo/tests/demo_mbt_test.rs",
    "layer": "runtime",
    "target_crate": "demo",
    "role": "positive",
    "mode": "fixture",
    "package": "demo",
    "target": "demo_mbt_test",
    "test": test,
    "job": "check",
    "step": "cargo test",
    "fixture": fixture,
    "generator": generator,
  })
}

fn quint_connect_entry(spec: &str, test: &str) -> Value {
  json!({
    "spec": spec,
    "source": "crates/demo/tests/demo_qc_mbt_test.rs",
    "layer": "runtime",
    "target_crate": "demo",
    "role": "positive",
    "mode": "quint-connect",
    "package": "demo",
    "target": "demo_qc_mbt_test",
    "test": test,
    "job": "check",
    "step": "cargo test",
  })
}

fn init_base_repo() -> TempDir {
  let dir = tempdir().unwrap();
  let root = dir.path();
  write_file(root, "scripts/quint_run_fixtures.py", "# generator\n");
  write_file(root, "crates/demo/tests/legacy_traces.json", "{\"states\":[]}\n");
  write_file(
    root,
    "mbt-replays/legacy.json",
    &fixture_entry(
      "crates/demo/specs/legacy.qnt",
      "replays_legacy",
      "crates/demo/tests/legacy_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  write_file(root, "mbt-replays/frozen-fixtures.lock", "mbt-replays/legacy.json\n");
  write_file(root, "docs/verification/mbt-fixture-exceptions.md", EMPTY_INVENTORY);
  git(root, &["init", "-q", "-b", "main"]);
  git(root, &["add", "-A"]);
  git(root, &["commit", "-qm", "base"]);
  git(root, &["switch", "-qc", "topic"]);
  dir
}

#[test]
fn passes_when_adding_new_quint_connect_and_leaving_frozen_fixture_untouched() {
  let repo = init_base_repo();
  write_file(
    repo.path(),
    "mbt-replays/new-qc.json",
    &quint_connect_entry("crates/demo/specs/new_qc.qnt", "runs_qc").to_string(),
  );
  let out = run_policy(repo.path(), &["--base", "main"]);
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn passes_when_migrating_frozen_fixture_to_quint_connect_and_shrinking_lock() {
  let repo = init_base_repo();
  write_file(
    repo.path(),
    "mbt-replays/legacy.json",
    &quint_connect_entry("crates/demo/specs/legacy.qnt", "replays_legacy").to_string(),
  );
  fs::remove_file(repo.path().join("crates/demo/tests/legacy_traces.json")).unwrap();
  write_file(repo.path(), "mbt-replays/frozen-fixtures.lock", "");
  let out = run_policy(repo.path(), &["--base", "main"]);
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn passes_for_all_three_approved_exception_categories_in_sync_with_inventory() {
  let repo = init_base_repo();
  let cases = [
    ("mbt-replays/ex-cli.json", "cli-replay", "End-to-end CLI process replay cannot run in-process"),
    ("mbt-replays/ex-neg.json", "negative-control", "Mutant counterexample cannot be represented in quint-connect"),
    ("mbt-replays/ex-sim.json", "simulation", "Multi-seed quint run simulation not expressible in quint-connect"),
  ];
  let mut table = String::from(
    "# MBT Fixture Exceptions Inventory\n\n<!-- mbt-fixture-exceptions:start -->\n| Registration | Kind | Generator | \
     Reason |\n|---|---|---|---|\n",
  );
  for (path, kind, reason) in cases {
    let mut entry = fixture_entry(
      "crates/demo/specs/ex.qnt",
      "replays_exception",
      "crates/demo/tests/legacy_traces.json",
      "scripts/quint_run_fixtures.py",
    );
    entry["fixture_exception_kind"] = json!(kind);
    entry["fixture_exception_reason"] = json!(reason);
    write_file(repo.path(), path, &entry.to_string());
    table.push_str(&format!("| `{path}` | `{kind}` | `scripts/quint_run_fixtures.py` | {reason} |\n"));
  }
  table.push_str("<!-- mbt-fixture-exceptions:end -->\n");
  write_file(repo.path(), "docs/verification/mbt-fixture-exceptions.md", &table);

  let out = run_policy(repo.path(), &["--base", "main"]);
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn passes_for_pure_wiring_update_on_frozen_registration_without_touching_fixture() {
  let repo = init_base_repo();
  let mut entry = fixture_entry(
    "crates/demo/specs/legacy.qnt",
    "replays_legacy",
    "crates/demo/tests/legacy_traces.json",
    "scripts/quint_run_fixtures.py",
  );
  entry["source"] = json!("crates/demo/tests/renamed_demo_mbt_test.rs");
  entry["step"] = json!("cargo nextest run");
  write_file(repo.path(), "mbt-replays/legacy.json", &entry.to_string());

  let out = run_policy(repo.path(), &["--base", "main"]);
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn passes_on_minimal_stub_repo_without_mbt_replays_directory() {
  let dir = tempdir().unwrap();
  let out = run_policy(dir.path(), &[]);
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn negative_control_rejects_new_unapproved_fixture_registration() {
  let repo = init_base_repo();
  write_file(
    repo.path(),
    "mbt-replays/brand-new.json",
    &fixture_entry(
      "crates/demo/specs/new.qnt",
      "replays_new",
      "crates/demo/tests/legacy_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[UNAPPROVED_FIXTURE] mbt-replays/brand-new.json:"), "{stderr}");
}

#[test]
fn negative_control_rejects_invalid_exception_kind_empty_reason_and_missing_generator() {
  let repo = init_base_repo();
  let mut bad = fixture_entry(
    "crates/demo/specs/bad.qnt",
    "replays_bad",
    "crates/demo/tests/legacy_traces.json",
    "scripts/nonexistent_generator.py",
  );
  bad["fixture_exception_kind"] = json!("convenience");
  bad["fixture_exception_reason"] = json!("   ");
  write_file(repo.path(), "mbt-replays/bad-exception.json", &bad.to_string());

  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[INVALID_EXCEPTION] mbt-replays/bad-exception.json: `fixture_exception_kind`"), "{stderr}");
  assert!(
    stderr.contains("[INVALID_EXCEPTION] mbt-replays/bad-exception.json: `fixture_exception_reason`"),
    "{stderr}"
  );
  assert!(stderr.contains("[INVALID_EXCEPTION] mbt-replays/bad-exception.json: `generator`"), "{stderr}");
}

#[test]
fn negative_control_rejects_growing_frozen_fixtures_lock_relative_to_base() {
  let repo = init_base_repo();
  write_file(
    repo.path(),
    "mbt-replays/sneaky.json",
    &fixture_entry(
      "crates/demo/specs/sneaky.qnt",
      "replays_sneaky",
      "crates/demo/tests/legacy_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  write_file(repo.path(), "mbt-replays/frozen-fixtures.lock", "mbt-replays/legacy.json\nmbt-replays/sneaky.json\n");

  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[LOCK_GREW] mbt-replays/frozen-fixtures.lock: added `mbt-replays/sneaky.json`"), "{stderr}");
}

#[test]
fn negative_control_rejects_touching_frozen_fixture_json_without_migration() {
  let repo = init_base_repo();
  write_file(repo.path(), "crates/demo/tests/legacy_traces.json", "{\"states\":[{\"step\":1}]}\n");

  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(
    stderr.contains(
      "[FROZEN_FIXTURE_TOUCHED] mbt-replays/legacy.json: frozen fixture `crates/demo/tests/legacy_traces.json`"
    ),
    "{stderr}"
  );
}

#[test]
fn negative_control_rejects_touching_frozen_registration_semantic_fields() {
  let repo = init_base_repo();
  let updated = fixture_entry(
    "crates/demo/specs/legacy_v2.qnt",
    "replays_legacy_v2",
    "crates/demo/tests/legacy_traces.json",
    "scripts/quint_run_fixtures.py",
  );
  write_file(repo.path(), "mbt-replays/legacy.json", &updated.to_string());

  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/legacy.json: modified spec, test"), "{stderr}");
}

#[test]
fn negative_control_rejects_exception_inventory_drift_both_directions() {
  let repo = init_base_repo();
  // Direction 1: exception declared in mbt-replays/ but missing from docs/verification/mbt-fixture-exceptions.md.
  let mut entry = fixture_entry(
    "crates/demo/specs/sim.qnt",
    "replays_sim",
    "crates/demo/tests/legacy_traces.json",
    "scripts/quint_run_fixtures.py",
  );
  entry["fixture_exception_kind"] = json!("simulation");
  entry["fixture_exception_reason"] = json!("Long-horizon quint run simulation");
  write_file(repo.path(), "mbt-replays/sim.json", &entry.to_string());

  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(
    stderr.contains("[EXCEPTION_INVENTORY_DRIFT] mbt-replays/sim.json: approved exception is missing from"),
    "{stderr}"
  );

  // Direction 2: extra row in docs/verification/mbt-fixture-exceptions.md with no registration.
  fs::remove_file(repo.path().join("mbt-replays/sim.json")).unwrap();
  let extra_doc = "\
# MBT Fixture Exceptions Inventory

<!-- mbt-fixture-exceptions:start -->
| Registration | Kind | Generator | Reason |
|---|---|---|---|
| `mbt-replays/ghost.json` | `cli-replay` | `scripts/quint_run_fixtures.py` | Stale row |
<!-- mbt-fixture-exceptions:end -->
";
  write_file(repo.path(), "docs/verification/mbt-fixture-exceptions.md", extra_doc);

  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(
    stderr.contains(
      "[EXCEPTION_INVENTORY_DRIFT] mbt-replays/ghost.json: listed in docs/verification/mbt-fixture-exceptions.md"
    ),
    "{stderr}"
  );
}

#[test]
fn negative_control_rejects_stale_lock_entry_after_migration_to_quint_connect() {
  let repo = init_base_repo();
  write_file(
    repo.path(),
    "mbt-replays/legacy.json",
    &quint_connect_entry("crates/demo/specs/legacy.qnt", "replays_legacy").to_string(),
  );
  // Deliberately forget to remove mbt-replays/legacy.json from frozen-fixtures.lock.
  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(
    stderr.contains(
      "[STALE_LOCK_ENTRY] mbt-replays/frozen-fixtures.lock: `mbt-replays/legacy.json` is now `mode: \"quint-connect\"`"
    ),
    "{stderr}"
  );
}

#[test]
fn real_repository_passes_mbt_replay_policy() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let out = xtask_cli().arg("mbt-replay-policy").arg(&repo).output().unwrap();
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}
