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
  run_policy_with_gha(root, extra_args, false)
}

fn run_policy_with_gha(root: &Path, extra_args: &[&str], github_actions: bool) -> Output {
  let mut cmd = xtask_cli();
  cmd.arg("mbt-replay-policy").arg("--root").arg(root).args(extra_args);
  if github_actions {
    cmd.env("GITHUB_ACTIONS", "true");
  } else {
    cmd.env_remove("GITHUB_ACTIONS");
  }
  cmd.output().unwrap()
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
  // Direction 1: exception declared in mbt-replays/ but missing from
  // docs/verification/mbt-fixture-exceptions.md.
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
fn emits_continuous_warnings_for_frozen_legacy_fixtures_and_github_annotation() {
  let dir = tempdir().unwrap();
  let root = dir.path();
  write_file(root, "scripts/quint_run_fixtures.py", "# generator\n");
  write_file(root, "crates/demo/tests/legacy_traces.json", "{\"states\":[]}\n");
  for (rel, spec, test) in [
    ("mbt-replays/legacy-a.json", "crates/demo/specs/a.qnt", "replays_a"),
    ("mbt-replays/legacy-b.json", "crates/demo/specs/b.qnt", "replays_b"),
  ] {
    write_file(
      root,
      rel,
      &fixture_entry(spec, test, "crates/demo/tests/legacy_traces.json", "scripts/quint_run_fixtures.py").to_string(),
    );
  }
  write_file(root, "mbt-replays/qc.json", &quint_connect_entry("crates/demo/specs/qc.qnt", "runs_qc").to_string());
  let mut exc = fixture_entry(
    "crates/demo/specs/sim.qnt",
    "replays_sim",
    "crates/demo/tests/legacy_traces.json",
    "scripts/quint_run_fixtures.py",
  );
  exc["fixture_exception_kind"] = json!("simulation");
  exc["fixture_exception_reason"] = json!("Multi-seed quint run simulation");
  write_file(root, "mbt-replays/sim.json", &exc.to_string());
  write_file(root, "mbt-replays/frozen-fixtures.lock", "mbt-replays/legacy-a.json\nmbt-replays/legacy-b.json\n");
  write_file(
    root,
    "docs/verification/mbt-fixture-exceptions.md",
    "# MBT Fixture Exceptions Inventory\n\n<!-- mbt-fixture-exceptions:start -->\n| Registration | Kind | Generator | \
     Reason |\n|---|---|---|---|\n| `mbt-replays/sim.json` | `simulation` | `scripts/quint_run_fixtures.py` | \
     Multi-seed quint run simulation |\n<!-- mbt-fixture-exceptions:end -->\n",
  );

  let local = run_policy_with_gha(root, &["--no-base"], false);
  let local_stdout = String::from_utf8_lossy(&local.stdout);
  let local_stderr = String::from_utf8_lossy(&local.stderr);
  assert!(local.status.success(), "{local_stderr}");
  assert!(local_stdout.lines().any(|l| l == "ok"), "{local_stdout}");
  assert!(!local_stdout.contains("::warning"), "{local_stdout}");
  assert!(
    local_stderr.contains(
      "warning[legacy-fixture-compat]: mbt-replays/legacy-a.json: frozen legacy mode=\"fixture\" registration \
       remains; migrate to mode=\"quint-connect\""
    ),
    "{local_stderr}"
  );
  assert!(
    local_stderr.contains(
      "warning[legacy-fixture-compat]: mbt-replays/legacy-b.json: frozen legacy mode=\"fixture\" registration \
       remains; migrate to mode=\"quint-connect\""
    ),
    "{local_stderr}"
  );
  assert!(local_stderr.contains("warnings by rule: legacy-fixture-compat=2"), "{local_stderr}");
  assert!(
    local_stderr
      .contains("4 replays, 0 violations, 2 warnings (quint-connect=1, approved-exceptions=1, frozen-legacy-compat=2)"),
    "{local_stderr}"
  );

  let gha = run_policy_with_gha(root, &["--no-base"], true);
  let gha_stdout = String::from_utf8_lossy(&gha.stdout);
  let gha_stderr = String::from_utf8_lossy(&gha.stderr);
  assert!(gha.status.success(), "{gha_stderr}");
  assert!(
    gha_stdout.contains(
      "::warning file=mbt-replays/frozen-fixtures.lock,title=Legacy MBT fixture compat debt::2 legacy \
       mode=\"fixture\" registration(s) remain frozen in mbt-replays/frozen-fixtures.lock."
    ),
    "{gha_stdout}"
  );
  assert!(gha_stderr.contains("warnings by rule: legacy-fixture-compat=2"), "{gha_stderr}");
}

#[test]
fn emits_warning_when_empty_legacy_lock_file_still_exists() {
  let dir = tempdir().unwrap();
  let root = dir.path();
  write_file(root, "mbt-replays/qc.json", &quint_connect_entry("crates/demo/specs/qc.qnt", "runs_qc").to_string());
  write_file(root, "mbt-replays/frozen-fixtures.lock", "");
  write_file(root, "docs/verification/mbt-fixture-exceptions.md", EMPTY_INVENTORY);

  let local = run_policy_with_gha(root, &["--no-base"], false);
  let local_stdout = String::from_utf8_lossy(&local.stdout);
  let local_stderr = String::from_utf8_lossy(&local.stderr);
  assert!(local.status.success(), "{local_stderr}");
  assert!(!local_stdout.contains("::warning"), "{local_stdout}");
  assert!(
    local_stderr.contains(
      "warning[empty-legacy-compat-lock]: mbt-replays/frozen-fixtures.lock: 0 legacy entries remain; delete this file \
       and retire the legacy freeze mechanism"
    ),
    "{local_stderr}"
  );
  assert!(local_stderr.contains("warnings by rule: empty-legacy-compat-lock=1"), "{local_stderr}");

  let gha = run_policy_with_gha(root, &["--no-base"], true);
  let gha_stdout = String::from_utf8_lossy(&gha.stdout);
  assert!(gha.status.success(), "{}", String::from_utf8_lossy(&gha.stderr));
  assert!(
    gha_stdout.contains(
      "::warning file=mbt-replays/frozen-fixtures.lock,title=Empty legacy compat \
       lock::mbt-replays/frozen-fixtures.lock has 0 entries; delete it and retire the freeze mechanism."
    ),
    "{gha_stdout}"
  );
}

#[test]
fn emits_no_warnings_on_clean_repo_without_lock_file() {
  let dir = tempdir().unwrap();
  let root = dir.path();
  write_file(root, "scripts/quint_run_fixtures.py", "# generator\n");
  write_file(root, "crates/demo/tests/cli_traces.json", "{\"states\":[]}\n");
  write_file(root, "mbt-replays/qc.json", &quint_connect_entry("crates/demo/specs/qc.qnt", "runs_qc").to_string());
  let mut exc = fixture_entry(
    "crates/demo/specs/cli.qnt",
    "replays_cli",
    "crates/demo/tests/cli_traces.json",
    "scripts/quint_run_fixtures.py",
  );
  exc["fixture_exception_kind"] = json!("cli-replay");
  exc["fixture_exception_reason"] = json!("End-to-end CLI process replay");
  write_file(root, "mbt-replays/cli.json", &exc.to_string());
  write_file(
    root,
    "docs/verification/mbt-fixture-exceptions.md",
    "# MBT Fixture Exceptions Inventory\n\n<!-- mbt-fixture-exceptions:start -->\n| Registration | Kind | Generator | \
     Reason |\n|---|---|---|---|\n| `mbt-replays/cli.json` | `cli-replay` | `scripts/quint_run_fixtures.py` | \
     End-to-end CLI process replay |\n<!-- mbt-fixture-exceptions:end -->\n",
  );

  let gha = run_policy_with_gha(root, &["--no-base"], true);
  let stdout = String::from_utf8_lossy(&gha.stdout);
  let stderr = String::from_utf8_lossy(&gha.stderr);
  assert!(gha.status.success(), "{stderr}");
  assert!(stdout.lines().any(|l| l == "ok"), "{stdout}");
  assert!(!stdout.contains("::warning"), "{stdout}");
  assert!(!stderr.contains("warning[legacy-fixture-compat]"), "{stderr}");
  assert!(!stderr.contains("warning[empty-legacy-compat-lock]"), "{stderr}");
  assert!(stderr.contains("warnings by rule: none"), "{stderr}");
  assert!(
    stderr
      .contains("2 replays, 0 violations, 0 warnings (quint-connect=1, approved-exceptions=1, frozen-legacy-compat=0)"),
    "{stderr}"
  );
}

#[test]
fn emits_continuous_warnings_and_gha_annotation_even_when_policy_fails() {
  let dir = tempdir().unwrap();
  let root = dir.path();
  write_file(root, "scripts/quint_run_fixtures.py", "# generator\n");
  write_file(root, "crates/demo/tests/legacy_traces.json", "{\"states\":[]}\n");
  for (rel, spec, test) in [
    ("mbt-replays/legacy-a.json", "crates/demo/specs/a.qnt", "replays_a"),
    ("mbt-replays/legacy-b.json", "crates/demo/specs/b.qnt", "replays_b"),
  ] {
    write_file(
      root,
      rel,
      &fixture_entry(spec, test, "crates/demo/tests/legacy_traces.json", "scripts/quint_run_fixtures.py").to_string(),
    );
  }
  write_file(root, "mbt-replays/frozen-fixtures.lock", "mbt-replays/legacy-a.json\nmbt-replays/legacy-b.json\n");
  write_file(root, "docs/verification/mbt-fixture-exceptions.md", EMPTY_INVENTORY);
  git(root, &["init", "-q", "-b", "main"]);
  git(root, &["add", "-A"]);
  git(root, &["commit", "-qm", "base"]);
  git(root, &["switch", "-qc", "topic"]);

  // Add a new unapproved fixture registration so the policy check fails.
  write_file(
    root,
    "mbt-replays/brand-new.json",
    &fixture_entry(
      "crates/demo/specs/new.qnt",
      "replays_new",
      "crates/demo/tests/legacy_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );

  let local = run_policy_with_gha(root, &["--base", "main"], false);
  let local_stdout = String::from_utf8_lossy(&local.stdout);
  let local_stderr = String::from_utf8_lossy(&local.stderr);
  assert_eq!(local.status.code(), Some(1), "{local_stderr}");
  assert!(!local_stdout.lines().any(|l| l == "ok"), "{local_stdout}");
  assert!(!local_stdout.contains("::warning"), "{local_stdout}");
  assert!(local_stderr.contains("[UNAPPROVED_FIXTURE] mbt-replays/brand-new.json:"), "{local_stderr}");
  assert!(
    local_stderr.contains(
      "warning[legacy-fixture-compat]: mbt-replays/legacy-a.json: frozen legacy mode=\"fixture\" registration \
       remains; migrate to mode=\"quint-connect\""
    ),
    "{local_stderr}"
  );
  assert!(
    local_stderr.contains(
      "warning[legacy-fixture-compat]: mbt-replays/legacy-b.json: frozen legacy mode=\"fixture\" registration \
       remains; migrate to mode=\"quint-connect\""
    ),
    "{local_stderr}"
  );
  assert!(local_stderr.contains("warnings by rule: legacy-fixture-compat=2"), "{local_stderr}");
  assert!(
    local_stderr
      .contains("3 replays, 1 violations, 2 warnings (quint-connect=0, approved-exceptions=0, frozen-legacy-compat=2)"),
    "{local_stderr}"
  );
  assert!(local_stderr.contains("mbt-replay-policy: 1 violation(s)"), "{local_stderr}");

  let gha = run_policy_with_gha(root, &["--base", "main"], true);
  let gha_stdout = String::from_utf8_lossy(&gha.stdout);
  let gha_stderr = String::from_utf8_lossy(&gha.stderr);
  assert_eq!(gha.status.code(), Some(1), "{gha_stderr}");
  assert!(!gha_stdout.lines().any(|l| l == "ok"), "{gha_stdout}");
  assert!(
    gha_stdout.contains(
      "::warning file=mbt-replays/frozen-fixtures.lock,title=Legacy MBT fixture compat debt::2 legacy \
       mode=\"fixture\" registration(s) remain frozen in mbt-replays/frozen-fixtures.lock."
    ),
    "{gha_stdout}"
  );
  assert!(gha_stderr.contains("[UNAPPROVED_FIXTURE] mbt-replays/brand-new.json:"), "{gha_stderr}");
  assert!(gha_stderr.contains("warning[legacy-fixture-compat]: mbt-replays/legacy-a.json:"), "{gha_stderr}");
  assert!(gha_stderr.contains("warning[legacy-fixture-compat]: mbt-replays/legacy-b.json:"), "{gha_stderr}");
  assert!(gha_stderr.contains("warnings by rule: legacy-fixture-compat=2"), "{gha_stderr}");
}

fn write_workspace_crate(root: &Path, rel_dir: &str, name: &str) {
  write_file(
    root,
    &format!("{rel_dir}/Cargo.toml"),
    &format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"),
  );
  write_file(root, &format!("{rel_dir}/src/lib.rs"), "");
}

fn write_root_workspace(root: &Path, members: &[&str]) {
  let quoted: Vec<String> = members.iter().map(|m| format!("  \"{m}\"")).collect();
  write_file(root, "Cargo.toml", &format!("[workspace]\nresolver = \"2\"\nmembers = [\n{},\n]\n", quoted.join(",\n")));
}

fn init_movable_workspace_repo() -> TempDir {
  let dir = tempdir().unwrap();
  let root = dir.path();
  write_root_workspace(root, &["crates/fraktor-actor", "crates/fraktor-actor-kernel"]);
  write_workspace_crate(root, "crates/fraktor-actor", "fraktor-actor");
  write_workspace_crate(root, "crates/fraktor-actor-kernel", "fraktor-actor-kernel");
  write_file(root, "scripts/quint_run_fixtures.py", "# generator\n");
  write_file(root, "scripts/other_generator.py", "# other\n");
  write_file(
    root,
    "crates/fraktor-actor/tests/actor_traces.json",
    "{\"spec\":\"crates/fraktor-actor/specs/actor.qnt\",\"kernel\":\"crates/fraktor-actor-kernel/specs/kernel.qnt\",\"states\":[1]}\n",
  );
  write_file(
    root,
    "crates/fraktor-actor-kernel/tests/kernel_traces.json",
    "{\"spec\":\"crates/fraktor-actor-kernel/specs/kernel.qnt\",\"states\":[2]}\n",
  );
  write_file(
    root,
    "mbt-replays/actor.json",
    &fixture_entry(
      "crates/fraktor-actor/specs/actor.qnt",
      "replays_actor",
      "crates/fraktor-actor/tests/actor_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  write_file(
    root,
    "mbt-replays/kernel.json",
    &fixture_entry(
      "crates/fraktor-actor-kernel/specs/kernel.qnt",
      "replays_kernel",
      "crates/fraktor-actor-kernel/tests/kernel_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  write_file(root, "mbt-replays/frozen-fixtures.lock", "mbt-replays/actor.json\nmbt-replays/kernel.json\n");
  write_file(root, "docs/verification/mbt-fixture-exceptions.md", EMPTY_INVENTORY);
  git(root, &["init", "-q", "-b", "main"]);
  git(root, &["add", "-A"]);
  git(root, &["commit", "-qm", "base"]);
  git(root, &["switch", "-qc", "topic"]);
  dir
}

fn apply_prefix_crate_moves(root: &Path) {
  fs::remove_dir_all(root.join("crates/fraktor-actor")).unwrap();
  fs::remove_dir_all(root.join("crates/fraktor-actor-kernel")).unwrap();
  write_root_workspace(root, &["crates/actor/bundle", "crates/actor/kernel"]);
  write_workspace_crate(root, "crates/actor/bundle", "fraktor-actor");
  write_workspace_crate(root, "crates/actor/kernel", "fraktor-actor-kernel");
  write_file(
    root,
    "crates/actor/bundle/tests/actor_traces.json",
    "{\"spec\":\"crates/actor/bundle/specs/actor.qnt\",\"kernel\":\"crates/actor/kernel/specs/kernel.qnt\",\"states\":[1]}\n",
  );
  write_file(
    root,
    "crates/actor/kernel/tests/kernel_traces.json",
    "{\"spec\":\"crates/actor/kernel/specs/kernel.qnt\",\"states\":[2]}\n",
  );
  write_file(
    root,
    "mbt-replays/actor.json",
    &fixture_entry(
      "crates/actor/bundle/specs/actor.qnt",
      "replays_actor",
      "crates/actor/bundle/tests/actor_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  write_file(
    root,
    "mbt-replays/kernel.json",
    &fixture_entry(
      "crates/actor/kernel/specs/kernel.qnt",
      "replays_kernel",
      "crates/actor/kernel/tests/kernel_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
}

#[test]
fn passes_when_prefix_sharing_crates_move_and_only_crate_paths_change() {
  let repo = init_movable_workspace_repo();
  apply_prefix_crate_moves(repo.path());

  let out = run_policy(repo.path(), &["--base", "main"]);
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn negative_control_rejects_mutated_fixture_value_during_crate_move() {
  let repo = init_movable_workspace_repo();
  apply_prefix_crate_moves(repo.path());
  write_file(
    repo.path(),
    "crates/actor/bundle/tests/actor_traces.json",
    "{\"spec\":\"crates/actor/bundle/specs/actor.qnt\",\"kernel\":\"crates/actor/kernel/specs/kernel.qnt\",\"states\":[9]}\n",
  );

  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(
    stderr.contains(
      "[FROZEN_FIXTURE_TOUCHED] mbt-replays/actor.json: frozen fixture `crates/actor/bundle/tests/actor_traces.json`"
    ),
    "{stderr}"
  );
}

#[test]
fn negative_control_rejects_test_or_generator_change_during_crate_move() {
  let repo = init_movable_workspace_repo();
  apply_prefix_crate_moves(repo.path());
  write_file(
    repo.path(),
    "mbt-replays/actor.json",
    &fixture_entry(
      "crates/actor/bundle/specs/actor.qnt",
      "replays_actor_renamed",
      "crates/actor/bundle/tests/actor_traces.json",
      "scripts/other_generator.py",
    )
    .to_string(),
  );

  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(
    stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/actor.json: modified test, generator"),
    "{stderr}"
  );
}

#[test]
fn negative_control_rejects_package_rename_and_destination_collision_during_crate_move() {
  let repo = init_movable_workspace_repo();
  apply_prefix_crate_moves(repo.path());
  // Rename package at destination: no longer recognized as a move of fraktor-actor.
  write_workspace_crate(repo.path(), "crates/actor/bundle", "fraktor-actor-v2");

  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/actor.json:"), "{stderr}");

  // Destination collision: move fraktor-actor into fraktor-actor-kernel's base directory.
  let collision_repo = init_movable_workspace_repo();
  fs::remove_dir_all(collision_repo.path().join("crates/fraktor-actor")).unwrap();
  fs::remove_dir_all(collision_repo.path().join("crates/fraktor-actor-kernel")).unwrap();
  write_root_workspace(collision_repo.path(), &["crates/fraktor-actor-kernel", "crates/actor/kernel"]);
  write_workspace_crate(collision_repo.path(), "crates/fraktor-actor-kernel", "fraktor-actor");
  write_workspace_crate(collision_repo.path(), "crates/actor/kernel", "fraktor-actor-kernel");

  let out = run_policy(collision_repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("collides with base crate"), "{stderr}");
}

#[cfg(unix)]
#[test]
fn negative_control_rejects_mode_only_change_of_frozen_fixture_during_crate_move() {
  use std::os::unix::fs::PermissionsExt;

  let repo = init_movable_workspace_repo();
  apply_prefix_crate_moves(repo.path());
  let fixture = repo.path().join("crates/actor/bundle/tests/actor_traces.json");
  let mut perms = fs::metadata(&fixture).unwrap().permissions();
  perms.set_mode(0o755);
  fs::set_permissions(&fixture, perms).unwrap();

  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(
    stderr.contains(
      "[FROZEN_FIXTURE_TOUCHED] mbt-replays/actor.json: frozen fixture `crates/actor/bundle/tests/actor_traces.json`"
    ),
    "{stderr}"
  );
}

fn init_qnt_move_repo() -> TempDir {
  let dir = tempdir().unwrap();
  let root = dir.path();
  write_file(root, "scripts/quint_run_fixtures.py", "# generator\n");
  write_file(root, "scripts/other_generator.py", "# other\n");
  write_file(root, "crates/demo/specs/helper.qnt", "// spec-kind: interface\nmodule helper {\n  val k = 1\n}\n");
  write_file(
    root,
    "crates/demo/specs/legacy.qnt",
    "// spec-kind: impl\nmodule legacy {\n  import helper.* from \"./helper\"\n  val x = k\n}\n",
  );
  write_file(root, "crates/demo/specs/existing.qnt", "// spec-kind: impl\nmodule existing {\n  val y = 2\n}\n");
  write_file(root, "crates/demo/tests/legacy_traces.json", "{\"states\":[1]}\n");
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

fn apply_pure_qnt_move(root: &Path) {
  fs::remove_file(root.join("crates/demo/specs/helper.qnt")).unwrap();
  fs::remove_file(root.join("crates/demo/specs/legacy.qnt")).unwrap();
  write_file(
    root,
    "crates/demo/specs/interface/helper_contract.qnt",
    "// spec-kind: interface\nmodule helper {\n  val k = 1\n}\n",
  );
  write_file(
    root,
    "crates/demo/specs/impl/legacy_impl.qnt",
    "// spec-kind: impl\nmodule legacy {\n  import helper.* from \"../interface/helper_contract\"\n  val x = k\n}\n",
  );
  write_file(
    root,
    "mbt-replays/legacy.json",
    &fixture_entry(
      "crates/demo/specs/impl/legacy_impl.qnt",
      "replays_legacy",
      "crates/demo/tests/legacy_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
}

#[test]
fn passes_when_qnt_spec_moves_with_identical_content_and_updated_import_path() {
  let repo = init_qnt_move_repo();
  apply_pure_qnt_move(repo.path());

  let out = run_policy(repo.path(), &["--base", "main"]);
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn negative_control_rejects_qnt_move_with_modified_spec_content() {
  let repo = init_qnt_move_repo();
  apply_pure_qnt_move(repo.path());
  write_file(
    repo.path(),
    "crates/demo/specs/impl/legacy_impl.qnt",
    "// spec-kind: impl\nmodule legacy {\n  import helper.* from \"../interface/helper_contract\"\n  val x = k + 1\n}\n",
  );

  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/legacy.json: modified spec"), "{stderr}");
}

#[test]
fn negative_control_rejects_qnt_move_with_modified_imported_helper() {
  let repo = init_qnt_move_repo();
  apply_pure_qnt_move(repo.path());
  write_file(
    repo.path(),
    "crates/demo/specs/interface/helper_contract.qnt",
    "// spec-kind: interface\nmodule helper {\n  val k = 2\n}\n",
  );

  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/legacy.json: modified spec"), "{stderr}");
}

#[test]
fn negative_control_rejects_qnt_copy_or_retarget_to_existing_spec() {
  // Copy: old spec path remains in the working tree.
  let copy_repo = init_qnt_move_repo();
  apply_pure_qnt_move(copy_repo.path());
  write_file(
    copy_repo.path(),
    "crates/demo/specs/legacy.qnt",
    "// spec-kind: impl\nmodule legacy {\n  import helper.* from \"./helper\"\n  val x = k\n}\n",
  );
  let out = run_policy(copy_repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/legacy.json: modified spec"), "{stderr}");

  // Retarget: destination path already existed at base.
  let retarget_repo = init_qnt_move_repo();
  fs::remove_file(retarget_repo.path().join("crates/demo/specs/legacy.qnt")).unwrap();
  write_file(
    retarget_repo.path(),
    "crates/demo/specs/existing.qnt",
    "// spec-kind: impl\nmodule legacy {\n  import helper.* from \"./helper\"\n  val x = k\n}\n",
  );
  write_file(
    retarget_repo.path(),
    "mbt-replays/legacy.json",
    &fixture_entry(
      "crates/demo/specs/existing.qnt",
      "replays_legacy",
      "crates/demo/tests/legacy_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  let out = run_policy(retarget_repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/legacy.json: modified spec"), "{stderr}");
}

#[test]
fn negative_control_rejects_qnt_move_combined_with_fixture_or_test_edit() {
  let fixture_repo = init_qnt_move_repo();
  apply_pure_qnt_move(fixture_repo.path());
  write_file(fixture_repo.path(), "crates/demo/tests/legacy_traces.json", "{\"states\":[9]}\n");
  let out = run_policy(fixture_repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(
    stderr.contains(
      "[FROZEN_FIXTURE_TOUCHED] mbt-replays/legacy.json: frozen fixture `crates/demo/tests/legacy_traces.json`"
    ),
    "{stderr}"
  );

  let reg_repo = init_qnt_move_repo();
  apply_pure_qnt_move(reg_repo.path());
  write_file(
    reg_repo.path(),
    "mbt-replays/legacy.json",
    &fixture_entry(
      "crates/demo/specs/impl/legacy_impl.qnt",
      "replays_legacy_renamed",
      "crates/demo/tests/legacy_traces.json",
      "scripts/other_generator.py",
    )
    .to_string(),
  );
  let out = run_policy(reg_repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(
    stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/legacy.json: modified test, generator"),
    "{stderr}"
  );
}

fn init_importer_and_helper_repo(importer_reg: &str, helper_reg: &str) -> TempDir {
  let dir = tempdir().unwrap();
  let root = dir.path();
  write_file(root, "scripts/quint_run_fixtures.py", "# generator\n");
  write_file(root, "crates/demo/specs/helper.qnt", "// spec-kind: interface\nmodule helper {\n  val k = 1\n}\n");
  write_file(
    root,
    "crates/demo/specs/legacy.qnt",
    "// spec-kind: impl\nmodule legacy {\n  import helper.* from \"./helper\"\n  val x = k\n}\n",
  );
  write_file(root, "crates/demo/specs/existing.qnt", "// spec-kind: impl\nmodule existing {\n  val y = 2\n}\n");
  write_file(root, "crates/demo/tests/legacy_traces.json", "{\"states\":[1]}\n");
  write_file(root, "crates/demo/tests/helper_traces.json", "{\"states\":[2]}\n");
  write_file(
    root,
    importer_reg,
    &fixture_entry(
      "crates/demo/specs/legacy.qnt",
      "replays_legacy",
      "crates/demo/tests/legacy_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  write_file(
    root,
    helper_reg,
    &fixture_entry(
      "crates/demo/specs/helper.qnt",
      "replays_helper",
      "crates/demo/tests/helper_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  let mut lock_entries = [importer_reg, helper_reg];
  lock_entries.sort();
  write_file(root, "mbt-replays/frozen-fixtures.lock", &format!("{}\n{}\n", lock_entries[0], lock_entries[1]));
  write_file(root, "docs/verification/mbt-fixture-exceptions.md", EMPTY_INVENTORY);
  git(root, &["init", "-q", "-b", "main"]);
  git(root, &["add", "-A"]);
  git(root, &["commit", "-qm", "base"]);
  git(root, &["switch", "-qc", "topic"]);
  dir
}

fn apply_helper_copy_and_importer_move(root: &Path, importer_reg: &str, helper_reg: &str) {
  fs::remove_file(root.join("crates/demo/specs/legacy.qnt")).unwrap();
  write_file(
    root,
    "crates/demo/specs/interface/helper_contract.qnt",
    "// spec-kind: interface\nmodule helper {\n  val k = 1\n}\n",
  );
  write_file(
    root,
    "crates/demo/specs/impl/legacy_impl.qnt",
    "// spec-kind: impl\nmodule legacy {\n  import helper.* from \"../interface/helper_contract\"\n  val x = k\n}\n",
  );
  write_file(
    root,
    importer_reg,
    &fixture_entry(
      "crates/demo/specs/impl/legacy_impl.qnt",
      "replays_legacy",
      "crates/demo/tests/legacy_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  write_file(
    root,
    helper_reg,
    &fixture_entry(
      "crates/demo/specs/interface/helper_contract.qnt",
      "replays_helper",
      "crates/demo/tests/helper_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
}

#[test]
fn negative_control_rejects_helper_copy_regardless_of_importer_check_order() {
  // Importer checked before helper: helper copy (old path retained) must still be rejected.
  let copy_repo = init_importer_and_helper_repo("mbt-replays/a-importer.json", "mbt-replays/b-helper.json");
  apply_helper_copy_and_importer_move(copy_repo.path(), "mbt-replays/a-importer.json", "mbt-replays/b-helper.json");
  let out = run_policy(copy_repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/b-helper.json: modified spec"), "{stderr}");
  assert!(!stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/a-importer.json:"), "{stderr}");

  // Reverse order: rejected helper copy checked before valid importer move must not poison
  // importer.
  let reverse_repo = init_importer_and_helper_repo("mbt-replays/b-importer.json", "mbt-replays/a-helper.json");
  apply_helper_copy_and_importer_move(reverse_repo.path(), "mbt-replays/b-importer.json", "mbt-replays/a-helper.json");
  let out = run_policy(reverse_repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/a-helper.json: modified spec"), "{stderr}");
  assert!(!stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/b-importer.json:"), "{stderr}");
}

#[test]
fn negative_control_rejects_helper_retarget_to_existing_spec_after_importer_check() {
  let retarget_repo = init_importer_and_helper_repo("mbt-replays/a-importer.json", "mbt-replays/b-helper.json");
  fs::remove_file(retarget_repo.path().join("crates/demo/specs/legacy.qnt")).unwrap();
  fs::remove_file(retarget_repo.path().join("crates/demo/specs/helper.qnt")).unwrap();
  write_file(
    retarget_repo.path(),
    "crates/demo/specs/existing.qnt",
    "// spec-kind: interface\nmodule helper {\n  val k = 1\n}\n",
  );
  write_file(
    retarget_repo.path(),
    "crates/demo/specs/impl/legacy_impl.qnt",
    "// spec-kind: impl\nmodule legacy {\n  import helper.* from \"../existing\"\n  val x = k\n}\n",
  );
  write_file(
    retarget_repo.path(),
    "mbt-replays/a-importer.json",
    &fixture_entry(
      "crates/demo/specs/impl/legacy_impl.qnt",
      "replays_legacy",
      "crates/demo/tests/legacy_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  write_file(
    retarget_repo.path(),
    "mbt-replays/b-helper.json",
    &fixture_entry(
      "crates/demo/specs/existing.qnt",
      "replays_helper",
      "crates/demo/tests/helper_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  let out = run_policy(retarget_repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/b-helper.json: modified spec"), "{stderr}");
  assert!(!stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/a-importer.json:"), "{stderr}");
}

#[test]
fn negative_control_rejects_deleted_spec_or_nonexistent_move_target() {
  let repo = init_qnt_move_repo();
  fs::remove_file(repo.path().join("crates/demo/specs/legacy.qnt")).unwrap();
  write_file(
    repo.path(),
    "mbt-replays/legacy.json",
    &fixture_entry(
      "crates/demo/specs/impl/missing_impl.qnt",
      "replays_legacy",
      "crates/demo/tests/legacy_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );

  let out = run_policy(repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/legacy.json: modified spec"), "{stderr}");
}

#[test]
fn negative_control_rejects_qnt_move_retargeting_import_to_different_or_missing_file() {
  // Import retargeted to a different existing file.
  let diff_repo = init_qnt_move_repo();
  apply_pure_qnt_move(diff_repo.path());
  write_file(
    diff_repo.path(),
    "crates/demo/specs/impl/legacy_impl.qnt",
    "// spec-kind: impl\nmodule legacy {\n  import helper.* from \"../existing\"\n  val x = k\n}\n",
  );
  let out = run_policy(diff_repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/legacy.json: modified spec"), "{stderr}");

  // Import retargeted to a missing file.
  let missing_repo = init_qnt_move_repo();
  apply_pure_qnt_move(missing_repo.path());
  write_file(
    missing_repo.path(),
    "crates/demo/specs/impl/legacy_impl.qnt",
    "// spec-kind: impl\nmodule legacy {\n  import helper.* from \"../interface/missing_helper\"\n  val x = k\n}\n",
  );
  let out = run_policy(missing_repo.path(), &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/legacy.json: modified spec"), "{stderr}");
}

#[test]
fn passes_multi_module_qnt_stem_rename_when_explicit_main_or_suffix_preserved() {
  // 1. Multi-module `.qnt` renamed to a completely different stem, with explicit `main` preserved
  //    in `scripts/quint_fixtures/multi.py` -> exempt.
  let explicit_repo = tempdir().unwrap();
  let root = explicit_repo.path();
  let multi_qnt = "// spec-kind: impl\nmodule helper {\n  val k = 1\n}\nmodule core {\n  val x = 1\n}\n";
  write_file(root, "scripts/quint_run_fixtures.py", "# generator\n");
  write_file(
    root,
    "scripts/quint_fixtures/multi.py",
    "FIXTURE = Fixture(\n    spec=\"crates/demo/specs/core.qnt\",\n    main=\"core\",\n)\n",
  );
  write_file(root, "crates/demo/specs/core.qnt", multi_qnt);
  write_file(root, "crates/demo/tests/core_traces.json", "{\"states\":[1]}\n");
  write_file(
    root,
    "mbt-replays/core.json",
    &fixture_entry(
      "crates/demo/specs/core.qnt",
      "replays_core",
      "crates/demo/tests/core_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  write_file(root, "mbt-replays/frozen-fixtures.lock", "mbt-replays/core.json\n");
  write_file(root, "docs/verification/mbt-fixture-exceptions.md", EMPTY_INVENTORY);
  git(root, &["init", "-q", "-b", "main"]);
  git(root, &["add", "-A"]);
  git(root, &["commit", "-qm", "base"]);
  git(root, &["switch", "-qc", "topic"]);

  fs::remove_file(root.join("crates/demo/specs/core.qnt")).unwrap();
  write_file(root, "crates/demo/specs/impl/renamed_impl.qnt", multi_qnt);
  write_file(
    root,
    "scripts/quint_fixtures/multi.py",
    "FIXTURE = Fixture(\n    spec=\"crates/demo/specs/impl/renamed_impl.qnt\",\n    main=\"core\",\n)\n",
  );
  write_file(
    root,
    "mbt-replays/core.json",
    &fixture_entry(
      "crates/demo/specs/impl/renamed_impl.qnt",
      "replays_core",
      "crates/demo/tests/core_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  let out = run_policy(root, &["--base", "main"]);
  assert!(out.status.success(), "explicit main preserved should pass:\n{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn negative_control_rejects_multi_module_qnt_stem_rename_changing_or_losing_default_main() {
  let multi_qnt = "// spec-kind: impl\nmodule helper {\n  val k = 1\n}\nmodule core {\n  val x = 1\n}\n";

  // Case 1: Stem changes from `core` to `helper_impl` without explicit `main` -> default main
  // changes from `core` to `helper` -> rejected.
  let changed_repo = tempdir().unwrap();
  let root = changed_repo.path();
  write_file(root, "scripts/quint_run_fixtures.py", "# generator\n");
  write_file(root, "crates/demo/specs/core.qnt", multi_qnt);
  write_file(root, "crates/demo/tests/core_traces.json", "{\"states\":[1]}\n");
  write_file(
    root,
    "mbt-replays/core.json",
    &fixture_entry(
      "crates/demo/specs/core.qnt",
      "replays_core",
      "crates/demo/tests/core_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  write_file(root, "mbt-replays/frozen-fixtures.lock", "mbt-replays/core.json\n");
  write_file(root, "docs/verification/mbt-fixture-exceptions.md", EMPTY_INVENTORY);
  git(root, &["init", "-q", "-b", "main"]);
  git(root, &["add", "-A"]);
  git(root, &["commit", "-qm", "base"]);
  git(root, &["switch", "-qc", "topic"]);

  fs::remove_file(root.join("crates/demo/specs/core.qnt")).unwrap();
  write_file(root, "crates/demo/specs/impl/helper_impl.qnt", multi_qnt);
  write_file(
    root,
    "mbt-replays/core.json",
    &fixture_entry(
      "crates/demo/specs/impl/helper_impl.qnt",
      "replays_core",
      "crates/demo/tests/core_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  let out = run_policy(root, &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "default main change must be rejected:\n{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/core.json: modified spec"), "{stderr}");

  // Case 2: Stem changes from `core` to `unrelated_impl` without explicit `main` -> default main
  // disappears -> rejected.
  fs::remove_file(root.join("crates/demo/specs/impl/helper_impl.qnt")).unwrap();
  write_file(root, "crates/demo/specs/impl/unrelated_impl.qnt", multi_qnt);
  write_file(
    root,
    "mbt-replays/core.json",
    &fixture_entry(
      "crates/demo/specs/impl/unrelated_impl.qnt",
      "replays_core",
      "crates/demo/tests/core_traces.json",
      "scripts/quint_run_fixtures.py",
    )
    .to_string(),
  );
  let out = run_policy(root, &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "lost default main must be rejected:\n{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/core.json: modified spec"), "{stderr}");

  // Case 3: Non-stripping generator renaming `core.qnt` -> `core_impl.qnt` without explicit `main`
  // loses Quint's default main module -> rejected.
  let non_strip_repo = tempdir().unwrap();
  let root = non_strip_repo.path();
  write_file(root, "scripts/other_generator.py", "# generator\n");
  write_file(root, "crates/demo/specs/core.qnt", multi_qnt);
  write_file(root, "crates/demo/tests/core_traces.json", "{\"states\":[1]}\n");
  write_file(
    root,
    "mbt-replays/core.json",
    &fixture_entry(
      "crates/demo/specs/core.qnt",
      "replays_core",
      "crates/demo/tests/core_traces.json",
      "scripts/other_generator.py",
    )
    .to_string(),
  );
  write_file(root, "mbt-replays/frozen-fixtures.lock", "mbt-replays/core.json\n");
  write_file(root, "docs/verification/mbt-fixture-exceptions.md", EMPTY_INVENTORY);
  git(root, &["init", "-q", "-b", "main"]);
  git(root, &["add", "-A"]);
  git(root, &["commit", "-qm", "base"]);
  git(root, &["switch", "-qc", "topic"]);

  fs::remove_file(root.join("crates/demo/specs/core.qnt")).unwrap();
  write_file(root, "crates/demo/specs/impl/core_impl.qnt", multi_qnt);
  write_file(
    root,
    "mbt-replays/core.json",
    &fixture_entry(
      "crates/demo/specs/impl/core_impl.qnt",
      "replays_core",
      "crates/demo/tests/core_traces.json",
      "scripts/other_generator.py",
    )
    .to_string(),
  );
  let out = run_policy(root, &["--base", "main"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "non-stripping generator stem rename must be rejected:\n{stderr}");
  assert!(stderr.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/core.json: modified spec"), "{stderr}");
}

#[test]
fn fixture_module_generator_allows_suffix_preserving_move_and_rejects_main_change() {
  let multi_qnt = "// spec-kind: impl\nmodule helper {\n  val k = 1\n}\nmodule core {\n  val x = 1\n}\n";

  let repo = tempdir().unwrap();
  let root = repo.path();
  write_file(
    root,
    "scripts/quint_fixtures/core.py",
    "FIXTURE = Fixture(\n    spec=\"crates/demo/specs/core.qnt\",\n)\n",
  );
  write_file(root, "scripts/quint_fixtures/__init__.py", "# package init\n");
  write_file(root, "crates/demo/specs/core.qnt", multi_qnt);
  write_file(root, "crates/demo/tests/core_traces.json", "{\"states\":[1]}\n");
  write_file(
    root,
    "mbt-replays/core.json",
    &fixture_entry(
      "crates/demo/specs/core.qnt",
      "replays_core",
      "crates/demo/tests/core_traces.json",
      "scripts/quint_fixtures/core.py",
    )
    .to_string(),
  );
  write_file(root, "mbt-replays/frozen-fixtures.lock", "mbt-replays/core.json\n");
  write_file(root, "docs/verification/mbt-fixture-exceptions.md", EMPTY_INVENTORY);
  git(root, &["init", "-q", "-b", "main"]);
  git(root, &["add", "-A"]);
  git(root, &["commit", "-qm", "base"]);
  git(root, &["switch", "-qc", "topic"]);

  // 1. Suffix-preserving rename (`core.qnt` -> `core_impl.qnt`) with a
  //    `scripts/quint_fixtures/*.py` generator preserves effective main `core` -> allowed.
  fs::remove_file(root.join("crates/demo/specs/core.qnt")).unwrap();
  write_file(root, "crates/demo/specs/impl/core_impl.qnt", multi_qnt);
  write_file(
    root,
    "scripts/quint_fixtures/core.py",
    "FIXTURE = Fixture(\n    spec=\"crates/demo/specs/impl/core_impl.qnt\",\n)\n",
  );
  write_file(
    root,
    "mbt-replays/core.json",
    &fixture_entry(
      "crates/demo/specs/impl/core_impl.qnt",
      "replays_core",
      "crates/demo/tests/core_traces.json",
      "scripts/quint_fixtures/core.py",
    )
    .to_string(),
  );
  let out = run_policy(root, &["--base", "main"]);
  assert!(
    out.status.success(),
    "scripts/quint_fixtures/*.py suffix-preserving move should pass:\n{}",
    String::from_utf8_lossy(&out.stderr)
  );

  // 2. Negative control: renaming `core.qnt` -> `helper_impl.qnt` changes effective main from
  //    `core` to `helper` -> rejected.
  fs::remove_file(root.join("crates/demo/specs/impl/core_impl.qnt")).unwrap();
  write_file(root, "crates/demo/specs/impl/helper_impl.qnt", multi_qnt);
  write_file(
    root,
    "scripts/quint_fixtures/core.py",
    "FIXTURE = Fixture(\n    spec=\"crates/demo/specs/impl/helper_impl.qnt\",\n)\n",
  );
  write_file(
    root,
    "mbt-replays/core.json",
    &fixture_entry(
      "crates/demo/specs/impl/helper_impl.qnt",
      "replays_core",
      "crates/demo/tests/core_traces.json",
      "scripts/quint_fixtures/core.py",
    )
    .to_string(),
  );
  let changed_main = run_policy(root, &["--base", "main"]);
  let changed_err = String::from_utf8_lossy(&changed_main.stderr);
  assert_eq!(changed_main.status.code(), Some(1), "effective main change must be rejected:\n{changed_err}");
  assert!(changed_err.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/core.json: modified spec"), "{changed_err}");

  // 3. Negative control: `scripts/quint_fixtures/__init__.py` is not an individual fixture module
  //    -> suffix-preserving move must be rejected.
  let init_repo = tempdir().unwrap();
  let init_root = init_repo.path();
  write_file(init_root, "scripts/quint_fixtures/__init__.py", "# package init\n");
  write_file(init_root, "crates/demo/specs/core.qnt", multi_qnt);
  write_file(init_root, "crates/demo/tests/core_traces.json", "{\"states\":[1]}\n");
  write_file(
    init_root,
    "mbt-replays/core.json",
    &fixture_entry(
      "crates/demo/specs/core.qnt",
      "replays_core",
      "crates/demo/tests/core_traces.json",
      "scripts/quint_fixtures/__init__.py",
    )
    .to_string(),
  );
  write_file(init_root, "mbt-replays/frozen-fixtures.lock", "mbt-replays/core.json\n");
  write_file(init_root, "docs/verification/mbt-fixture-exceptions.md", EMPTY_INVENTORY);
  git(init_root, &["init", "-q", "-b", "main"]);
  git(init_root, &["add", "-A"]);
  git(init_root, &["commit", "-qm", "base"]);
  git(init_root, &["switch", "-qc", "topic"]);

  fs::remove_file(init_root.join("crates/demo/specs/core.qnt")).unwrap();
  write_file(init_root, "crates/demo/specs/impl/core_impl.qnt", multi_qnt);
  write_file(
    init_root,
    "mbt-replays/core.json",
    &fixture_entry(
      "crates/demo/specs/impl/core_impl.qnt",
      "replays_core",
      "crates/demo/tests/core_traces.json",
      "scripts/quint_fixtures/__init__.py",
    )
    .to_string(),
  );
  let init_out = run_policy(init_root, &["--base", "main"]);
  let init_err = String::from_utf8_lossy(&init_out.stderr);
  assert_eq!(init_out.status.code(), Some(1), "__init__.py must not get suffix-stripping exemption:\n{init_err}");
  assert!(init_err.contains("[FROZEN_REGISTRATION_TOUCHED] mbt-replays/core.json: modified spec"), "{init_err}");
}

#[test]
fn real_repository_passes_mbt_replay_policy() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let out = xtask_cli().arg("mbt-replay-policy").arg(&repo).output().unwrap();
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}
