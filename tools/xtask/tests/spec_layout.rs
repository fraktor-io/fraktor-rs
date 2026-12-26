// SPDX-License-Identifier: Apache-2.0
//! Integration tests for `xtask spec-kind` owning-crate `specs/{interface,boundary,impl}/` layout,
//! filename convention, and ratchet lockfile (`docs/verification/spec-layout.lock`) (#2782).

use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{id, Command, Output},
  sync::atomic::{AtomicU64, Ordering},
};

use workflow_verify::xtask_cli;

static TREES: AtomicU64 = AtomicU64::new(0);

fn write(root: &Path, path: &str, body: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, body).unwrap();
}

fn git(root: &Path, args: &[&str]) {
  let output = Command::new("git")
    .current_dir(root)
    .env("GIT_CONFIG_GLOBAL", "/dev/null")
    .env("GIT_CONFIG_NOSYSTEM", "1")
    .env_remove("GIT_DIR")
    .env_remove("GIT_WORK_TREE")
    .env_remove("GIT_INDEX_FILE")
    .args(["-c", "user.name=test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"])
    .args(args)
    .output()
    .unwrap();
  assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
}

fn fresh_workspace() -> PathBuf {
  let root = env::temp_dir().join(format!("spec-layout-{}-{}", id(), TREES.fetch_add(1, Ordering::Relaxed)));
  fs::create_dir_all(&root).unwrap();
  let pkg = |name: &str| format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
  for (name, dir) in [("fraktor-actor", "crates/actor/bundle"), ("fraktor-actor-kernel", "crates/actor/kernel")] {
    write(&root, &format!("{dir}/Cargo.toml"), &pkg(name));
    write(&root, &format!("{dir}/src/lib.rs"), "");
  }
  write(
    &root,
    "Cargo.toml",
    "[workspace]\nmembers = [\"crates/actor/bundle\", \"crates/actor/kernel\"]\nresolver = \"2\"\n",
  );
  for directory in ["mbt-replays", "quint-verify", "docs/pekko-differences"] {
    fs::create_dir_all(root.join(directory)).unwrap();
  }
  git(&root, &["init", "-q", "-b", "main"]);
  root
}

fn run_spec_kind(root: &Path, extra_args: &[&str], ci: bool) -> Output {
  let mut cmd = xtask_cli();
  cmd.arg("spec-kind").arg(root).args(extra_args);
  for name in ["GITHUB_ACTIONS", "GITHUB_EVENT_NAME", "MBT_BASE_SHA"] {
    cmd.env_remove(name);
  }
  if ci {
    cmd.env("GITHUB_ACTIONS", "true");
  }
  cmd.output().unwrap()
}

const CONFORMING_INTERFACE: &str = "\
// spec-kind: interface
// Pekko v2.0.0 ActorSystem.scala:10
module actor_system_rules {
  pure def contractHolds(n: int): bool = n >= 0
}
module actor_system_contract {
  import actor_system_rules.*
  var x: int
  action init = x' = 0
  action step = x' = x
  val invariant = contractHolds(x)
}
";

const CONFORMING_BOUNDARY: &str = "\
// spec-kind: boundary
// Pekko v2.0.0 Mailbox.scala:10
module mailbox_rules {
  type Contract = int
  pure def contractHolds(c: Contract): bool = c >= 0
}
";

const CONFORMING_IMPL: &str = "\
// spec-kind: impl
// Pekko v2.0.0 Mailbox.scala:20
module scheduler_impl {
  import mailbox_rules as contract from \"../boundary/mailbox_boundary\"
  var seen: contract::Contract
  var x: int
  action init = all { seen' = 0, x' = 0 }
  action step = all { seen' = seen, x' = x }
  invariant contractKept = contract::contractHolds(seen)
  val invariant = contractKept and x >= 0
}
";

#[test]
fn conforming_specs_pass_layout_check_cleanly() {
  let root = fresh_workspace();
  write(&root, "crates/actor/bundle/src/adaptor.rs", "pub mod tracing_logger;\n");
  write(&root, "crates/actor/bundle/src/adaptor/tracing_logger.rs", "");
  write(&root, "crates/actor/bundle/specs/interface/tracing_logger_marker_contract.qnt", CONFORMING_INTERFACE);
  write(&root, "crates/actor/kernel/specs/interface/actor_system_contract.qnt", CONFORMING_INTERFACE);
  write(&root, "crates/actor/kernel/specs/boundary/mailbox_boundary.qnt", CONFORMING_BOUNDARY);
  write(&root, "crates/actor/kernel/specs/impl/scheduler_impl.qnt", CONFORMING_IMPL);
  write(
    &root,
    "quint-verify/scheduler_impl.json",
    r#"{"spec": "crates/actor/kernel/specs/impl/scheduler_impl.qnt", "main": "scheduler_impl", "invariant": "invariant"}"#,
  );
  let out = run_spec_kind(&root, &["--check-layout"], false);
  fs::remove_dir_all(&root).unwrap();
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(0), "stderr:\n{stderr}");
  assert!(stderr.is_empty(), "expected no warnings or errors, got:\n{stderr}");
}

/// `_rules.qnt` is a name for a `boundary` spec, and for no other kind (#3000).
#[test]
fn a_file_of_rules_lies_well_under_boundary_alone() {
  let root = fresh_workspace();
  let model = CONFORMING_IMPL.replace("../boundary/mailbox_boundary", "../boundary/mailbox_rules");
  write(&root, "crates/actor/kernel/specs/boundary/mailbox_rules.qnt", CONFORMING_BOUNDARY);
  write(&root, "crates/actor/kernel/specs/impl/scheduler_impl.qnt", &model);
  write(
    &root,
    "quint-verify/scheduler_impl.json",
    r#"{"spec": "crates/actor/kernel/specs/impl/scheduler_impl.qnt", "main": "scheduler_impl", "invariant": "invariant"}"#,
  );
  let good = run_spec_kind(&root, &["--check-layout"], false);
  let api = "crates/actor/kernel/specs/interface/actor_system_rules.qnt";
  write(&root, api, CONFORMING_INTERFACE);
  let bad = run_spec_kind(&root, &["--check-layout"], false);
  fs::remove_dir_all(&root).unwrap();
  let stderr = String::from_utf8_lossy(&good.stderr);
  assert_eq!(good.status.code(), Some(0), "stderr:\n{stderr}");
  let stderr = String::from_utf8_lossy(&bad.stderr);
  assert_eq!(bad.status.code(), Some(1), "stderr:\n{stderr}");
  assert!(stderr.contains(&format!("[SPEC_LAYOUT_FILENAME] {api}:")), "stderr:\n{stderr}");
}

#[test]
fn rejects_wrong_subdir_filename_and_owning_crate() {
  let root = fresh_workspace();
  // 1. Flat interface spec with wrong filename.
  write(&root, "crates/actor/bundle/specs/flat_api.qnt", CONFORMING_INTERFACE);
  // 2. Impl spec placed in bundle while kernel exists.
  write(&root, "crates/actor/bundle/specs/impl/internal_impl.qnt", CONFORMING_IMPL);
  // 3. Boundary spec in bundle whose positive replay targets fraktor-actor-kernel.
  write(&root, "crates/actor/bundle/specs/boundary/kernel_port_boundary.qnt", CONFORMING_BOUNDARY);
  write(&root, "crates/actor/kernel/tests/port_mbt.rs", "");
  write(
    &root,
    "mbt-replays/port.json",
    r#"{"spec": "crates/actor/bundle/specs/boundary/kernel_port_boundary.qnt", "source": "crates/actor/kernel/tests/port_mbt.rs", "target_crate": "fraktor-actor-kernel", "role": "positive"}"#,
  );

  let out = run_spec_kind(&root, &["--check-layout"], false);
  fs::remove_dir_all(&root).unwrap();
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1));
  assert!(stderr.contains("[SPEC_LAYOUT_SUBDIR] crates/actor/bundle/specs/flat_api.qnt:"), "{stderr}");
  assert!(stderr.contains("[SPEC_LAYOUT_FILENAME] crates/actor/bundle/specs/flat_api.qnt:"), "{stderr}");
  assert!(stderr.contains("[SPEC_OWNING_CRATE] crates/actor/bundle/specs/impl/internal_impl.qnt:"), "{stderr}");
  assert!(
    stderr.contains("[SPEC_OWNING_CRATE] crates/actor/bundle/specs/boundary/kernel_port_boundary.qnt:"),
    "{stderr}"
  );
}

#[test]
fn ratchet_warns_on_untouched_grandfathered_and_fails_on_touched_or_grown_or_unused() {
  let root = fresh_workspace();
  write(&root, "crates/actor/bundle/specs/legacy.qnt", CONFORMING_INTERFACE);
  write(&root, "docs/verification/spec-layout.lock", "crates/actor/bundle/specs/legacy.qnt\n");
  git(&root, &["add", "-A"]);
  git(&root, &["commit", "-qm", "base"]);
  git(&root, &["checkout", "-q", "-b", "feature"]);

  // 1. Untouched grandfathered spec -> exit 0 with per-file stderr warning + single summary
  //    ::warning in CI.
  let out = run_spec_kind(&root, &[], true);
  let stdout = String::from_utf8_lossy(&out.stdout);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(0), "stderr:\n{stderr}");
  assert!(stderr.contains("warning[spec-layout]: crates/actor/bundle/specs/legacy.qnt:"), "{stderr}");
  assert!(
    stderr
      .contains("warning[spec-layout]: grandfathered non-conforming specs: 1, see docs/verification/spec-layout.lock"),
    "{stderr}"
  );
  let gha_layout_warnings: Vec<&str> =
    stdout.lines().filter(|line| line.starts_with("::warning title=spec-layout::")).collect();
  assert_eq!(
    gha_layout_warnings,
    vec!["::warning title=spec-layout::grandfathered non-conforming specs: 1, see docs/verification/spec-layout.lock"],
    "expected a single summary ::warning annotation, got:\n{stdout}"
  );

  // 2. Touching the grandfathered spec without migrating -> SPEC_LAYOUT_TOUCHED error.
  write(&root, "crates/actor/bundle/specs/legacy.qnt", &CONFORMING_INTERFACE.replace("x' = 0", "x' = 1"));
  let touched = run_spec_kind(&root, &[], false);
  let touched_err = String::from_utf8_lossy(&touched.stderr);
  assert_eq!(touched.status.code(), Some(1));
  assert!(touched_err.contains("[SPEC_LAYOUT_TOUCHED] crates/actor/bundle/specs/legacy.qnt:"), "{touched_err}");

  // 3. Adding a new non-conforming spec and adding it to the lockfile -> LAYOUT_ROW_ADDED error.
  write(&root, "crates/actor/bundle/specs/legacy.qnt", CONFORMING_INTERFACE);
  write(&root, "crates/actor/bundle/specs/added.qnt", CONFORMING_INTERFACE);
  write(
    &root,
    "docs/verification/spec-layout.lock",
    "crates/actor/bundle/specs/added.qnt\ncrates/actor/bundle/specs/legacy.qnt\n",
  );
  let added = run_spec_kind(&root, &[], false);
  let added_err = String::from_utf8_lossy(&added.stderr);
  assert_eq!(added.status.code(), Some(1));
  assert!(added_err.contains("[LAYOUT_ROW_ADDED] crates/actor/bundle/specs/added.qnt:"), "{added_err}");

  // 4. Migrating legacy.qnt without removing its lock row -> LAYOUT_ROW_UNUSED error.
  fs::remove_file(root.join("crates/actor/bundle/specs/added.qnt")).unwrap();
  fs::remove_file(root.join("crates/actor/bundle/specs/legacy.qnt")).unwrap();
  write(&root, "crates/actor/kernel/specs/interface/legacy_contract.qnt", CONFORMING_INTERFACE);
  write(&root, "docs/verification/spec-layout.lock", "crates/actor/bundle/specs/legacy.qnt\n");
  let unused = run_spec_kind(&root, &[], false);
  let unused_err = String::from_utf8_lossy(&unused.stderr);
  assert_eq!(unused.status.code(), Some(1));
  assert!(unused_err.contains("[LAYOUT_ROW_UNUSED] crates/actor/bundle/specs/legacy.qnt:"), "{unused_err}");

  // 5. Emptying the lockfile after migration -> exit 0 with empty-spec-layout-lock warning.
  write(&root, "docs/verification/spec-layout.lock", "# empty\n");
  let empty = run_spec_kind(&root, &[], false);
  let empty_err = String::from_utf8_lossy(&empty.stderr);
  assert_eq!(empty.status.code(), Some(0), "{empty_err}");
  assert!(empty_err.contains("warning[empty-spec-layout-lock]:"), "{empty_err}");

  // 6. Deleting the lockfile while base still has it -> LAYOUT_LOCK_GONE error.
  fs::remove_file(root.join("docs/verification/spec-layout.lock")).unwrap();
  let gone = run_spec_kind(&root, &[], false);
  let gone_err = String::from_utf8_lossy(&gone.stderr);
  assert_eq!(gone.status.code(), Some(1));
  assert!(gone_err.contains("[LAYOUT_LOCK_GONE] docs/verification/spec-layout.lock:"), "{gone_err}");

  fs::remove_dir_all(&root).unwrap();
}

#[test]
fn kernel_impl_with_sibling_bundle_replay_has_no_catch22_and_import_only_edit_does_not_touch() {
  let root = fresh_workspace();
  // Kernel `impl` spec driven by a positive replay targeting sibling bundle `fraktor-actor`.
  write(&root, "crates/actor/kernel/specs/boundary/mailbox_boundary.qnt", CONFORMING_BOUNDARY);
  write(&root, "crates/actor/kernel/specs/impl/scheduler_impl.qnt", CONFORMING_IMPL);
  write(
    &root,
    "quint-verify/scheduler_impl.json",
    r#"{"spec": "crates/actor/kernel/specs/impl/scheduler_impl.qnt", "main": "scheduler_impl", "invariant": "invariant"}"#,
  );
  write(&root, "crates/actor/bundle/tests/scheduler_mbt.rs", "");
  write(
    &root,
    "mbt-replays/scheduler.json",
    r#"{"spec": "crates/actor/kernel/specs/impl/scheduler_impl.qnt", "source": "crates/actor/bundle/tests/scheduler_mbt.rs", "target_crate": "fraktor-actor", "role": "positive"}"#,
  );

  // Grandfathered importer in bundle that only updates its `import` path when a dependency moves
  // with identical content.
  write(&root, "crates/actor/kernel/specs/old_mailbox.qnt", CONFORMING_BOUNDARY);
  let grandfathered_base = "\
// spec-kind: interface
// Pekko v2.0.0 ActorSystem.scala:10
module importer_rules {
  import mailbox_rules.* from \"../../kernel/specs/old_mailbox\"
  pure def contractHolds(n: int): bool = n >= 0
}
";
  write(&root, "crates/actor/bundle/specs/grandfathered_importer.qnt", grandfathered_base);
  write(
    &root,
    "docs/verification/spec-layout.lock",
    "crates/actor/bundle/specs/grandfathered_importer.qnt\ncrates/actor/kernel/specs/old_mailbox.qnt\n",
  );
  git(&root, &["add", "-A"]);
  git(&root, &["commit", "-qm", "base"]);
  git(&root, &["checkout", "-q", "-b", "migrate-other"]);

  // Move old_mailbox.qnt -> boundary/mailbox_boundary.qnt (already present with identical content)
  // and update only the `import` path and a comment in `grandfathered_importer.qnt`.
  fs::remove_file(root.join("crates/actor/kernel/specs/old_mailbox.qnt")).unwrap();
  write(&root, "docs/verification/spec-layout.lock", "crates/actor/bundle/specs/grandfathered_importer.qnt\n");
  let grandfathered_updated = "\
// spec-kind: interface
// Pekko v2.0.0 ActorSystem.scala:10
// updated import path after dependency move
module importer_rules {
  import mailbox_rules.* from \"../../kernel/specs/boundary/mailbox_boundary\"
  pure def contractHolds(n: int): bool = n >= 0
}
";
  write(&root, "crates/actor/bundle/specs/grandfathered_importer.qnt", grandfathered_updated);

  let out = run_spec_kind(&root, &[], false);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(0), "expected no Catch-22 and no SPEC_LAYOUT_TOUCHED:\n{stderr}");
  assert!(!stderr.contains("scheduler_impl.qnt"), "{stderr}");
  assert!(!stderr.contains("[SPEC_OWNING_CRATE]"), "{stderr}");
  assert!(!stderr.contains("SPEC_LAYOUT_TOUCHED"), "{stderr}");
  assert!(stderr.contains("warning[spec-layout]: crates/actor/bundle/specs/grandfathered_importer.qnt:"), "{stderr}");

  // Redirecting the import to a different file exporting the same module name with different
  // content MUST trigger SPEC_LAYOUT_TOUCHED (#2851).
  let different_boundary = "\
// spec-kind: boundary
// Pekko v2.0.0 Mailbox.scala:10
module mailbox_rules {
  type Contract = int
  pure def contractHolds(c: Contract): bool = c >= 100
}
";
  write(&root, "crates/actor/kernel/specs/boundary/other_mailbox_boundary.qnt", different_boundary);
  let redirected_import = "\
// spec-kind: interface
// Pekko v2.0.0 ActorSystem.scala:10
module importer_rules {
  import mailbox_rules.* from \"../../kernel/specs/boundary/other_mailbox_boundary\"
  pure def contractHolds(n: int): bool = n >= 0
}
";
  write(&root, "crates/actor/bundle/specs/grandfathered_importer.qnt", redirected_import);
  let redirected = run_spec_kind(&root, &[], false);
  let redirected_err = String::from_utf8_lossy(&redirected.stderr);
  assert_eq!(
    redirected.status.code(),
    Some(1),
    "redirecting import to different target content must fail SPEC_LAYOUT_TOUCHED:\n{redirected_err}"
  );
  assert!(
    redirected_err.contains("[SPEC_LAYOUT_TOUCHED] crates/actor/bundle/specs/grandfathered_importer.qnt:"),
    "{redirected_err}"
  );

  // Changing the imported module name, alias, or parameter MUST trigger SPEC_LAYOUT_TOUCHED.
  let semantic_import_edit = "\
// spec-kind: interface
// Pekko v2.0.0 ActorSystem.scala:10
module importer_rules {
  import other_rules as alias_mod from \"../../kernel/specs/boundary/mailbox_boundary\"
  pure def contractHolds(n: int): bool = n >= 0
}
";
  write(&root, "crates/actor/bundle/specs/grandfathered_importer.qnt", semantic_import_edit);
  let touched = run_spec_kind(&root, &[], false);
  fs::remove_dir_all(&root).unwrap();
  let touched_err = String::from_utf8_lossy(&touched.stderr);
  assert_eq!(touched.status.code(), Some(1), "semantic import edit must fail SPEC_LAYOUT_TOUCHED:\n{touched_err}");
  assert!(
    touched_err.contains("[SPEC_LAYOUT_TOUCHED] crates/actor/bundle/specs/grandfathered_importer.qnt:"),
    "{touched_err}"
  );
}

#[test]
fn bundle_interface_spec_without_bundle_src_module_fails_spec_owning_crate() {
  let root = fresh_workspace();
  write(&root, "crates/actor/bundle/src/adaptor.rs", "pub mod tracing_logger;\n");
  write(&root, "crates/actor/bundle/src/adaptor/tracing_logger.rs", "");
  // Unlocked interface spec whose subject does NOT live in `crates/actor/bundle/src/`.
  write(&root, "crates/actor/bundle/specs/interface/actor_address_contract.qnt", CONFORMING_INTERFACE);
  // Unlocked boundary spec whose subject does NOT live in `crates/actor/bundle/src/`.
  write(&root, "crates/actor/bundle/specs/boundary/classic_pipe_example_boundary.qnt", CONFORMING_BOUNDARY);
  // Unlocked interface spec whose subject DOES live in
  // `crates/actor/bundle/src/adaptor/tracing_logger.rs`.
  write(&root, "crates/actor/bundle/specs/interface/tracing_logger_marker_contract.qnt", CONFORMING_INTERFACE);

  let out = run_spec_kind(&root, &["--check-layout"], false);
  fs::remove_dir_all(&root).unwrap();
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "stderr:\n{stderr}");
  assert!(
    stderr.contains("[SPEC_OWNING_CRATE] crates/actor/bundle/specs/interface/actor_address_contract.qnt:"),
    "{stderr}"
  );
  assert!(
    stderr.contains("[SPEC_OWNING_CRATE] crates/actor/bundle/specs/boundary/classic_pipe_example_boundary.qnt:"),
    "{stderr}"
  );
  assert!(
    !stderr.contains("tracing_logger_marker_contract.qnt"),
    "bundle-owned adaptor spec must pass cleanly, got:\n{stderr}"
  );
}

#[test]
fn bundle_owning_crate_lock_warns_and_rejects_widening() {
  let root = fresh_workspace();
  write(&root, "crates/actor/bundle/specs/interface/actor_address_contract.qnt", CONFORMING_INTERFACE);
  write(
    &root,
    "docs/verification/spec-layout.lock",
    "# spec-layout-epoch: 2\ncrates/actor/bundle/specs/interface/actor_address_contract.qnt\n",
  );
  git(&root, &["add", "-A"]);
  git(&root, &["commit", "-qm", "base"]);
  git(&root, &["checkout", "-q", "-b", "feature"]);

  // 1. Locked pre-existing bundle violation -> exit 0 with per-file stderr warning + single summary
  //    CI annotation.
  let out = run_spec_kind(&root, &["--check-layout"], true);
  let stdout = String::from_utf8_lossy(&out.stdout);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(0), "stderr:\n{stderr}");
  assert!(
    stderr.contains(
      "warning[spec-layout]: crates/actor/bundle/specs/interface/actor_address_contract.qnt: SPEC_OWNING_CRATE"
    ),
    "{stderr}"
  );
  let gha_layout_warnings: Vec<&str> =
    stdout.lines().filter(|line| line.starts_with("::warning title=spec-layout::")).collect();
  assert_eq!(
    gha_layout_warnings,
    vec!["::warning title=spec-layout::grandfathered non-conforming specs: 1, see docs/verification/spec-layout.lock"],
    "{stdout}"
  );

  // 2. Widening the lockfile with a second violation at epoch 2 -> LAYOUT_ROW_ADDED error.
  write(&root, "crates/actor/bundle/specs/interface/another_kernel_contract.qnt", CONFORMING_INTERFACE);
  write(
    &root,
    "docs/verification/spec-layout.lock",
    "# spec-layout-epoch: 2\ncrates/actor/bundle/specs/interface/actor_address_contract.qnt\ncrates/actor/bundle/specs/interface/another_kernel_contract.qnt\n",
  );
  let widened = run_spec_kind(&root, &["--check-layout"], false);
  fs::remove_dir_all(&root).unwrap();
  let widened_err = String::from_utf8_lossy(&widened.stderr);
  assert_eq!(widened.status.code(), Some(1), "stderr:\n{widened_err}");
  assert!(
    widened_err.contains("[LAYOUT_ROW_ADDED] crates/actor/bundle/specs/interface/another_kernel_contract.qnt:"),
    "{widened_err}"
  );
}

#[test]
fn epoch_upgrade_seeds_only_base_specs_and_rejects_downgrade() {
  let root = fresh_workspace();
  write(&root, "crates/actor/bundle/specs/interface/actor_address_contract.qnt", CONFORMING_INTERFACE);
  write(&root, "docs/verification/spec-layout.lock", "# epoch 1 empty lock\n");
  git(&root, &["add", "-A"]);
  git(&root, &["commit", "-qm", "base"]);
  git(&root, &["checkout", "-q", "-b", "upgrade"]);

  // 1. Epoch 1 -> 2 accepts seeding an existing unmodified spec from base.
  write(
    &root,
    "docs/verification/spec-layout.lock",
    "# spec-layout-epoch: 2\ncrates/actor/bundle/specs/interface/actor_address_contract.qnt\n",
  );
  let seeded = run_spec_kind(&root, &["--check-layout"], false);
  let seeded_err = String::from_utf8_lossy(&seeded.stderr);
  assert_eq!(seeded.status.code(), Some(0), "stderr:\n{seeded_err}");
  assert!(
    seeded_err.contains(
      "warning[spec-layout]: crates/actor/bundle/specs/interface/actor_address_contract.qnt: SPEC_OWNING_CRATE"
    ),
    "{seeded_err}"
  );

  // 2. Epoch 1 -> 2 rejects seeding a brand-new spec not present in base.
  write(&root, "crates/actor/bundle/specs/interface/brand_new_contract.qnt", CONFORMING_INTERFACE);
  write(
    &root,
    "docs/verification/spec-layout.lock",
    "# spec-layout-epoch: 2\ncrates/actor/bundle/specs/interface/actor_address_contract.qnt\ncrates/actor/bundle/specs/interface/brand_new_contract.qnt\n",
  );
  let new_spec = run_spec_kind(&root, &["--check-layout"], false);
  let new_spec_err = String::from_utf8_lossy(&new_spec.stderr);
  assert_eq!(new_spec.status.code(), Some(1), "stderr:\n{new_spec_err}");
  assert!(
    new_spec_err.contains("[LAYOUT_ROW_ADDED] crates/actor/bundle/specs/interface/brand_new_contract.qnt:"),
    "{new_spec_err}"
  );

  // 3. Once `main` is at epoch 2, dropping `# spec-layout-epoch: 2` fails with
  //    LAYOUT_EPOCH_DOWNGRADE.
  fs::remove_file(root.join("crates/actor/bundle/specs/interface/brand_new_contract.qnt")).unwrap();
  git(&root, &["checkout", "-q", "-f", "main"]);
  write(
    &root,
    "docs/verification/spec-layout.lock",
    "# spec-layout-epoch: 2\ncrates/actor/bundle/specs/interface/actor_address_contract.qnt\n",
  );
  git(&root, &["add", "-A"]);
  git(&root, &["commit", "-qm", "epoch 2"]);
  git(&root, &["checkout", "-q", "-b", "downgrade"]);
  write(
    &root,
    "docs/verification/spec-layout.lock",
    "crates/actor/bundle/specs/interface/actor_address_contract.qnt\n",
  );
  let downgraded = run_spec_kind(&root, &["--check-layout"], false);
  fs::remove_dir_all(&root).unwrap();
  let downgraded_err = String::from_utf8_lossy(&downgraded.stderr);
  assert_eq!(downgraded.status.code(), Some(1), "stderr:\n{downgraded_err}");
  assert!(downgraded_err.contains("[LAYOUT_EPOCH_DOWNGRADE] docs/verification/spec-layout.lock:"), "{downgraded_err}");
}

#[test]
fn epoch_upgrade_rejects_seeding_spec_matched_by_base_bundle_module() {
  let root = fresh_workspace();
  write(&root, "crates/actor/bundle/src/adaptor.rs", "pub mod tracing_logger;\n");
  write(&root, "crates/actor/bundle/src/adaptor/tracing_logger.rs", "");
  write(&root, "crates/actor/bundle/specs/interface/tracing_logger_marker_contract.qnt", CONFORMING_INTERFACE);
  write(&root, "docs/verification/spec-layout.lock", "# epoch 1 empty lock\n");
  git(&root, &["add", "-A"]);
  git(&root, &["commit", "-qm", "base"]);
  git(&root, &["checkout", "-q", "-b", "rename-module"]);

  // Rename the bundle implementation module while leaving the spec unchanged, then attempt to seed
  // the newly introduced violation into the epoch-2 lockfile.
  fs::remove_file(root.join("crates/actor/bundle/src/adaptor/tracing_logger.rs")).unwrap();
  write(&root, "crates/actor/bundle/src/adaptor.rs", "pub mod renamed_logger;\n");
  write(&root, "crates/actor/bundle/src/adaptor/renamed_logger.rs", "");
  write(
    &root,
    "docs/verification/spec-layout.lock",
    "# spec-layout-epoch: 2\ncrates/actor/bundle/specs/interface/tracing_logger_marker_contract.qnt\n",
  );
  let out = run_spec_kind(&root, &["--check-layout"], false);
  fs::remove_dir_all(&root).unwrap();
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "stderr:\n{stderr}");
  assert!(
    stderr.contains("[LAYOUT_ROW_ADDED] crates/actor/bundle/specs/interface/tracing_logger_marker_contract.qnt:"),
    "{stderr}"
  );
}

#[test]
fn rejects_duplicate_and_unsorted_lock_rows_and_reports_deep_nesting_dir() {
  let root = fresh_workspace();
  write(&root, "crates/actor/kernel/specs/interface/nested/deep_contract.qnt", CONFORMING_INTERFACE);
  write(&root, "crates/actor/bundle/specs/a_legacy.qnt", CONFORMING_INTERFACE);
  write(&root, "crates/actor/bundle/specs/b_legacy.qnt", CONFORMING_INTERFACE);
  write(
    &root,
    "docs/verification/spec-layout.lock",
    "# spec-layout-epoch: 2\ncrates/actor/bundle/specs/b_legacy.qnt\ncrates/actor/bundle/specs/a_legacy.qnt\ncrates/actor/bundle/specs/a_legacy.qnt\n",
  );
  let out = run_spec_kind(&root, &["--check-layout"], false);
  fs::remove_dir_all(&root).unwrap();
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "stderr:\n{stderr}");
  assert!(
    stderr.contains("`// spec-kind: interface` spec is under `specs/interface/nested`, expected `specs/interface/`"),
    "expected actual nested subdir instead of (flat):\n{stderr}"
  );
  assert!(stderr.contains("[LAYOUT_LOCK_INVALID] docs/verification/spec-layout.lock:3: unsorted row"), "{stderr}");
  assert!(stderr.contains("[LAYOUT_LOCK_INVALID] docs/verification/spec-layout.lock:4: duplicate row"), "{stderr}");
}

#[test]
fn comment_edited_grandfathered_spec_detects_transitive_and_outside_crates_dependency_edits() {
  let root = fresh_workspace();
  let leaf_base = "\
// spec-kind: interface
// Pekko v2.0.0 Mailbox.scala:10
module leaf_rules {
  pure def limit(): int = 1
}
";
  let mid_base = "\
// spec-kind: interface
// Pekko v2.0.0 Mailbox.scala:20
module mid_rules {
  import leaf_rules.* from \"./leaf_contract\"
  pure def bound(): int = limit()
}
";
  let ext_base = "\
module ext_rules {
  pure def extLimit(): int = 10
}
";
  let grandfathered_base = "\
// spec-kind: interface
// Pekko v2.0.0 ActorSystem.scala:10
module grand_api {
  import mid_rules.* from \"../../kernel/specs/interface/mid_contract\"
  import ext_rules.* from \"../../../../tools/shared/ext_rules\"
  pure def ok(n: int): bool = n >= bound() and n <= extLimit()
}
";
  write(&root, "crates/actor/kernel/specs/interface/leaf_contract.qnt", leaf_base);
  write(&root, "crates/actor/kernel/specs/interface/mid_contract.qnt", mid_base);
  write(&root, "tools/shared/ext_rules.qnt", ext_base);
  write(&root, "crates/actor/bundle/specs/grand_api.qnt", grandfathered_base);
  write(
    &root,
    "docs/verification/spec-layout.lock",
    "# spec-layout-epoch: 2\ncrates/actor/bundle/specs/grand_api.qnt\n",
  );
  git(&root, &["add", "-A"]);
  git(&root, &["commit", "-qm", "base"]);
  git(&root, &["checkout", "-q", "-b", "dep-edits"]);

  // 1. Comment-only edit on grand_api.qnt with all dependencies unchanged -> remains grandfathered.
  let grandfathered_comment = format!("// comment-only edit\n{grandfathered_base}");
  write(&root, "crates/actor/bundle/specs/grand_api.qnt", &grandfathered_comment);
  let unchanged = run_spec_kind(&root, &["--check-layout"], false);
  let unchanged_err = String::from_utf8_lossy(&unchanged.stderr);
  assert_eq!(unchanged.status.code(), Some(0), "comment-only edit with unchanged deps should pass:\n{unchanged_err}");
  assert!(!unchanged_err.contains("SPEC_LAYOUT_TOUCHED"), "{unchanged_err}");

  // 2. Deeper transitive dependency (`leaf_contract.qnt`) changes while intermediate
  //    `mid_contract.qnt` is untouched -> MUST trigger SPEC_LAYOUT_TOUCHED.
  write(&root, "crates/actor/kernel/specs/interface/leaf_contract.qnt", &leaf_base.replace("= 1", "= 2"));
  let transitive = run_spec_kind(&root, &["--check-layout"], false);
  let transitive_err = String::from_utf8_lossy(&transitive.stderr);
  assert_eq!(
    transitive.status.code(),
    Some(1),
    "transitive dependency edit under unchanged intermediate import must fail:\n{transitive_err}"
  );
  assert!(
    transitive_err.contains("[SPEC_LAYOUT_TOUCHED] crates/actor/bundle/specs/grand_api.qnt:"),
    "{transitive_err}"
  );

  // 3. Restore `leaf_contract.qnt` and modify the dependency outside `crates/`
  //    (`tools/shared/ext_rules.qnt`) -> MUST trigger SPEC_LAYOUT_TOUCHED.
  write(&root, "crates/actor/kernel/specs/interface/leaf_contract.qnt", leaf_base);
  write(&root, "tools/shared/ext_rules.qnt", &ext_base.replace("= 10", "= 20"));
  let external = run_spec_kind(&root, &["--check-layout"], false);
  fs::remove_dir_all(&root).unwrap();
  let external_err = String::from_utf8_lossy(&external.stderr);
  assert_eq!(
    external.status.code(),
    Some(1),
    "dependency edit outside crates/ must fail SPEC_LAYOUT_TOUCHED:\n{external_err}"
  );
  assert!(external_err.contains("[SPEC_LAYOUT_TOUCHED] crates/actor/bundle/specs/grand_api.qnt:"), "{external_err}");
}
