// SPDX-License-Identifier: Apache-2.0
//! End-to-end tests for `tools/lean/scripts/build.sh lint|check|seed-layer1` and `xtask` (#2129).

#![cfg(unix)]

use std::{
  fs,
  os::unix::fs::{symlink, MetadataExt, PermissionsExt},
  path::{Path, PathBuf},
  process::{Command, Output},
};

use tempfile::TempDir;
use workflow_verify::xtask_cli;

/// The committed `build.sh`. It runs its own path again under the lock, so a scratch repository
/// links to it instead of holding a copy.
/// A test must not run a file it has just written: a child that another test forks at that moment
/// still holds it open for writing (`ETXTBSY`, #2337).
const BUILD_SH: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../lean/scripts/build.sh");
/// The committed stand-ins, which keep the files of one test in `$MOCK`.
const STUBS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/lean-lint-stubs");

fn repo_root() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap()
}

fn write_file(path: &Path, text: &str) {
  fs::create_dir_all(path.parent().unwrap()).unwrap();
  fs::write(path, text).unwrap();
}

struct MockRepo {
  _dir:  TempDir,
  root:  PathBuf,
  store: PathBuf,
  lock:  PathBuf,
  log:   PathBuf,
  xtask: PathBuf,
}

/// A sealed store is read-only, so the directory could not be removed.
impl Drop for MockRepo {
  fn drop(&mut self) {
    let _ignored = lean_layer1::set_tree_writable(&self.root, true);
  }
}

impl MockRepo {
  fn new(proof_body: &str) -> Self {
    let dir = TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let real_repo = repo_root();
    for rel in [
      ".github/workflows/lean-verify.yml",
      "tools/lean/lean-toolchain",
      "tools/lean/lake-manifest.json",
      "tools/lean/lakefile.lean",
    ] {
      write_file(&root.join(rel), &fs::read_to_string(real_repo.join(rel)).unwrap());
    }
    fs::create_dir_all(root.join("tools/lean/scripts")).unwrap();
    symlink(BUILD_SH, root.join("tools/lean/scripts/build.sh")).unwrap();

    write_file(
      &root.join("tools/lean/targets/Demo.json"),
      r#"{
  "rust_paths": ["crates/demo/src/lib.rs"],
  "lean_paths": ["tools/lean/Demo.lean", "tools/lean/Demo/*"],
  "axioms_file": "Demo/Axioms.lean",
  "extract": {
    "crate_dir": "crates/demo",
    "start_from": null,
    "rustc_cap_lints": true,
    "cargo_args": ["--lib"],
    "llbc_name": "Demo.llbc",
    "aeneas_flags": ["-split-files"],
    "generated_files": [
      {"generated": "Types.lean", "committed": "tools/lean/Demo/Types.lean"},
      {"generated": "Funs.lean", "committed": "tools/lean/Demo/Funs.lean"}
    ]
  }
}
"#,
    );
    write_file(&root.join("tools/lean/Demo/Types.lean"), "-- SPDX-License-Identifier: Apache-2.0\nimport Aeneas\n");
    write_file(
      &root.join("tools/lean/Demo/Funs.lean"),
      "-- SPDX-License-Identifier: Apache-2.0\nimport Aeneas\nimport Demo.Types\n",
    );
    write_file(&root.join("tools/lean/Demo/Proofs.lean"), proof_body);
    write_file(&root.join("tools/lean/Demo.lean"), "-- SPDX-License-Identifier: Apache-2.0\nimport Demo.Proofs\n");
    write_file(
      &root.join("tools/lean/Demo/Axioms.lean"),
      "-- SPDX-License-Identifier: Apache-2.0\nimport Demo\n#print axioms demo.ok_thm\n",
    );

    let store = root.join("layer1-store");
    fs::create_dir_all(&store).unwrap();
    let lock = root.join("lean.lock");
    let log = root.join("lean-calls.log");
    let xtask = PathBuf::from(xtask_cli().get_program());

    Self { _dir: dir, root, store, lock, log, xtask }
  }

  /// Seals a store whose `lean` records its calls in `log` and prints `axioms` for `Axioms.lean`.
  fn seed_mock_store(&self, axioms: &str) -> (String, String, PathBuf) {
    let staging = self.root.join("staging-layer1");
    write_file(&staging.join("aeneas/backends/lean/.lake/build/lib/lean/Aeneas.olean"), "aeneas");
    write_file(&staging.join("packages/mathlib/.lake/build/lib/lean/Mathlib.olean"), "mathlib");
    write_file(&self.root.join("axioms"), &format!("{axioms}\n"));
    let bin = staging.join("toolchain/bin");
    fs::create_dir_all(&bin).unwrap();
    // The store holds a regular file, as a seeded one does. `cp` writes it, so no child that this
    // process forks can hold it open for writing.
    let copied = Command::new("cp").arg(Path::new(STUBS).join("layer1/lean")).arg(&bin).status().unwrap();
    assert!(copied.success());
    let (key, digest) = lean_layer1::seal(&self.root, &self.store, &staging).unwrap();
    let sealed_dir = self.store.join(&key);
    (key, digest, sealed_dir)
  }

  fn build(&self, args: &[&str]) -> Output {
    Command::new("bash")
      .arg(self.root.join("tools/lean/scripts/build.sh"))
      .args(args)
      .env_remove("GITHUB_ACTIONS")
      .env_remove("FRAKTOR_LEAN_LOCK_HELD")
      .env("MOCK", &self.root)
      .env("FRAKTOR_LEAN_LOCK_FILE", &self.lock)
      .env("FRAKTOR_LEAN_XTASK_BIN", &self.xtask)
      .env("FRAKTOR_LEAN_LAYER1_STORE", &self.store)
      .output()
      .unwrap()
  }
}

const CLEAN_PROOF: &str = "\
-- SPDX-License-Identifier: Apache-2.0
import Demo.Funs

open Aeneas Aeneas.Std Result

theorem ok_thm : True := by
  simp only [WP.spec_ok]
";

#[test]
fn lint_without_layer1_passes_clean_target_and_prints_seeding_hint() {
  let repo = MockRepo::new(CLEAN_PROOF);
  let out = repo.build(&["lint", "Demo"]);
  assert_eq!(out.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&out.stderr));
  let stdout = String::from_utf8_lossy(&out.stdout);
  assert!(stdout.contains("lean static lint: checked"), "stdout: {stdout}");
  assert!(stdout.contains("0 violation(s)"), "stdout: {stdout}");
  assert!(stdout.contains("build.sh seed-layer1"), "missing seeding hint in stdout: {stdout}");
  assert!(repo.lock.is_file(), "build.sh lint must acquire lean.lock");
}

#[test]
fn lint_catches_lean_4_36_traps_with_file_line_and_hints() {
  let bad_proof = "\
/-- module doc before import -/
import Demo.Funs
open Aeneas Aeneas.Std Result
theorem bad : True := by
  simp only [spec_ok]
  rw [if_pos h]
  rw [if_neg h]
";
  let repo = MockRepo::new(bad_proof);
  let out = repo.build(&["lint", "--static-only", "Demo"]);
  assert_eq!(out.status.code(), Some(1));
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert!(stderr.contains("tools/lean/Demo/Proofs.lean:1: [doc-before-import]"), "stderr: {stderr}");
  assert!(stderr.contains("tools/lean/Demo/Proofs.lean:5: [unqualified-spec-ok]"), "stderr: {stderr}");
  assert!(stderr.contains("WP.spec_ok"), "stderr: {stderr}");
  assert!(stderr.contains("tools/lean/Demo/Proofs.lean:6: [deprecated-if-pos-neg]"), "stderr: {stderr}");
  assert!(stderr.contains("ite_eq_left"), "stderr: {stderr}");
  assert!(stderr.contains("tools/lean/Demo/Proofs.lean:7: [deprecated-if-pos-neg]"), "stderr: {stderr}");
  assert!(stderr.contains("ite_eq_right"), "stderr: {stderr}");
}

#[test]
fn lint_rejects_an_omega_above_the_baseline_of_the_repository() {
  let repo = MockRepo::new(&CLEAN_PROOF.replace("simp only [WP.spec_ok]", "omega"));
  let out = repo.build(&["lint", "Demo"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
  assert!(
    stderr.contains("tools/lean/Demo/Proofs.lean:7: [lean-omega] `omega` count 1 exceeds baseline 0"),
    "{stderr}"
  );

  let baseline = r#"{"files": {"tools/lean/Demo/Proofs.lean": 1}}"#;
  write_file(&repo.root.join("scripts/lean-omega-baseline.json"), baseline);
  let allowed = repo.build(&["lint", "Demo"]);
  assert_eq!(allowed.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&allowed.stderr));

  write_file(&repo.root.join("scripts/lean-omega-baseline.json"), "{");
  let malformed = repo.build(&["lint", "Demo"]);
  let stderr = String::from_utf8_lossy(&malformed.stderr);
  assert_eq!(malformed.status.code(), Some(1), "stderr: {stderr}");
  assert!(stderr.contains("error: invalid baseline "), "{stderr}");
  // The other checks still run.
  assert!(String::from_utf8_lossy(&malformed.stdout).contains("build.sh seed-layer1"));
}

#[test]
fn check_fails_closed_when_layer1_store_is_missing_or_tampered() {
  let repo = MockRepo::new(CLEAN_PROOF);
  let out = repo.build(&["check", "Demo"]);
  assert_eq!(out.status.code(), Some(1));
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert!(stderr.contains("reason: missing"), "stderr: {stderr}");
  assert!(stderr.contains("build.sh seed-layer1"), "stderr: {stderr}");

  // Now seed and tamper with the sealed store -> must reject with digest-mismatch.
  let (_, _, sealed_dir) = repo.seed_mock_store("'demo.ok_thm' does not depend on any axioms");
  lean_layer1::set_tree_writable(&sealed_dir, true).unwrap();
  fs::write(sealed_dir.join("packages/mathlib/.lake/build/lib/lean/Mathlib.olean"), "tampered").unwrap();
  let tampered_out = repo.build(&["check", "Demo"]);
  assert_eq!(tampered_out.status.code(), Some(1));
  let tampered_err = String::from_utf8_lossy(&tampered_out.stderr);
  assert!(tampered_err.contains("reason: digest-mismatch"), "stderr: {tampered_err}");
}

#[test]
fn check_compiles_single_target_dag_into_scratch_without_mutating_shared_store() {
  let repo = MockRepo::new(CLEAN_PROOF);
  let (key, digest_before, sealed_dir) =
    repo.seed_mock_store("'demo.ok_thm' depends on axioms: [propext, Classical.choice]");

  let out = repo.build(&["check", "Demo"]);
  assert_eq!(out.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&out.stderr));

  let calls: Vec<String> = fs::read_to_string(&repo.log).unwrap().lines().map(ToOwned::to_owned).collect();
  assert_eq!(calls.len(), 5, "expected Types -> Funs -> Proofs -> Demo -> Axioms, got: {calls:?}");
  assert!(calls[0].contains("Demo/Types.lean") && !calls[0].contains("-DwarningAsError=true"));
  assert!(calls[1].contains("Demo/Funs.lean") && !calls[1].contains("-DwarningAsError=true"));
  assert!(calls[2].contains("Demo/Proofs.lean") && calls[2].contains("-DwarningAsError=true"));
  assert!(calls[3].contains("Demo.lean") && calls[3].contains("-DwarningAsError=true"));
  assert!(calls[4].contains("Demo/Axioms.lean") && !calls[4].contains(" -o "));

  let aeneas_lib = sealed_dir.join("aeneas/backends/lean/.lake/build/lib/lean");
  let mathlib_lib = sealed_dir.join("packages/mathlib/.lake/build/lib/lean");
  for call in &calls {
    assert!(call.contains(&aeneas_lib.display().to_string()), "missing aeneas LEAN_PATH in {call}");
    assert!(call.contains(&mathlib_lib.display().to_string()), "missing mathlib LEAN_PATH in {call}");
  }

  let digest_after = lean_layer1::tree_digest(&sealed_dir, &key).unwrap();
  assert_eq!(digest_before, digest_after, "shared Layer 1 store must never be mutated");
  assert!(!repo.root.join("tools/lean/.lake").exists(), "worktree tools/lean/.lake must not be created");
}

#[test]
fn check_rejects_sorry_ax_in_axioms_output() {
  let repo = MockRepo::new(CLEAN_PROOF);
  repo.seed_mock_store("'demo.ok_thm' depends on axioms: [propext, sorryAx]");
  let out = repo.build(&["check", "Demo"]);
  assert_eq!(out.status.code(), Some(1));
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert!(stderr.contains("sorryAx"), "stderr: {stderr}");
}

#[test]
fn seed_layer1_dry_run_and_idempotent_already_seeded() {
  let repo = MockRepo::new(CLEAN_PROOF);
  let dry = repo.build(&["seed-layer1", "--dry-run"]);
  assert_eq!(dry.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&dry.stderr));
  let dry_out = String::from_utf8_lossy(&dry.stdout);
  assert!(dry_out.contains("lean-seed-layer1 (dry-run)"), "stdout: {dry_out}");
  assert!(dry_out.contains("current status:   missing"), "stdout: {dry_out}");

  repo.seed_mock_store("'demo.ok_thm' does not depend on any axioms");
  let idempotent = repo.build(&["seed-layer1"]);
  assert_eq!(idempotent.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&idempotent.stderr));
  assert!(String::from_utf8_lossy(&idempotent.stdout).contains("already seeded"));
}

fn git(dir: &Path, args: &[&str]) -> Output {
  let identity = ["-c", "user.name=test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"];
  // `git commit` starts maintenance in the background, whose lock file comes and goes in the tree.
  let quiet = ["-c", "maintenance.auto=false"];
  Command::new("git").args(identity).args(quiet).args(args).current_dir(dir).output().unwrap()
}

/// A staging tree whose `mathlib` package is a git repository with an index that is out of date, as
/// it is after a copy.
fn staging_with_git_package(repo: &MockRepo) -> PathBuf {
  let staging = repo.root.join("staging-git");
  write_file(&staging.join("aeneas/backends/lean/Aeneas.lean"), "");
  write_file(&staging.join("toolchain/bin/lake"), "#!/bin/sh\n");
  let package = staging.join("packages/mathlib");
  write_file(&package.join("Mathlib.lean"), "import Mathlib.Init\n");
  for args in [&["init", "-q"][..], &["add", "."], &["commit", "-qm", "init"]] {
    assert!(git(&package, args).status.success(), "git {args:?}");
  }
  let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
  fs::File::options().write(true).open(package.join("Mathlib.lean")).unwrap().set_modified(old).unwrap();
  staging
}

/// Lake runs `git diff` in every package. In a linked checkout that reached the store (#2295).
#[test]
fn a_sealed_store_survives_the_git_diff_that_lake_runs() {
  let repo = MockRepo::new(CLEAN_PROOF);
  let staging = staging_with_git_package(&repo);
  let (key, digest) = lean_layer1::seal(&repo.root, &repo.store, &staging).unwrap();
  let sealed = repo.store.join(&key);
  let package = sealed.join("packages/mathlib");
  for path in [&sealed, &package, &package.join(".git/index"), &sealed.join("DIGEST")] {
    assert_eq!(fs::metadata(path).unwrap().permissions().mode() & 0o222, 0, "{} is writable", path.display());
  }
  // git reads the change time of a file. When it is newer than the index, `git diff` writes the
  // index back wherever it may, as root can.
  let source = fs::metadata(package.join("Mathlib.lean")).unwrap();
  let index = fs::metadata(package.join(".git/index")).unwrap();
  let (changed, refreshed) = ((source.ctime(), source.ctime_nsec()), (index.mtime(), index.mtime_nsec()));
  assert!(changed <= refreshed, "the seal made its own index old: {changed:?} > {refreshed:?}");
  lean_layer1::set_tree_writable(&package.join(".git"), true).unwrap();
  assert!(git(&package, &["diff", "--exit-code", "HEAD"]).status.success());
  assert_eq!(lean_layer1::tree_digest(&sealed, &key).unwrap(), digest, "git diff changed the sealed tree");

  fs::write(package.join(".git/index"), "changed").unwrap();
  let probe = lean_layer1::probe_store(&repo.root, &repo.store);
  assert_eq!(probe.decision, lean_layer1::Decision::DigestMismatch, "the digest covers the index");
}

fn find(dir: &Path, tests: &[&str]) -> usize {
  let out = Command::new("find").arg(dir).args(tests).output().unwrap();
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
  String::from_utf8(out.stdout).unwrap().lines().count()
}

fn writable_entries(dir: &Path) -> usize {
  find(dir, &["!", "-type", "l", "-perm", "-200"])
}

/// The host-side writer cleans up as an ordinary user, so a failed seal must leave a tree that can
/// be deleted. Deleting needs write permission on the directories only.
#[test]
fn a_seal_that_fails_before_the_rename_leaves_a_removable_staging_tree() {
  let repo = MockRepo::new(CLEAN_PROOF);
  let staging = staging_with_git_package(&repo);
  let writable_dirs = || find(&staging, &["-type", "d", "-perm", "-200"]);
  let before = writable_dirs();
  lean_layer1::seal(&repo.root, &repo.root.join("no-such-store"), &staging).unwrap_err();
  assert!(staging.join("DIGEST").is_file() && staging.join("KEY").is_file(), "the seal stops at the rename");
  assert_eq!(writable_dirs(), before, "every directory stays writable");
  fs::remove_dir_all(&staging).unwrap();
}

#[test]
fn a_verified_store_that_is_still_writable_becomes_read_only() {
  let repo = MockRepo::new(CLEAN_PROOF);
  let staging = staging_with_git_package(&repo);
  let (key, digest) = lean_layer1::seal(&repo.root, &repo.store, &staging).unwrap();
  let sealed = repo.store.join(&key);
  assert_eq!(writable_entries(&sealed), 0);

  // A seal that stopped after the rename leaves the whole tree writable, or its root and a part.
  for part in [sealed.clone(), sealed.join("packages")] {
    lean_layer1::set_tree_writable(&part, true).unwrap();
    fs::set_permissions(&sealed, fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(lean_layer1::probe_store(&repo.root, &repo.store).decision, lean_layer1::Decision::Use);
    assert_eq!(writable_entries(&sealed), 0, "after {}", part.display());
    assert_eq!(lean_layer1::tree_digest(&sealed, &key).unwrap(), digest, "only permissions change");
  }

  lean_layer1::set_tree_writable(&sealed, true).unwrap();
  fs::write(sealed.join("packages/mathlib/Mathlib.lean"), "changed").unwrap();
  let writable = writable_entries(&sealed);
  assert_eq!(lean_layer1::probe_store(&repo.root, &repo.store).decision, lean_layer1::Decision::DigestMismatch);
  assert_eq!(writable_entries(&sealed), writable, "a rejected store stays removable");
}

#[test]
fn seal_rejects_a_package_with_local_changes() {
  let repo = MockRepo::new(CLEAN_PROOF);
  let staging = staging_with_git_package(&repo);
  fs::write(staging.join("packages/mathlib/Mathlib.lean"), "changed\n").unwrap();
  let error = lean_layer1::seal(&repo.root, &repo.store, &staging).unwrap_err().to_string();
  assert!(error.contains("packages/mathlib differs from its commit: Mathlib.lean"), "{error}");
  assert_eq!(fs::read_dir(&repo.store).unwrap().count(), 0, "nothing is sealed");
}

#[test]
fn lint_checks_declared_external_lean_paths_outside_target_dir() {
  let repo = MockRepo::new(CLEAN_PROOF);
  write_file(
    &repo.root.join("tools/lean/targets/Demo.json"),
    r#"{
  "rust_paths": ["crates/demo/src/lib.rs"],
  "lean_paths": ["tools/lean/Demo.lean", "tools/lean/Demo/*", "tools/lean/SharedExternal.lean"],
  "axioms_file": "Demo/Axioms.lean"
}
"#,
  );
  write_file(
    &repo.root.join("tools/lean/SharedExternal.lean"),
    "-- SPDX-License-Identifier: Apache-2.0\nimport Aeneas\ntheorem shared_bad : True := by\n  rw [if_pos h]\n",
  );

  let out = repo.build(&["lint", "--static-only", "Demo"]);
  assert_eq!(out.status.code(), Some(1), "stdout: {}", String::from_utf8_lossy(&out.stdout));
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert!(stderr.contains("tools/lean/SharedExternal.lean:4: [deprecated-if-pos-neg]"), "stderr: {stderr}");
}

#[test]
fn seed_layer1_probes_lean_prefix_from_tools_lean_dir() {
  let repo = MockRepo::new(CLEAN_PROOF);
  let caller_dir = TempDir::new().unwrap();
  let path_env = format!("{STUBS}/prefix:{}", std::env::var("PATH").unwrap_or_default());
  let out = Command::new("bash")
    .arg(repo.root.join("tools/lean/scripts/build.sh"))
    .args(["seed-layer1", "--dry-run"])
    .current_dir(caller_dir.path())
    .env_remove("GITHUB_ACTIONS")
    .env_remove("FRAKTOR_LEAN_LOCK_HELD")
    .env("PATH", path_env)
    .env("MOCK", &repo.root)
    .env("FRAKTOR_LEAN_LOCK_FILE", &repo.lock)
    .env("FRAKTOR_LEAN_XTASK_BIN", &repo.xtask)
    .env("FRAKTOR_LEAN_LAYER1_STORE", &repo.store)
    .output()
    .unwrap();
  assert_eq!(out.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&out.stderr));
  let stdout = String::from_utf8_lossy(&out.stdout);
  assert!(stdout.contains("toolchain prefix: /fake/pinned/toolchain"), "stdout: {stdout}");
}

/// Writes `mock-toolchain`, whose `lake` stands in for the Mathlib download and the Aeneas build,
/// and `mock-aeneas` under `root`.
fn write_seed_sources(root: &Path) {
  let fake_toolchain = root.join("mock-toolchain");
  let fake_lake = fake_toolchain.join("bin/lake");
  write_file(
    &fake_lake,
    "#!/bin/sh\n\
     set -eu\n\
     if [ ! -f .aeneas/backends/lean/.lake/build/lib/lean/Aeneas.olean ]; then\n\
       echo \"broken .aeneas symlink from $(pwd -P)\" >&2\n\
       exit 1\n\
     fi\n\
     if [ \"$1\" = \"exe\" ] && [ \"$2\" = \"cache\" ] && [ \"$3\" = \"get\" ]; then\n\
       mkdir -p .lake/packages/mathlib/.lake/build/lib/lean\n\
       printf 'mathlib' > .lake/packages/mathlib/.lake/build/lib/lean/Mathlib.olean\n\
     fi\n\
     exit 0\n",
  );
  fs::set_permissions(&fake_lake, fs::Permissions::from_mode(0o755)).unwrap();
  let fake_lean = fake_toolchain.join("bin/lean");
  write_file(&fake_lean, "#!/bin/sh\nexit 0\n");
  fs::set_permissions(&fake_lean, fs::Permissions::from_mode(0o755)).unwrap();

  let fake_aeneas = root.join("mock-aeneas");
  write_file(&fake_aeneas.join("backends/lean/.lake/build/lib/lean/Aeneas.olean"), "aeneas");
}

#[test]
fn seed_layer1_succeeds_with_relative_store_path() {
  let repo = MockRepo::new(CLEAN_PROOF);
  write_seed_sources(&repo.root);

  let out = Command::new("bash")
    .arg(repo.root.join("tools/lean/scripts/build.sh"))
    .args([
      "seed-layer1",
      "--store",
      "./rel-layer1-store",
      "--toolchain-prefix",
      "./mock-toolchain",
      "--aeneas-dir",
      "./mock-aeneas",
    ])
    .current_dir(&repo.root)
    .env_remove("GITHUB_ACTIONS")
    .env_remove("FRAKTOR_LEAN_LOCK_HELD")
    .env_remove("FRAKTOR_LEAN_LAYER1_STORE")
    .env("FRAKTOR_LEAN_LOCK_FILE", &repo.lock)
    .env("FRAKTOR_LEAN_XTASK_BIN", &repo.xtask)
    .output()
    .unwrap();
  assert_eq!(
    out.status.code(),
    Some(0),
    "stdout: {}\nstderr: {}",
    String::from_utf8_lossy(&out.stdout),
    String::from_utf8_lossy(&out.stderr)
  );
  let seeded_store = repo.root.join("rel-layer1-store");
  let probe = lean_layer1::probe_store(&repo.root, &seeded_store);
  assert_eq!(probe.decision, lean_layer1::Decision::Use, "probe: {probe:?}");
}

/// A store must hold the Aeneas build itself: the digest of a link covers its path only (#2402).
#[test]
fn seed_layer1_copies_the_directory_behind_a_linked_aeneas_dir() {
  const OLEAN: &str = "backends/lean/.lake/build/lib/lean/Aeneas.olean";
  // The second case is the state that a successful `lean-layer1 probe` leaves in a checkout.
  for (link, options) in [("linked-aeneas", &["--aeneas-dir", "./linked-aeneas"][..]), ("tools/lean/.aeneas", &[])] {
    let repo = MockRepo::new(CLEAN_PROOF);
    write_seed_sources(&repo.root);
    let source = repo.root.join("mock-aeneas");
    symlink("Aeneas.olean", source.join(OLEAN).with_file_name("Inner.olean")).unwrap();
    symlink(&source, repo.root.join(link)).unwrap();

    let out = Command::new("bash")
      .arg(repo.root.join("tools/lean/scripts/build.sh"))
      .args(["seed-layer1", "--toolchain-prefix", "./mock-toolchain"])
      .args(options)
      .current_dir(&repo.root)
      .env_remove("GITHUB_ACTIONS")
      .env_remove("FRAKTOR_LEAN_LOCK_HELD")
      .env_remove("AENEAS_DIR")
      .env("FRAKTOR_LEAN_LOCK_FILE", &repo.lock)
      .env("FRAKTOR_LEAN_XTASK_BIN", &repo.xtask)
      .env("FRAKTOR_LEAN_LAYER1_STORE", &repo.store)
      .output()
      .unwrap();
    assert_eq!(out.status.code(), Some(0), "{link}: stderr: {}", String::from_utf8_lossy(&out.stderr));
    let probe = lean_layer1::probe_store(&repo.root, &repo.store);
    assert_eq!(probe.decision, lean_layer1::Decision::Use, "{link}: {probe:?}");

    lean_layer1::set_tree_writable(&probe.dir, true).unwrap();
    fs::write(probe.dir.join("aeneas").join(OLEAN), "changed").unwrap();
    let changed = lean_layer1::probe_store(&repo.root, &repo.store);
    assert_eq!(changed.decision, lean_layer1::Decision::DigestMismatch, "{link}: a change must be detected");
    assert_eq!(fs::read_to_string(source.join(OLEAN)).unwrap(), "aeneas", "{link}: the store is a copy");
    let inner = fs::read_link(probe.dir.join("aeneas").join(OLEAN).with_file_name("Inner.olean")).unwrap();
    assert_eq!(inner, Path::new("Aeneas.olean"), "{link}: links inside the tree stay links");
  }
}

#[test]
fn seal_rejects_a_linked_root_entry_and_names_it() {
  let seal_with_link = |entry: &str| {
    let repo = MockRepo::new(CLEAN_PROOF);
    let staging = staging_with_git_package(&repo);
    let outside = repo.root.join("outside");
    fs::rename(staging.join(entry), &outside).unwrap();
    symlink(&outside, staging.join(entry)).unwrap();
    let result = lean_layer1::seal(&repo.root, &repo.store, &staging);
    let message = match result {
      | Ok(_) => "sealed".to_string(),
      | Err(error) => error.to_string().replace(&staging.display().to_string(), "<staging>"),
    };
    (message, fs::read_dir(&repo.store).unwrap().count())
  };
  let entries = ["aeneas", "packages", "toolchain"];
  let expected = entries.map(|entry| (format!("<staging>/{entry} is a symbolic link, not a real directory"), 0));
  assert_eq!(entries.map(seal_with_link), expected);
}

#[test]
fn lint_hygiene_uses_uv_pyyaml_when_system_python_lacks_yaml() {
  for offline_cached in [true, false] {
    let repo = MockRepo::new(CLEAN_PROOF);
    write_file(&repo.root.join("scripts/check_lean_targets.py"), "# dummy\n");
    let call_log = repo.root.join("python-hygiene.log");

    write_file(&repo.root.join("uv-offline-exit"), if offline_cached { "0" } else { "1" });

    let path_env = format!("{STUBS}/without-yaml:{}", std::env::var("PATH").unwrap_or_default());
    let out = Command::new("bash")
      .arg(repo.root.join("tools/lean/scripts/build.sh"))
      .args(["lint", "--no-layer1", "Demo"])
      .env_remove("GITHUB_ACTIONS")
      .env_remove("FRAKTOR_LEAN_LOCK_HELD")
      .env("PATH", path_env)
      .env("MOCK", &repo.root)
      .env("FRAKTOR_LEAN_LOCK_FILE", &repo.lock)
      .env("FRAKTOR_LEAN_XTASK_BIN", &repo.xtask)
      .env("FRAKTOR_LEAN_LAYER1_STORE", &repo.store)
      .output()
      .unwrap();
    assert_eq!(
      out.status.code(),
      Some(0),
      "offline_cached={offline_cached}\nstdout: {}\nstderr: {}",
      String::from_utf8_lossy(&out.stdout),
      String::from_utf8_lossy(&out.stderr)
    );
    let logged = fs::read_to_string(&call_log).unwrap();
    let expected_prefix =
      if offline_cached { "run --offline --with pyyaml python3 " } else { "run --with pyyaml python3 " };
    assert!(logged.contains(expected_prefix), "offline_cached={offline_cached}, logged: {logged}");
    assert!(logged.contains("scripts/check_lean_targets.py"), "logged: {logged}");
  }
}

#[test]
fn lint_hygiene_uses_system_python_when_yaml_is_available() {
  let repo = MockRepo::new(CLEAN_PROOF);
  write_file(&repo.root.join("scripts/check_lean_targets.py"), "# dummy\n");
  let call_log = repo.root.join("python-direct.log");

  let path_env = format!("{STUBS}/with-yaml:{}", std::env::var("PATH").unwrap_or_default());
  let out = Command::new("bash")
    .arg(repo.root.join("tools/lean/scripts/build.sh"))
    .args(["lint", "--no-layer1", "Demo"])
    .env_remove("GITHUB_ACTIONS")
    .env_remove("FRAKTOR_LEAN_LOCK_HELD")
    .env("PATH", path_env)
    .env("MOCK", &repo.root)
    .env("FRAKTOR_LEAN_LOCK_FILE", &repo.lock)
    .env("FRAKTOR_LEAN_XTASK_BIN", &repo.xtask)
    .env("FRAKTOR_LEAN_LAYER1_STORE", &repo.store)
    .output()
    .unwrap();
  assert_eq!(
    out.status.code(),
    Some(0),
    "stdout: {}\nstderr: {}",
    String::from_utf8_lossy(&out.stdout),
    String::from_utf8_lossy(&out.stderr)
  );
  let logged = fs::read_to_string(&call_log).unwrap();
  assert!(logged.contains("scripts/check_lean_targets.py"), "logged: {logged}");
}

#[test]
fn real_repo_targets_pass_static_lint_via_build_sh() {
  let real = repo_root();
  let tmp = TempDir::new().unwrap();
  let out = Command::new("bash")
    .arg(real.join("tools/lean/scripts/build.sh"))
    .args(["lint", "--no-layer1", "BidiAtopIdentity", "ForwardTrace", "LeanLayer1", "BoundedPushWait"])
    .env_remove("GITHUB_ACTIONS")
    .env_remove("FRAKTOR_LEAN_LOCK_HELD")
    .env("FRAKTOR_LEAN_LOCK_FILE", tmp.path().join("lean.lock"))
    .env("FRAKTOR_LEAN_XTASK_BIN", xtask_cli().get_program())
    .output()
    .unwrap();
  assert_eq!(
    out.status.code(),
    Some(0),
    "stdout: {}\nstderr: {}",
    String::from_utf8_lossy(&out.stdout),
    String::from_utf8_lossy(&out.stderr)
  );
  let stdout = String::from_utf8_lossy(&out.stdout);
  assert!(stdout.contains("0 violation(s)"), "stdout: {stdout}");
}
