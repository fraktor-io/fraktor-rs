// SPDX-License-Identifier: Apache-2.0
//! End-to-end tests for `tools/lean/scripts/build.sh lint|check|seed-layer1` and `xtask` (#2129).

#![cfg(unix)]

use std::{
  fs,
  os::unix::fs::PermissionsExt,
  path::{Path, PathBuf},
  process::{Command, Output},
};

use tempfile::TempDir;
use workflow_verify::xtask_cli;

const BUILD_SH: &str = include_str!("../../lean/scripts/build.sh");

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
    let script = root.join("tools/lean/scripts/build.sh");
    write_file(&script, BUILD_SH);
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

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

  fn seed_mock_store(&self, fake_lean_body: &str) -> (String, String, PathBuf) {
    let staging = self.root.join("staging-layer1");
    write_file(&staging.join("aeneas/backends/lean/.lake/build/lib/lean/Aeneas.olean"), "aeneas");
    write_file(&staging.join("packages/mathlib/.lake/build/lib/lean/Mathlib.olean"), "mathlib");
    let fake_lean = staging.join("toolchain/bin/lean");
    write_file(&fake_lean, fake_lean_body);
    fs::set_permissions(&fake_lean, fs::Permissions::from_mode(0o755)).unwrap();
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
      .env("FRAKTOR_LEAN_LOCK_FILE", &self.lock)
      .env("FRAKTOR_LEAN_XTASK_BIN", &self.xtask)
      .env("FRAKTOR_LEAN_LAYER1_STORE", &self.store)
      .output()
      .unwrap()
  }

  fn recorder_lean(&self, extra_on_axioms: &str) -> String {
    format!(
      "#!/bin/sh\n\
       printf 'LEAN_PATH=%s ARGS=%s\\n' \"$LEAN_PATH\" \"$*\" >> \"{}\"\n\
       case \"$*\" in\n\
         *Axioms.lean*)\n\
           printf '%s\\n' \"{}\"\n\
           ;;\n\
       esac\n\
       exit 0\n",
      self.log.display(),
      extra_on_axioms
    )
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
fn check_fails_closed_when_layer1_store_is_missing_or_tampered() {
  let repo = MockRepo::new(CLEAN_PROOF);
  let out = repo.build(&["check", "Demo"]);
  assert_eq!(out.status.code(), Some(1));
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert!(stderr.contains("reason: missing"), "stderr: {stderr}");
  assert!(stderr.contains("build.sh seed-layer1"), "stderr: {stderr}");

  // Now seed and tamper with the sealed store -> must reject with digest-mismatch.
  let (_, _, sealed_dir) = repo.seed_mock_store(&repo.recorder_lean("'demo.ok_thm' does not depend on any axioms"));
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
    repo.seed_mock_store(&repo.recorder_lean("'demo.ok_thm' depends on axioms: [propext, Classical.choice]"));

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
  repo.seed_mock_store(&repo.recorder_lean("'demo.ok_thm' depends on axioms: [propext, sorryAx]"));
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

  repo.seed_mock_store(&repo.recorder_lean("'demo.ok_thm' does not depend on any axioms"));
  let idempotent = repo.build(&["seed-layer1"]);
  assert_eq!(idempotent.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&idempotent.stderr));
  assert!(String::from_utf8_lossy(&idempotent.stdout).contains("already seeded"));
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
  let fake_bin = repo.root.join("fake-bin");
  let fake_lean = fake_bin.join("lean");
  let expected_lean_dir = repo.root.join("tools/lean");
  write_file(
    &fake_lean,
    &format!(
      "#!/bin/sh\n\
       cwd=\"$(pwd -P)\"\n\
       if [ \"$cwd\" != \"{}\" ]; then\n\
         echo \"unexpected cwd: $cwd\" >&2\n\
         exit 1\n\
       fi\n\
       if [ ! -f lean-toolchain ]; then\n\
         echo \"missing lean-toolchain in $cwd\" >&2\n\
         exit 1\n\
       fi\n\
       echo \"/fake/pinned/toolchain\"\n",
      expected_lean_dir.display()
    ),
  );
  fs::set_permissions(&fake_lean, fs::Permissions::from_mode(0o755)).unwrap();

  let caller_dir = TempDir::new().unwrap();
  let path_env = format!("{}:{}", fake_bin.display(), std::env::var("PATH").unwrap_or_default());
  let out = Command::new("bash")
    .arg(repo.root.join("tools/lean/scripts/build.sh"))
    .args(["seed-layer1", "--dry-run"])
    .current_dir(caller_dir.path())
    .env_remove("GITHUB_ACTIONS")
    .env_remove("FRAKTOR_LEAN_LOCK_HELD")
    .env("PATH", path_env)
    .env("FRAKTOR_LEAN_LOCK_FILE", &repo.lock)
    .env("FRAKTOR_LEAN_XTASK_BIN", &repo.xtask)
    .env("FRAKTOR_LEAN_LAYER1_STORE", &repo.store)
    .output()
    .unwrap();
  assert_eq!(out.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&out.stderr));
  let stdout = String::from_utf8_lossy(&out.stdout);
  assert!(stdout.contains("toolchain prefix: /fake/pinned/toolchain"), "stdout: {stdout}");
}

#[test]
fn seed_layer1_succeeds_with_relative_store_path() {
  let repo = MockRepo::new(CLEAN_PROOF);
  let fake_toolchain = repo.root.join("mock-toolchain");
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

  let fake_aeneas = repo.root.join("mock-aeneas");
  write_file(&fake_aeneas.join("backends/lean/.lake/build/lib/lean/Aeneas.olean"), "aeneas");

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

#[test]
fn lint_hygiene_uses_uv_pyyaml_when_system_python_lacks_yaml() {
  for offline_cached in [true, false] {
    let repo = MockRepo::new(CLEAN_PROOF);
    write_file(&repo.root.join("scripts/check_lean_targets.py"), "# dummy\n");
    let fake_bin = repo.root.join("fake-bin");
    let call_log = repo.root.join("python-hygiene.log");

    let fake_python = fake_bin.join("python3");
    write_file(
      &fake_python,
      "#!/bin/sh\n\
       if [ \"${1:-}\" = \"-c\" ] && [ \"${2:-}\" = \"import yaml\" ]; then\n\
         echo \"ModuleNotFoundError: No module named 'yaml'\" >&2\n\
         exit 1\n\
       fi\n\
       echo \"unexpected bare python3 invocation: $*\" >&2\n\
       exit 1\n",
    );
    fs::set_permissions(&fake_python, fs::Permissions::from_mode(0o755)).unwrap();

    let offline_exit = if offline_cached { 0 } else { 1 };
    let fake_uv = fake_bin.join("uv");
    write_file(
      &fake_uv,
      &format!(
        "#!/bin/sh\n\
         if [ \"${{1:-}}\" = \"--version\" ]; then\n\
           echo \"uv 0.9.0\"\n\
           exit 0\n\
         fi\n\
         if [ \"${{1:-}}\" = \"run\" ] && [ \"${{2:-}}\" = \"--offline\" ] && [ \"${{6:-}}\" = \"-c\" ]; then\n\
           exit {offline_exit}\n\
         fi\n\
         printf '%s\\n' \"$*\" >> \"{}\"\n\
         exit 0\n",
        call_log.display()
      ),
    );
    fs::set_permissions(&fake_uv, fs::Permissions::from_mode(0o755)).unwrap();

    let path_env = format!("{}:{}", fake_bin.display(), std::env::var("PATH").unwrap_or_default());
    let out = Command::new("bash")
      .arg(repo.root.join("tools/lean/scripts/build.sh"))
      .args(["lint", "--no-layer1", "Demo"])
      .env_remove("GITHUB_ACTIONS")
      .env_remove("FRAKTOR_LEAN_LOCK_HELD")
      .env("PATH", path_env)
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
  let fake_bin = repo.root.join("fake-bin");
  let call_log = repo.root.join("python-direct.log");

  let fake_python = fake_bin.join("python3");
  write_file(
    &fake_python,
    &format!(
      "#!/bin/sh\n\
       if [ \"${{1:-}}\" = \"-c\" ] && [ \"${{2:-}}\" = \"import yaml\" ]; then\n\
         exit 0\n\
       fi\n\
       printf '%s\\n' \"$*\" >> \"{}\"\n\
       exit 0\n",
      call_log.display()
    ),
  );
  fs::set_permissions(&fake_python, fs::Permissions::from_mode(0o755)).unwrap();

  let fake_uv = fake_bin.join("uv");
  write_file(&fake_uv, "#!/bin/sh\necho \"uv should not be invoked\" >&2\nexit 99\n");
  fs::set_permissions(&fake_uv, fs::Permissions::from_mode(0o755)).unwrap();

  let path_env = format!("{}:{}", fake_bin.display(), std::env::var("PATH").unwrap_or_default());
  let out = Command::new("bash")
    .arg(repo.root.join("tools/lean/scripts/build.sh"))
    .args(["lint", "--no-layer1", "Demo"])
    .env_remove("GITHUB_ACTIONS")
    .env_remove("FRAKTOR_LEAN_LOCK_HELD")
    .env("PATH", path_env)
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
    .args(["lint", "--no-layer1", "ConfigPath", "ForwardTrace", "LeanLayer1", "BoundedPushWait"])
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
