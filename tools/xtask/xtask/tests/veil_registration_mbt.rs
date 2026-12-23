// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use serde_json::{json, Value};
use tempfile::tempdir;
use veil_domain::{hourly as decide_hourly, main_ref, trigger, verdict, Entry, Run};

// The CI workflow replay package and xtask both run this test.
fn cli() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .unwrap()
  })
}

fn run_cli(root: &Path, mode: &str) -> Output {
  Command::new(cli()).args(["veil", mode]).current_dir(root).output().unwrap()
}

/// Runs `veil hourly` as a workflow step would, and returns its exit and what it wrote to
/// `GITHUB_OUTPUT`.
fn hourly(git_ref: &str, event: &str) -> (Option<i32>, String) {
  let root = tempdir().unwrap();
  let output = root.path().join("github-output");
  let run = Command::new(cli())
    .args(["veil", "hourly"])
    .env("GITHUB_REF", git_ref)
    .env("GITHUB_EVENT_NAME", event)
    .env("GITHUB_OUTPUT", &output)
    .current_dir(root.path())
    .output()
    .unwrap();
  let written = fs::read_to_string(&output).unwrap_or_default();
  (run.status.code(), format!("{written}{}", String::from_utf8_lossy(&run.stderr)))
}

/// A change to the tree the CLI reads, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// The proof file exists on disk but is git-ignored, so it is not part of the tree.
  IgnoredProof,
  /// The proof file sits in a subdirectory of tools/lean-veil/, which Quint would not read as the
  /// folder of its imports.
  NestedProof,
  /// The proved invariant is named `--trust-smt`, which would read as Quint's option.
  OptionLikeInvariant,
  /// The run's ref is `refs/heads/Main`, which GitHub's case-insensitive `==` would take for
  /// `refs/heads/main`.
  CaseFoldedRef,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

fn write(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

fn git(root: &Path, args: &[&str]) {
  let status = Command::new("git").args(args).current_dir(root).status().unwrap();
  assert!(status.success(), "git {args:?}");
}

fn facts(state: &Value) -> Entry {
  let flag = |name: &str| state["current"][name].as_bool().unwrap();
  Entry {
    names:      flag("names"),
    proof:      flag("proof"),
    invariants: flag("invariants"),
    in_dir:     flag("inDir"),
    tracked:    flag("tracked"),
    reserved:   flag("reserved"),
  }
}

/// Builds a tree holding the entry of one trace state and returns the CLI verdict code.
fn observe(entry: Entry, mutant: Mutant, root: &Path) -> String {
  let proof = match (entry.in_dir, mutant) {
    | (true, Mutant::NestedProof) => "tools/lean-veil/nested/Spec.lean",
    | (true, _) => "tools/lean-veil/Spec.lean",
    | (false, _) => "proofs/Spec.lean",
  };
  let mut veil = json!({});
  if entry.proof {
    veil["proof"] = json!(proof);
  }
  if entry.invariants {
    let proved = match (entry.reserved, mutant) {
      | (true, _) => "invariant",
      | (false, Mutant::OptionLikeInvariant) => "--trust-smt",
      | (false, _) => "specInvariant",
    };
    veil["invariants"] = json!([proved]);
  }
  // A crafted name, as an entry could give it, in place of the registered invariant.
  let invariant = if entry.names { "invariant" } else { "--trust-smt" };
  let registration = json!({"spec": "specs/spec.qnt", "main": "spec", "invariant": invariant, "veil": veil});
  git(root, &["init", "-q"]);
  write(root, "quint-verify/spec.json", &registration.to_string());
  if entry.tracked {
    write(root, proof, "-- proof\n");
    if mutant == Mutant::IgnoredProof {
      write(root, ".gitignore", "tools/lean-veil/*.lean\n");
    }
  }
  git(root, &["add", "-A"]);
  let output = run_cli(root, "check");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  let stream = if output.status.success() { &stdout } else { &stderr };
  let code = stream.lines().find_map(|l| l.strip_prefix("quint-verify/spec.json: "));
  code.unwrap_or_else(|| panic!("exit {:?}: {stdout}{stderr}", output.status.code())).to_string()
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/veil_registration.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 12);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let expected = state["result"].as_str().unwrap();
    let domain = verdict(facts(state)).code();
    if domain != expected {
      let (expected, actual) = (expected.to_string(), domain.to_string());
      return Err(Divergence { step, action, field: "domain", expected, actual });
    }
    let root = tempdir().unwrap();
    let actual = observe(facts(state), mutant, root.path());
    if actual != expected {
      return Err(Divergence { step, action, field: "result", expected: expected.to_string(), actual });
    }
    replay_hourly(step, action, state, mutant)?;
  }
  Ok(())
}

/// The hourly decision of one trace state, in the domain and through `veil hourly`.
fn replay_hourly(step: usize, action: &'static str, state: &Value, mutant: Mutant) -> Result<(), Divergence> {
  let expected = state["due"].as_bool().unwrap().to_string();
  let run = &state["workflowRun"];
  let (git_ref, event) = (run["gitRef"].as_str().unwrap(), run["event"].as_str().unwrap());
  let facts = Run { main: main_ref(git_ref.as_bytes()), trigger: trigger(event.as_bytes()) };
  let domain = decide_hourly(facts).to_string();
  if domain != expected {
    return Err(Divergence { step, action, field: "domain-due", expected, actual: domain });
  }
  let git_ref = match (mutant, git_ref) {
    | (Mutant::CaseFoldedRef, "refs/heads/main") => "refs/heads/Main",
    | (_, git_ref) => git_ref,
  };
  let (code, written) = hourly(git_ref, event);
  let actual = written.strip_prefix("veil=").and_then(|v| v.strip_suffix('\n')).unwrap_or(&written).to_string();
  if code != Some(0) || actual != expected {
    return Err(Divergence { step, action, field: "due", expected, actual: format!("{actual} (exit {code:?})") });
  }
  Ok(())
}

#[test]
fn replays_veil_registration_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn ignored_proof_diverges() {
  let divergence = Divergence {
    step:     1,
    action:   "step",
    field:    "result",
    expected: "prove".to_string(),
    actual:   "missing-proof".to_string(),
  };
  assert_eq!(replay(Mutant::IgnoredProof), Err(divergence));
}

#[test]
fn nested_proof_diverges() {
  let divergence = Divergence {
    step:     1,
    action:   "step",
    field:    "result",
    expected: "prove".to_string(),
    actual:   "proof-outside-dir".to_string(),
  };
  assert_eq!(replay(Mutant::NestedProof), Err(divergence));
}

#[test]
fn option_like_invariant_diverges() {
  let divergence = Divergence {
    step:     1,
    action:   "step",
    field:    "result",
    expected: "prove".to_string(),
    actual:   "invalid-name".to_string(),
  };
  assert_eq!(replay(Mutant::OptionLikeInvariant), Err(divergence));
}

#[test]
fn case_folded_ref_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "due",
    expected: "true".to_string(),
    actual:   "false (exit Some(0))".to_string(),
  };
  assert_eq!(replay(Mutant::CaseFoldedRef), Err(divergence));
}

/// A proof file no entry names is never checked, so `check` names it and fails.
#[test]
fn unregistered_proof_file_fails() {
  let root = tempdir().unwrap();
  git(root.path(), &["init", "-q"]);
  write(root.path(), "tools/lean-veil/Orphan.lean", "-- proof\n");
  git(root.path(), &["add", "-A"]);
  let output = run_cli(root.path(), "check");
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert_eq!(stderr.lines().next(), Some("tools/lean-veil/Orphan.lean: unregistered"), "{stderr}");
}

/// A listed path that cannot be read is no registration to skip: a dangling `quint-verify`
/// symlink fails `check` naming the file, and a dangling proof file is still reported.
#[test]
fn dangling_symlinks_fail_check() {
  let registration = tempdir().unwrap();
  git(registration.path(), &["init", "-q"]);
  fs::create_dir_all(registration.path().join("quint-verify")).unwrap();
  std::os::unix::fs::symlink("missing.json", registration.path().join("quint-verify/spec.json")).unwrap();
  git(registration.path(), &["add", "-A"]);
  let output = run_cli(registration.path(), "check");
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  let first = stderr.lines().next().unwrap_or_default();
  assert!(first.starts_with("quint-verify/spec.json: ") && first.contains("No such file"), "{stderr}");

  let proof = tempdir().unwrap();
  git(proof.path(), &["init", "-q"]);
  fs::create_dir_all(proof.path().join("tools/lean-veil")).unwrap();
  std::os::unix::fs::symlink("missing.lean", proof.path().join("tools/lean-veil/Orphan.lean")).unwrap();
  git(proof.path(), &["add", "-A"]);
  let output = run_cli(proof.path(), "check");
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert_eq!(stderr.lines().next(), Some("tools/lean-veil/Orphan.lean: unregistered"), "{stderr}");
}

/// A name that reads as an option never reaches Quint: `check` rejects the entry.
#[test]
fn option_like_names_fail_check() {
  let veil = json!({"proof": "tools/lean-veil/Spec.lean", "invariants": ["specInvariant"]});
  let base = json!({"spec": "specs/spec.qnt", "main": "spec", "invariant": "invariant", "veil": veil});
  let crafted = [
    ("/spec", json!("--trust-smt.qnt")),
    ("/spec", json!(" --trust-smt.qnt")),
    ("/main", json!("--trust-smt")),
    ("/invariant", json!("--trust-smt")),
    ("/veil/invariants", json!(["specInvariant", "--trust-smt"])),
    ("/veil/invariants", json!(["spec Invariant"])),
  ];
  for (pointer, value) in crafted {
    let root = tempdir().unwrap();
    let mut registration = base.clone();
    *registration.pointer_mut(pointer).unwrap() = value.clone();
    git(root.path(), &["init", "-q"]);
    write(root.path(), "quint-verify/spec.json", &registration.to_string());
    write(root.path(), "tools/lean-veil/Spec.lean", "-- proof\n");
    git(root.path(), &["add", "-A"]);
    let output = run_cli(root.path(), "check");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{pointer} {value}: {stderr}");
    assert_eq!(stderr.lines().next(), Some("quint-verify/spec.json: invalid-name"), "{pointer} {value}: {stderr}");
  }
}

/// The hourly Veil run starts only on a schedule or a dispatch of exactly `refs/heads/main`.
/// GitHub compares strings in expressions without case, so a YAML gate would admit
/// `refs/heads/Main`; `hourly` compares the exact bytes.
#[test]
fn hourly_runs_only_on_exact_main() {
  let cases = [
    ("refs/heads/main", "schedule", true),
    ("refs/heads/main", "workflow_dispatch", true),
    ("refs/heads/Main", "workflow_dispatch", false),
    ("refs/heads/MAIN", "schedule", false),
    ("refs/tags/main", "workflow_dispatch", false),
    ("refs/heads/main-next", "workflow_dispatch", false),
    ("refs/heads/feature", "workflow_dispatch", false),
    ("refs/heads/main", "pull_request", false),
    ("refs/heads/main", "merge_group", false),
    ("refs/heads/main", "push", false),
    ("refs/heads/main", "Schedule", false),
  ];
  for (git_ref, event, due) in cases {
    assert_eq!(hourly(git_ref, event), (Some(0), format!("veil={due}\n")), "{git_ref} {event}");
  }
}

/// The committed stand-ins for `quint` and `lake`, which use the files in `$MOCK`. Two packages
/// build this file, so the directory is found from the repository root.
/// A test must not run a file it has just written: a child that another test forks at that moment
/// still holds it open for writing (`ETXTBSY`, #2337).
fn stubs() -> PathBuf {
  let dir = "tools/xtask/xtask/tests/veil-registration-stubs";
  Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().map(|root| root.join(dir)).find(|dir| dir.is_dir()).unwrap()
}

fn setup_veil_run_repo(root: &Path, repo_tc: &str, quint_tc: &str, lake_ver: &str) -> PathBuf {
  git(root, &["init", "-q"]);
  write(root, "tools/lean-veil/lean-toolchain", &format!("{repo_tc}\n"));
  write(root, "node_modules/@informalsystems/quint/dist/src/lean/lean-toolchain", &format!("{quint_tc}\n"));
  let log = root.join("quint-argv.log");
  let quint = root.join("node_modules/.bin/quint");
  fs::create_dir_all(quint.parent().unwrap()).unwrap();
  #[cfg(unix)]
  std::os::unix::fs::symlink(stubs().join("quint"), quint).unwrap();
  write(root, "lake-version", lake_ver);
  log
}

fn run_veil_with_path(root: &Path) -> Output {
  let path = format!("{}:{}", stubs().display(), std::env::var("PATH").unwrap_or_default());
  Command::new(cli()).args(["veil", "run"]).env("PATH", path).env("MOCK", root).env_remove("QUINT_LEAN_DIR").current_dir(root).output().unwrap()
}

/// `xtask veil run` invokes Quint with only `spec`, `main`, `invariant`, `invariants` and `proof`
/// as separate argv entries (ignoring extra keys such as `init`) and never passes `--trust-smt`.
#[test]
fn veil_run_executes_model_check_and_proof_without_trust_smt() {
  let root = tempdir().unwrap();
  let log = setup_veil_run_repo(root.path(), "leanprover/lean4:v4.35.0", "leanprover/lean4:v4.35.0", "4.35.0");
  let model = json!({"spec":"specs/m.qnt","main":"m","invariant":"invariant","init":"--trust-smt","veil":{}});
  let proved = json!({
    "spec": "specs/p.qnt",
    "main": "p",
    "invariant": "invariant",
    "init": "--trust-smt",
    "veil": {"proof": "tools/lean-veil/P.lean", "invariants": ["pInv"]}
  });
  write(root.path(), "quint-verify/model.json", &model.to_string());
  write(root.path(), "quint-verify/proved.json", &proved.to_string());
  write(root.path(), "tools/lean-veil/P.lean", "-- proof\n");
  git(root.path(), &["add", "-A"]);

  let output = run_veil_with_path(root.path());
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(0), "{stderr}");
  let calls = fs::read_to_string(&log).unwrap();
  let lines: Vec<_> = calls.lines().collect();
  assert_eq!(
    lines,
    vec![
      "verify|specs/m.qnt|--backend|veil|--main|m|--invariant|invariant|",
      "verify|specs/p.qnt|--backend|veil|--main|p|--invariant|invariant|",
      "verify|specs/p.qnt|--backend|veil|--main|p|--invariants|pInv|--proofs|tools/lean-veil/P.lean|",
    ]
  );
  assert!(!calls.contains("--trust-smt"), "{calls}");
}

/// `xtask veil run` rejects both a mismatched `tools/lean-veil/lean-toolchain` and a `lake`
/// binary from another Lean toolchain before invoking Quint.
#[test]
fn veil_run_rejects_wrong_lean_toolchain() {
  let pin_root = tempdir().unwrap();
  let pin_log = setup_veil_run_repo(pin_root.path(), "leanprover/lean4:v4.36.0", "leanprover/lean4:v4.35.0", "4.35.0");
  let reg = json!({"spec":"specs/m.qnt","main":"m","invariant":"invariant","veil":{}});
  write(pin_root.path(), "quint-verify/m.json", &reg.to_string());
  git(pin_root.path(), &["add", "-A"]);
  let out = run_veil_with_path(pin_root.path());
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("tools/lean-veil/lean-toolchain"), "{stderr}");
  assert!(!pin_log.exists(), "quint must not run on toolchain mismatch");

  let lake_root = tempdir().unwrap();
  let lake_log = setup_veil_run_repo(lake_root.path(), "leanprover/lean4:v4.35.0", "leanprover/lean4:v4.35.0", "4.36.0");
  write(lake_root.path(), "quint-verify/m.json", &reg.to_string());
  git(lake_root.path(), &["add", "-A"]);
  let out = run_veil_with_path(lake_root.path());
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("active lake reports"), "{stderr}");
  assert!(!lake_log.exists(), "quint must not run when active lake mismatches");
}

/// `xtask veil run` rejects an unregistered proof file before invoking Quint.
#[test]
fn veil_run_rejects_unregistered_proof() {
  let root = tempdir().unwrap();
  let log = setup_veil_run_repo(root.path(), "leanprover/lean4:v4.35.0", "leanprover/lean4:v4.35.0", "4.35.0");
  write(root.path(), "tools/lean-veil/Orphan.lean", "-- proof\n");
  git(root.path(), &["add", "-A"]);
  let out = run_veil_with_path(root.path());
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "{stderr}");
  assert_eq!(stderr.lines().next(), Some("tools/lean-veil/Orphan.lean: unregistered"), "{stderr}");
  assert!(!log.exists(), "quint must not run when an orphan proof exists");
}
