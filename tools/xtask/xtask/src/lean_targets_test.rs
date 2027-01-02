// SPDX-License-Identifier: Apache-2.0
use serde_json::json;
use tempfile::{tempdir, TempDir};

use super::*;

const REAL_WORKFLOW: &str = include_str!("../../../../.github/workflows/lean-verify.yml");

fn repo_root() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..").canonicalize().unwrap()
}

/// A sound repository with the targets `Alpha`, which `Gamma` imports and declares, and `Beta`.
struct Repo {
  dir: TempDir,
}

impl Repo {
  fn new() -> Self {
    let repo = Self { dir: tempdir().unwrap() };
    for (file, text) in [
      (WORKFLOW, REAL_WORKFLOW),
      (LAKEFILE, "import Lake\nlean_lib «CoreTime» where\n  srcDir := \"product\"\n"),
      ("tools/lean/lean-toolchain", "lean"),
      ("tools/lean/lake-manifest.json", "{}"),
      ("tools/demo/src/lib.rs", ""),
      ("tools/lean/Alpha.lean", "import Alpha.Funs\n"),
      ("tools/lean/Alpha/Funs.lean", "import Aeneas\n"),
      ("tools/lean/Alpha/Axioms.lean", "import Alpha\n"),
      ("tools/lean/Beta.lean", "import Beta.Proofs\n"),
      ("tools/lean/Beta/Proofs.lean", "import Mathlib.Tactic\n"),
      ("tools/lean/sub/Root.lean", "import Root.Proofs\n"),
      ("tools/lean/sub/Root/Proofs.lean", "import Alpha.Funs\n"),
    ] {
      repo.write(file, text);
    }
    repo.target(
      "Alpha",
      &json!({
        "rust_paths": ["tools/demo/src/lib.rs", "tools/demo/*"],
        "lean_paths": ["tools/lean/Alpha.lean", "tools/lean/Alpha/*"],
        "axioms_file": "Alpha/Axioms.lean",
        "extract": {
          "crate_dir": "tools/demo",
          "start_from": null,
          "rustc_cap_lints": true,
          "cargo_args": ["--lib"],
          "llbc_name": "Alpha.llbc",
          "aeneas_flags": [],
          "generated_files": [{"generated": "Funs.lean", "committed": "tools/lean/Alpha/Funs.lean"}]
        }
      }),
    );
    repo.target(
      "Beta",
      &json!({"rust_paths": [], "lean_paths": ["tools/lean/Beta.lean", "tools/lean/Beta/*"], "group": "tooling"}),
    );
    repo.target(
      "Gamma",
      &json!({
        "rust_paths": [],
        "src_dir": "sub",
        "roots": ["Root"],
        "lean_paths": ["tools/lean/sub/Root.lean", "tools/lean/sub/Root/*"],
        "depends_on": ["Alpha"]
      }),
    );
    repo
  }

  fn write(&self, file: &str, text: &str) {
    let path = self.dir.path().join(file);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
  }

  fn target(&self, name: &str, file: &Value) {
    self.write(&target_file(name), &file.to_string());
  }

  /// Sets one value of a target file. `key` is a JSON pointer.
  fn set(&self, name: &str, key: &str, value: Value) {
    let text = fs::read_to_string(self.dir.path().join(target_file(name))).unwrap();
    let mut file: Value = serde_json::from_str(&text).unwrap();
    let (parent, key) = key.rsplit_once('/').unwrap();
    file.pointer_mut(parent).unwrap()[key] = value;
    self.target(name, &file);
  }

  fn remove(&self, file: &str) {
    fs::remove_file(self.dir.path().join(file)).unwrap();
  }

  /// Replaces one part of the real workflow, which has to contain it.
  fn change_workflow(&self, part: &str, other: &str) {
    assert!(REAL_WORKFLOW.contains(part), "{part}");
    self.write(WORKFLOW, &REAL_WORKFLOW.replace(part, other));
  }

  fn faults(&self) -> Vec<String> {
    let root = self.dir.path().display().to_string();
    inspect(self.dir.path()).faults.into_iter().map(|fault| fault.replace(&root, "<root>")).collect()
  }
}

#[test]
fn the_real_repository_passes() {
  let report = inspect(&repo_root());
  assert_eq!(report.faults, [""; 0]);
  assert!(report.targets > 200, "{}", report.targets);
}

#[test]
fn a_sound_repository_passes() {
  assert_eq!(Repo::new().faults(), [""; 0]);
}

#[test]
fn a_library_declared_in_the_lakefile_is_rejected() {
  let repo = Repo::new();
  repo.write(LAKEFILE, "@[default_target] lean_lib «StaticLib» {}\n");
  assert_eq!(repo.faults(), ["lakefile.lean declares lean_lib 'StaticLib'; declare a target in \
                              tools/lean/targets/StaticLib.json instead (#2426)"]);
}

#[test]
fn the_retired_manifest_is_rejected() {
  let repo = Repo::new();
  repo.write(RETIRED_MANIFEST, "{}");
  assert_eq!(repo.faults(), [
    "tools/lean/targets.json is retired: move each target to tools/lean/targets/<Name>.json (#2426)"
  ]);
}

#[test]
fn each_missing_path_is_named() {
  let repo = Repo::new();
  for file in [
    "tools/lean/lean-toolchain",
    "tools/lean/Alpha/Axioms.lean",
    "tools/lean/Alpha/Funs.lean",
    "tools/lean/sub/Root.lean",
    LAKEFILE,
    WORKFLOW,
  ] {
    repo.remove(file);
  }
  repo.set("Alpha", "/rust_paths", json!(["tools/gone.rs", "tools/gone/*"]));
  repo.set("Alpha", "/extract/crate_dir", json!("tools/gone"));
  assert_eq!(repo.faults(), [
    "lean_verify_ci.SHARED_LEAN_PATHS: missing 'tools/lean/lakefile.lean'",
    "lean_verify_ci.SHARED_LEAN_PATHS: missing 'tools/lean/lean-toolchain'",
    "tools/lean/targets/Alpha.json: missing rust_paths path 'tools/gone.rs'",
    "tools/lean/targets/Alpha.json: missing axioms_file 'Alpha/Axioms.lean'",
    "tools/lean/targets/Alpha.json: missing crate_dir 'tools/gone'",
    "tools/lean/targets/Alpha.json: missing committed file 'tools/lean/Alpha/Funs.lean'",
    "tools/lean/targets/Gamma.json: missing root module 'tools/lean/sub/Root.lean'",
    "tools/lean/targets/Gamma.json: missing lean_paths path 'tools/lean/sub/Root.lean'",
    "missing tools/lean/lakefile.lean",
    "missing .github/workflows/lean-verify.yml",
  ]);
}

#[test]
fn an_incomplete_extract_entry_is_rejected() {
  let repo = Repo::new();
  repo.set("Alpha", "/extract", json!("Alpha"));
  assert_eq!(repo.faults(), ["tools/lean/targets/Alpha.json: extract must be an object or null"]);
  repo.set("Alpha", "/extract", Value::Null);
  assert_eq!(repo.faults(), [""; 0]);

  repo.set("Alpha", "/extract", json!({"generated_files": [{}, {"committed": 5}, "Funs.lean"]}));
  let missing_keys = EXTRACT_KEYS[..6].iter().map(|key| format!("extract missing key '{key}'"));
  let files = ["None", "5", "None"].map(|file| format!("missing committed file {file}"));
  let expected: Vec<_> =
    missing_keys.chain(files).map(|fault| format!("tools/lean/targets/Alpha.json: {fault}")).collect();
  assert_eq!(repo.faults(), expected);

  repo.set("Alpha", "/extract", json!({}));
  assert_eq!(
    repo.faults().last().unwrap(),
    "tools/lean/targets/Alpha.json: extract.generated_files must be a non-empty list"
  );
}

#[test]
fn a_target_without_lean_paths_or_with_a_malformed_axioms_file_is_rejected() {
  let repo = Repo::new();
  repo.set("Beta", "/lean_paths", json!([]));
  repo.set("Beta", "/axioms_file", json!(5));
  assert_eq!(repo.faults(), [
    "tools/lean/targets/Beta.json: has empty lean_paths",
    "tools/lean/targets/Beta.json: missing axioms_file 5",
  ]);
}

#[test]
fn a_target_file_that_cannot_be_used_stops_the_check() {
  for (key, value, fault) in [
    ("/rust_paths", json!("a"), "<root>/tools/lean/targets/Beta.json: rust_paths must be a list of non-empty strings"),
    ("/lean_paths", json!([""]), "<root>/tools/lean/targets/Beta.json: lean_paths must be a list of non-empty strings"),
    ("/roots", json!([]), "<root>/tools/lean/targets/Beta.json: roots must be a list of non-empty strings"),
    (
      "/src_dir",
      Value::Null,
      "<root>/tools/lean/targets/Beta.json: src_dir must be a string and default_target a boolean",
    ),
    (
      "/default_target",
      json!("yes"),
      "<root>/tools/lean/targets/Beta.json: src_dir must be a string and default_target a boolean",
    ),
    (
      "/name",
      json!("B"),
      "<root>/tools/lean/targets/Beta.json: unknown keys ['name']; the target name is the file name",
    ),
    ("/depends_on", json!(["Alpha", "Beta"]), "tools/lean/targets/Beta.json: invalid depends_on 'Beta'"),
    ("/depends_on", json!(["Delta"]), "tools/lean/targets/Beta.json: invalid depends_on 'Delta'"),
  ] {
    let repo = Repo::new();
    repo.set("Beta", key, value);
    repo.write(RETIRED_MANIFEST, "{}");
    let faults = repo.faults();
    assert_eq!(faults.len(), 2, "the faults of the lakefile stay: {faults:?}");
    assert_eq!(faults[1], fault);
  }
}

#[test]
fn a_broken_target_file_is_rejected() {
  let repo = Repo::new();
  repo.write(&target_file("Beta"), "{broken");
  let faults = repo.faults();
  assert!(
    matches!(&faults[..], [fault] if fault.starts_with("failed to read <root>/tools/lean/targets/Beta.json: ")),
    "{faults:?}"
  );
  repo.write(&target_file("Beta"), "[]");
  assert_eq!(repo.faults(), ["<root>/tools/lean/targets/Beta.json: root must be a JSON object"]);
}

#[test]
fn a_tree_without_targets_fails() {
  let repo = Repo::new();
  for name in ["Alpha", "Beta", "Gamma"] {
    repo.remove(&target_file(name));
  }
  assert_eq!(repo.faults(), ["<root>/tools/lean/targets: no target files"]);
  fs::remove_dir(repo.dir.path().join(TARGETS_DIR)).unwrap();
  assert_eq!(repo.faults(), ["missing <root>/tools/lean/targets"]);
  assert!(!check(repo.dir.path()));
}

#[test]
fn an_import_from_a_target_that_is_not_declared_is_rejected() {
  let repo = Repo::new();
  repo.write("tools/lean/Beta/Proofs.lean", "import Root.Proofs\nimport Mathlib.Tactic\n");
  // The root `Root` belongs to the target `Gamma`.
  assert_eq!(repo.faults(), ["tools/lean/targets/Beta.json: imports 'Gamma' without declaring depends_on"]);
  repo.write("tools/lean/Beta/Deep/Spec.lean", "import Alpha\n");
  assert_eq!(repo.faults(), [
    "tools/lean/targets/Beta.json: imports 'Alpha' without declaring depends_on",
    "tools/lean/targets/Beta.json: imports 'Gamma' without declaring depends_on",
  ]);
  repo.set("Beta", "/depends_on", json!(["Alpha", "Gamma"]));
  assert_eq!(repo.faults(), [""; 0]);
}

#[test]
fn a_file_that_a_character_class_lists_is_read() {
  let fault = "tools/lean/targets/Beta.json: imports 'Alpha' without declaring depends_on";
  let repo = Repo::new();
  repo.write("tools/lean/Beta/Step1.lean", "import Alpha\n");
  repo.write("tools/lean/Beta/StepX.lean", "import Root.Proofs\n");
  repo.set("Beta", "/lean_paths", json!(["tools/lean/Beta.lean", "tools/lean/Beta/Step[0-9]*"]));
  assert_eq!(repo.faults(), [fault]);
  // Only a pattern with `*` may name no file, so this one is looked up as written as well.
  repo.set("Beta", "/lean_paths", json!(["tools/lean/Beta/Step[!A-Z].lean"]));
  assert_eq!(repo.faults(), [
    "tools/lean/targets/Beta.json: missing lean_paths path 'tools/lean/Beta/Step[!A-Z].lean'",
    fault,
  ]);
  repo.set("Beta", "/lean_paths", json!(["tools/lean/Beta.lean", "tools/lean/Beta/Step[A-Z]*"]));
  assert_eq!(repo.faults(), ["tools/lean/targets/Beta.json: imports 'Gamma' without declaring depends_on"]);
}

#[test]
fn files_below_a_root_with_another_name_than_the_target_are_read() {
  let repo = Repo::new();
  repo.set("Gamma", "/depends_on", json!([]));
  assert_eq!(repo.faults(), ["tools/lean/targets/Gamma.json: imports 'Alpha' without declaring depends_on"]);
}

#[test]
fn a_source_directory_of_dots_is_the_lean_directory() {
  for src_dir in [".", "./"] {
    let repo = Repo::new();
    repo.write("tools/lean/Beta/Proofs.lean", "import Alpha.Funs\n");
    repo.set("Beta", "/src_dir", json!(src_dir));
    let fault = "tools/lean/targets/Beta.json: imports 'Alpha' without declaring depends_on";
    assert_eq!(repo.faults(), [fault], "{src_dir}");
  }
}

#[test]
fn a_target_does_not_own_the_shared_files_beside_it() {
  let repo = Repo::new();
  repo.write("tools/lean/Beta/Proofs.lean", "import Root.Proofs\n");
  let shared = ["tools/lean/Beta.lean", "tools/lean/Beta/*", "tools/lean/sub/Root/Proofs.lean"];
  repo.set("Beta", "/lean_paths", json!(shared));
  repo.set("Beta", "/depends_on", json!(["Gamma"]));
  // `Root/Proofs.lean` imports `Alpha`, which is for `Gamma` to declare.
  assert_eq!(repo.faults(), [""; 0]);
}

#[test]
fn a_target_does_not_own_the_files_of_a_longer_name() {
  let repo = Repo::new();
  repo.write("tools/lean/BetaRegistry/Types.lean", "import Alpha\n");
  let paths = ["tools/lean/Beta.lean", "tools/lean/Beta/*", "tools/lean/BetaRegistry/Types.lean"];
  repo.set("Beta", "/lean_paths", json!(paths));
  assert_eq!(repo.faults(), [""; 0]);
}

#[test]
fn a_filter_on_the_paths_of_a_pull_request_is_rejected() {
  for filter in ["paths", "paths-ignore"] {
    let repo = Repo::new();
    let filtered = format!("  pull_request:\n    {filter}:\n      - tools/lean/**\n");
    repo.change_workflow("  pull_request:\n", &filtered);
    assert_eq!(repo.faults(), [
      "lean-verify.yml: on.pull_request must not use paths/paths-ignore (causes required check hang)"
    ]);
  }
}

#[test]
fn a_start_variable_in_the_workflow_is_rejected() {
  for name in ["CHILD_SELECTION_START", "BITS_START", "LEDGER_START"] {
    let repo = Repo::new();
    repo.change_workflow("  LEAN_DIR: tools/lean\n", &format!("  LEAN_DIR: tools/lean\n  {name}: crate::bits\n"));
    assert_eq!(repo.faults(), [format!(
      "lean-verify.yml: hardcoded env '{name}' must live in tools/lean/targets/ only"
    )]);
  }
}

#[test]
fn a_step_that_is_gone_from_the_real_workflow_is_named() {
  for (command, fault) in [
    ("scripts/lean_verify_ci.py changes", "jobs.changes must invoke scripts/lean_verify_ci.py changes"),
    ("scripts/check_lean_axioms_isolation.py", "jobs.changes must invoke scripts/check_lean_axioms_isolation.py"),
    ("scripts/lean_verify_ci.py extract", "jobs.verify must invoke scripts/lean_verify_ci.py extract"),
    ("scripts/lean_verify_ci.py diff", "jobs.verify must invoke scripts/lean_verify_ci.py diff"),
    ("scripts/lean_verify_ci.py sync-generated", "jobs.verify must invoke scripts/lean_verify_ci.py sync-generated"),
    ("scripts/lean_verify_ci.py verify-proofs", "jobs.verify must invoke scripts/lean_verify_ci.py verify-proofs"),
  ] {
    let repo = Repo::new();
    repo.change_workflow(command, "true");
    assert_eq!(repo.faults(), [format!("lean-verify.yml: {fault}")]);
  }
}

#[test]
fn an_empty_workflow_lacks_its_triggers_and_jobs() {
  let missing = [
    "lean-verify.yml: missing pull_request trigger",
    "lean-verify.yml: missing merge_group trigger",
    "lean-verify.yml: missing job 'changes'",
    "lean-verify.yml: missing job 'verify'",
    "lean-verify.yml: missing job 'gate'",
  ];
  let repo = Repo::new();
  for workflow in ["", "{}", "on: push", "on:\njobs:\nenv:\n"] {
    repo.write(WORKFLOW, workflow);
    assert_eq!(repo.faults(), missing, "{workflow}");
  }
  repo.write(WORKFLOW, "on: [");
  let faults = repo.faults();
  assert!(matches!(&faults[..], [fault] if fault.starts_with(".github/workflows/lean-verify.yml: ")), "{faults:?}");
}

#[test]
fn a_gate_that_does_not_wait_for_the_proofs_is_rejected() {
  let repo = Repo::new();
  let real: Value = pr_signal_yaml::parse(REAL_WORKFLOW.as_bytes()).unwrap();
  for (gate, expected) in [
    (json!({"name": "Lean Verify Gate", "needs": ["verify", "changes"], "if": "${{ always() }}"}), &[][..]),
    (json!({"name": "Lean Verify Gate", "needs": "verify", "if": "always()"}), &[
      "jobs.gate.needs must include 'changes' and 'verify'",
    ]),
    (json!({"name": "Gate", "needs": ["changes", "verify"], "if": "success()"}), &[
      "jobs.gate.name must be 'Lean Verify Gate', got 'Gate'",
      "jobs.gate.if must include always()",
    ]),
    (Value::Null, &[
      "jobs.gate.name must be 'Lean Verify Gate', got None",
      "jobs.gate.needs must include 'changes' and 'verify'",
      "jobs.gate.if must include always()",
    ]),
  ] {
    let mut workflow = real.clone();
    workflow["jobs"]["gate"] = gate;
    repo.write(WORKFLOW, &workflow.to_string());
    let expected: Vec<_> = expected.iter().map(|fault| format!("lean-verify.yml: {fault}")).collect();
    assert_eq!(repo.faults(), expected);
  }
}

/// `scripts/lean_verify_ci.py` still loads the targets for CI and has its own copy of both lists.
#[test]
fn the_lists_are_those_of_lean_verify_ci() {
  let script = include_str!("../../../../scripts/lean_verify_ci.py");
  let listed = |start: &str, end: &str| -> BTreeSet<&str> {
    let (_, rest) = script.split_once(start).unwrap();
    rest.split_once(end).unwrap().0.split('"').skip(1).step_by(2).collect()
  };
  assert_eq!(listed("\nSHARED_LEAN_PATHS = (", ")"), BTreeSet::from(SHARED_FILES));
  assert_eq!(listed("\nTARGET_KEYS = frozenset(", ")"), BTreeSet::from(TARGET_KEYS));
}
