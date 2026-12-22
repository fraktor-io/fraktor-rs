// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use domain_primitives_domain::{catalogue_verdict, verdict, Catalogue, Entry};
use serde_json::{json, Value};
use tempfile::tempdir;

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

fn run_cli(root: &Path) -> Output {
  Command::new(cli()).args(["domain-primitives", "check"]).current_dir(root).output().unwrap()
}

/// A change to the repository tree the CLI reads, never to the Quint trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// Misspells the Rust type path while keeping the tracked Rust file intact.
  MisspelledRustPath,
  /// Points `rust.file` at a file that does not exist in the tree.
  MissingRustFile,
  /// Removes the Lean predicate declaration while keeping its file.
  MissingPredicate,
  /// Removes the Lean correspondence theorem while keeping its file.
  MissingTheorem,
  /// Removes the Lean Verify target manifest under `tools/lean/targets/`.
  MissingTheoremTarget,
  /// Removes the correspondence theorem from `#print axioms` in `Axioms.lean`.
  MissingTheoremAxiomAudit,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step: usize,
  action: &'static str,
  field: &'static str,
  expected: String,
  actual: String,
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

fn entry_facts(state: &Value) -> Entry {
  let flag = |name: &str| state["current"][name].as_bool().unwrap();
  Entry {
    metadata: flag("metadata"),
    rust_file: flag("rustFile"),
    rust_type: flag("rustType"),
    predicate_file: flag("predicateFile"),
    predicate_decl: flag("predicate"),
    theorem_file: flag("theoremFile"),
    theorem_decl: flag("theorem"),
    theorem_target: flag("theoremTarget"),
    theorem_axiom_audit: flag("theoremAxiomAudit"),
  }
}

fn catalogue_facts(state: &Value) -> Catalogue {
  let flag = |name: &str| state["currentCatalogue"][name].as_bool().unwrap();
  Catalogue { non_empty: flag("nonEmpty"), unique_names: flag("uniqueNames"), all_valid: flag("allValid") }
}

fn write_demo_workspace(root: &Path) {
  write(root, "Cargo.toml", "[workspace]\nresolver = \"2\"\nmembers = [\"crates/demo-domain\"]\n");
  write(
    root,
    "crates/demo-domain/Cargo.toml",
    "[package]\nname = \"demo-domain\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  write(root, "crates/demo-domain/src/lib.rs", "");
}

fn write_valid_files(root: &Path) {
  write_demo_workspace(root);
  write(root, "crates/demo-domain/src/sample_id.rs", "pub struct SampleId { value: u32 }\n");
  write(root, "tools/lean/SampleId.lean", "import SampleId.Spec\nimport SampleId.Proofs\n");
  write(
    root,
    "tools/lean/SampleId/Spec.lean",
    "namespace SampleId.Spec\ndef isValid (n : Nat) : Bool := n > 0\nend SampleId.Spec\n",
  );
  write(
    root,
    "tools/lean/SampleId/Proofs.lean",
    "namespace SampleId.Proofs\ntheorem check_refines : True := trivial\nend SampleId.Proofs\n",
  );
  write(
    root,
    "tools/lean/SampleId/Axioms.lean",
    "import SampleId.Proofs\n#print axioms SampleId.Proofs.check_refines\n",
  );
  let target = json!({
    "rust_paths": ["crates/demo-domain/src/sample_id.rs"],
    "lean_paths": ["tools/lean/SampleId.lean", "tools/lean/SampleId/*"],
    "axioms_file": "SampleId/Axioms.lean",
    "extract": null
  });
  write(root, "tools/lean/targets/SampleId.json", &target.to_string());
}

fn valid_entry_json(name: &str) -> Value {
  json!({
    "name": name,
    "rust": {
      "file": "crates/demo-domain/src/sample_id.rs",
      "type": "demo_domain::SampleId"
    },
    "constraint": "Non-zero unsigned identifier.",
    "lean_predicate": {
      "file": "tools/lean/SampleId/Spec.lean",
      "symbol": "SampleId.Spec.isValid"
    },
    "correspondence_theorem": {
      "file": "tools/lean/SampleId/Proofs.lean",
      "symbol": "SampleId.Proofs.check_refines"
    }
  })
}

/// Builds a repository tree realizing one entry state and returns the CLI entry verdict code.
fn observe_entry(entry: Entry, mutant: Mutant, root: &Path) -> String {
  let rust_file = if entry.rust_file && mutant != Mutant::MissingRustFile {
    "crates/demo-domain/src/sample_id.rs"
  } else {
    "crates/demo-domain/src/missing_id.rs"
  };
  let rust_type = match (entry.rust_type, mutant) {
    | (true, Mutant::MisspelledRustPath) => "demo_domain::SampleIdTypo",
    | (true, _) => "demo_domain::SampleId",
    | (false, _) => "demo_domain::OtherId",
  };
  let pred_file =
    if entry.predicate_file { "tools/lean/SampleId/Spec.lean" } else { "tools/lean/SampleId/MissingSpec.lean" };
  let thm_file =
    if entry.theorem_file { "tools/lean/SampleId/Proofs.lean" } else { "tools/lean/SampleId/MissingProofs.lean" };
  let doc = json!({
    "name": "SampleId",
    "rust": { "file": rust_file, "type": rust_type },
    "constraint": if entry.metadata { "Non-zero unsigned identifier." } else { "   " },
    "lean_predicate": { "file": pred_file, "symbol": "SampleId.Spec.isValid" },
    "correspondence_theorem": { "file": thm_file, "symbol": "SampleId.Proofs.check_refines" }
  });
  git(root, &["init", "-q"]);
  write_demo_workspace(root);
  write(root, "ledger/domain-primitives/sample-id.json", &doc.to_string());
  if entry.rust_file && mutant != Mutant::MissingRustFile {
    write(root, rust_file, "pub struct SampleId { value: u32 }\n");
  }
  if entry.predicate_file {
    let body = if entry.predicate_decl && mutant != Mutant::MissingPredicate {
      "namespace SampleId.Spec\ndef isValid (n : Nat) : Bool := n > 0\nend SampleId.Spec\n"
    } else {
      "namespace SampleId.Spec\ndef otherPred (n : Nat) : Bool := n > 0\nend SampleId.Spec\n"
    };
    write(root, pred_file, body);
  }
  if entry.theorem_file {
    let body = if entry.theorem_decl && mutant != Mutant::MissingTheorem {
      "namespace SampleId.Proofs\ntheorem check_refines : True := trivial\nend SampleId.Proofs\n"
    } else {
      "namespace SampleId.Proofs\ntheorem other_theorem : True := trivial\nend SampleId.Proofs\n"
    };
    write(root, thm_file, body);
  }
  if entry.theorem_target && mutant != Mutant::MissingTheoremTarget {
    write(root, "tools/lean/SampleId.lean", "import SampleId.Spec\nimport SampleId.Proofs\n");
    let target = json!({
      "rust_paths": [rust_file],
      "lean_paths": ["tools/lean/SampleId.lean", "tools/lean/SampleId/*"],
      "axioms_file": "SampleId/Axioms.lean",
      "extract": null
    });
    write(root, "tools/lean/targets/SampleId.json", &target.to_string());
    let axioms = if entry.theorem_axiom_audit && mutant != Mutant::MissingTheoremAxiomAudit {
      "import SampleId.Proofs\n#print axioms SampleId.Proofs.check_refines\n"
    } else {
      "import SampleId.Proofs\n#print axioms SampleId.Proofs.other_theorem\n"
    };
    write(root, "tools/lean/SampleId/Axioms.lean", axioms);
  }
  git(root, &["add", "-A"]);
  let output = run_cli(root);
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  let stream = if output.status.success() { &stdout } else { &stderr };
  let code = stream.lines().find_map(|line| line.strip_prefix("ledger/domain-primitives/sample-id.json: "));
  code.unwrap_or_else(|| panic!("exit {:?}: {stdout}{stderr}", output.status.code())).to_string()
}

/// Builds a repository tree realizing one catalogue state and returns the CLI catalogue verdict code.
fn observe_catalogue(catalogue: Catalogue, root: &Path) -> String {
  git(root, &["init", "-q"]);
  write_valid_files(root);
  if catalogue.non_empty {
    let mut first = valid_entry_json("SampleId");
    if !catalogue.all_valid {
      first["correspondence_theorem"]["symbol"] = json!("SampleId.Proofs.missing_theorem");
    }
    write(root, "ledger/domain-primitives/first.json", &first.to_string());
    if !catalogue.unique_names {
      let second = valid_entry_json("SampleId");
      write(root, "ledger/domain-primitives/second.json", &second.to_string());
    }
  }
  git(root, &["add", "-A"]);
  let output = run_cli(root);
  if output.status.success() {
    return "ok".to_string();
  }
  let stderr = String::from_utf8_lossy(&output.stderr);
  stderr
    .lines()
    .find_map(|line| line.strip_prefix("domain-primitives: ").and_then(|rest| rest.strip_suffix(" (#1375)")))
    .unwrap_or_else(|| panic!("exit {:?}: {stderr}", output.status.code()))
    .to_string()
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/domain_primitives.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 14);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let expected = state["result"].as_str().unwrap();
    let domain = verdict(entry_facts(state)).code();
    if domain != expected {
      return Err(Divergence {
        step,
        action,
        field: "domain",
        expected: expected.to_string(),
        actual: domain.to_string(),
      });
    }
    let entry_root = tempdir().unwrap();
    let actual = observe_entry(entry_facts(state), mutant, entry_root.path());
    if actual != expected {
      return Err(Divergence { step, action, field: "result", expected: expected.to_string(), actual });
    }
    let expected_cat = state["catalogueResult"].as_str().unwrap();
    let cat_facts = catalogue_facts(state);
    let domain_cat = catalogue_verdict(cat_facts).code();
    if domain_cat != expected_cat {
      return Err(Divergence {
        step,
        action,
        field: "domain-catalogue",
        expected: expected_cat.to_string(),
        actual: domain_cat.to_string(),
      });
    }
    let cat_root = tempdir().unwrap();
    let actual_cat = observe_catalogue(cat_facts, cat_root.path());
    if actual_cat != expected_cat {
      return Err(Divergence {
        step,
        action,
        field: "catalogueResult",
        expected: expected_cat.to_string(),
        actual: actual_cat,
      });
    }
  }
  Ok(())
}

#[test]
fn replays_domain_primitives_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn misspelled_rust_path_diverges() {
  let divergence = Divergence {
    step: 0,
    action: "init",
    field: "result",
    expected: "valid".to_string(),
    actual: "missing-rust-type".to_string(),
  };
  assert_eq!(replay(Mutant::MisspelledRustPath), Err(divergence));
}

#[test]
fn missing_rust_file_diverges() {
  let divergence = Divergence {
    step: 0,
    action: "init",
    field: "result",
    expected: "valid".to_string(),
    actual: "missing-rust-file".to_string(),
  };
  assert_eq!(replay(Mutant::MissingRustFile), Err(divergence));
}

#[test]
fn missing_predicate_diverges() {
  let divergence = Divergence {
    step: 0,
    action: "init",
    field: "result",
    expected: "valid".to_string(),
    actual: "missing-predicate".to_string(),
  };
  assert_eq!(replay(Mutant::MissingPredicate), Err(divergence));
}

#[test]
fn missing_theorem_diverges() {
  let divergence = Divergence {
    step: 0,
    action: "init",
    field: "result",
    expected: "valid".to_string(),
    actual: "missing-theorem".to_string(),
  };
  assert_eq!(replay(Mutant::MissingTheorem), Err(divergence));
}

#[test]
fn missing_theorem_target_diverges() {
  let divergence = Divergence {
    step: 0,
    action: "init",
    field: "result",
    expected: "valid".to_string(),
    actual: "missing-theorem-target".to_string(),
  };
  assert_eq!(replay(Mutant::MissingTheoremTarget), Err(divergence));
}

#[test]
fn missing_theorem_axiom_audit_diverges() {
  let divergence = Divergence {
    step: 0,
    action: "init",
    field: "result",
    expected: "valid".to_string(),
    actual: "missing-theorem-axiom-audit".to_string(),
  };
  assert_eq!(replay(Mutant::MissingTheoremAxiomAudit), Err(divergence));
}

#[test]
fn repository_catalogue_passes_check() {
  let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
  let repo = if manifest.join("../../ledger").is_dir() { manifest.join("../..") } else { manifest.join("../../..") };
  let output = run_cli(&repo);
  let stdout = String::from_utf8_lossy(&output.stdout);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(output.status.success(), "{stdout}{stderr}");
  assert!(stdout.contains("ledger/domain-primitives/actor-path-uid.json: valid"), "{stdout}");
  assert!(stdout.contains("ledger/domain-primitives/actor-system-name.json: valid"), "{stdout}");
  assert!(stdout.contains("ledger/domain-primitives/address.json: valid"), "{stdout}");
}

#[test]
fn misspelled_module_private_and_commented_declarations_fail_check() {
  let root = tempdir().unwrap();
  git(root.path(), &["init", "-q"]);
  write_valid_files(root.path());
  let mut bad_module = valid_entry_json("SampleId");
  bad_module["rust"]["type"] = json!("demo_domain::wrong_mod::SampleId");
  write(root.path(), "ledger/domain-primitives/sample-id.json", &bad_module.to_string());
  git(root.path(), &["add", "-A"]);
  let output = run_cli(root.path());
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert_eq!(stderr.lines().next(), Some("ledger/domain-primitives/sample-id.json: missing-rust-type"), "{stderr}");

  let priv_root = tempdir().unwrap();
  git(priv_root.path(), &["init", "-q"]);
  write_demo_workspace(priv_root.path());
  write(priv_root.path(), "crates/demo-domain/src/sample_id.rs", "pub struct SampleId { value: u32 }\n");
  write(
    priv_root.path(),
    "tools/lean/SampleId/Spec.lean",
    "namespace SampleId.Spec\n-- def isValid (n : Nat) : Bool := n > 0\nprivate def isValid (n : Nat) : Bool := n > 0\nend SampleId.Spec\n",
  );
  write(
    priv_root.path(),
    "tools/lean/SampleId/Proofs.lean",
    "namespace SampleId.Proofs\n/- theorem check_refines : True := trivial -/\nprivate theorem check_refines : True := trivial\nend SampleId.Proofs\n",
  );
  write(priv_root.path(), "ledger/domain-primitives/sample-id.json", &valid_entry_json("SampleId").to_string());
  git(priv_root.path(), &["add", "-A"]);
  let output = run_cli(priv_root.path());
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert_eq!(stderr.lines().next(), Some("ledger/domain-primitives/sample-id.json: missing-predicate"), "{stderr}");

  // Predicate present, but theorem is only declared as a `def`, not a `theorem`/`lemma`.
  write(
    priv_root.path(),
    "tools/lean/SampleId/Spec.lean",
    "namespace SampleId.Spec\ndef isValid (n : Nat) : Bool := n > 0\nend SampleId.Spec\n",
  );
  write(
    priv_root.path(),
    "tools/lean/SampleId/Proofs.lean",
    "namespace SampleId.Proofs\ndef check_refines : Prop := True\nend SampleId.Proofs\n",
  );
  let output = run_cli(priv_root.path());
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert_eq!(stderr.lines().next(), Some("ledger/domain-primitives/sample-id.json: missing-theorem"), "{stderr}");
}

#[test]
fn unbuilt_target_and_unaudited_theorem_fail_check() {
  let root = tempdir().unwrap();
  git(root.path(), &["init", "-q"]);
  write_valid_files(root.path());
  write(root.path(), "ledger/domain-primitives/sample-id.json", &valid_entry_json("SampleId").to_string());
  // default_target: false excludes the target from Lean Verify builds.
  write(
    root.path(),
    "tools/lean/targets/SampleId.json",
    &json!({
      "rust_paths": ["crates/demo-domain/src/sample_id.rs"],
      "lean_paths": ["tools/lean/SampleId.lean", "tools/lean/SampleId/*"],
      "axioms_file": "SampleId/Axioms.lean",
      "default_target": false,
      "extract": null
    })
    .to_string(),
  );
  git(root.path(), &["add", "-A"]);
  let output = run_cli(root.path());
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert_eq!(
    stderr.lines().next(),
    Some("ledger/domain-primitives/sample-id.json: missing-theorem-target"),
    "{stderr}"
  );

  // Target with null axioms_file fails axiom audit check.
  write(
    root.path(),
    "tools/lean/targets/SampleId.json",
    &json!({
      "rust_paths": ["crates/demo-domain/src/sample_id.rs"],
      "lean_paths": ["tools/lean/SampleId.lean", "tools/lean/SampleId/*"],
      "axioms_file": null,
      "extract": null
    })
    .to_string(),
  );
  let output = run_cli(root.path());
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert_eq!(
    stderr.lines().next(),
    Some("ledger/domain-primitives/sample-id.json: missing-theorem-axiom-audit"),
    "{stderr}"
  );

  // Target with commented-out `#print axioms` fails axiom audit check.
  write(
    root.path(),
    "tools/lean/targets/SampleId.json",
    &json!({
      "rust_paths": ["crates/demo-domain/src/sample_id.rs"],
      "lean_paths": ["tools/lean/SampleId.lean", "tools/lean/SampleId/*"],
      "axioms_file": "SampleId/Axioms.lean",
      "extract": null
    })
    .to_string(),
  );
  write(
    root.path(),
    "tools/lean/SampleId/Axioms.lean",
    "import SampleId.Proofs\n-- #print axioms SampleId.Proofs.check_refines\n",
  );
  let output = run_cli(root.path());
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert_eq!(
    stderr.lines().next(),
    Some("ledger/domain-primitives/sample-id.json: missing-theorem-axiom-audit"),
    "{stderr}"
  );
}
