// SPDX-License-Identifier: Apache-2.0
//! `xtask qnt-spec-lint` and `xtask spec-kind` on a proof part of a 1-step induction (#3212). The
//! valid tree is the example of docs/design/spec-kind.md section 4.4 with the templates of section
//! 9.4. Every other test makes one change to it and names what both commands say.
use std::{fs, path::Path, process::Output};

use serde_json::{json, Value};
use tempfile::{tempdir, TempDir};
use workflow_verify::xtask_cli;

#[path = "spec_kind/repository.rs"]
mod repository;
use repository::{create, git, run_cli, write, LIST};

const DOCUMENT: &str = include_str!("../../../docs/design/spec-kind.md");
const JAPANESE: &str = include_str!("../../../docs/design/spec-kind.ja.md");
const RULES: &str = "crates/actor/kernel/specs/boundary/task_slot_boundary.qnt";
const PARENT: &str = "crates/actor/kernel/specs/impl/task_slot_impl.qnt";
const PART: &str = "crates/actor/kernel/specs/impl/task_slot_cancel_impl.qnt";
const OTHER: &str = "crates/actor/kernel/specs/impl/task_slot_other_impl.qnt";
const PARENT_ENTRY: &str = "quint-verify/task_slot_impl.json";
const PART_ENTRY: &str = "quint-verify/task_slot_cancel_impl.json";
const IMPORT: &str = "  import task_slot_impl as model from \"./task_slot_impl\"\n";
const KEPT: &str = "contract::contractHolds(model::state.seen)";

fn documented<'a>(document: &'a str, path: &str) -> &'a str {
  let (_, rest) = document.split_once(&format!("`{path}`:\n\n```quint\n")).unwrap_or_else(|| panic!("no {path}"));
  rest.split_once("```\n").unwrap().0
}

/// `xtask qnt-spec-lint <root>` as a developer starts it, also when the test itself runs in CI: the
/// trees here have no commit to compare the ratchets with, and a run in CI needs one.
fn qnt_spec_lint(root: &Path) -> Output {
  let mut command = xtask_cli();
  command.arg("qnt-spec-lint").arg(root);
  for name in ["GITHUB_ACTIONS", "GITHUB_EVENT_NAME", "MBT_BASE_SHA"] {
    command.env_remove(name);
  }
  command.output().unwrap()
}

struct Tree(TempDir);

impl Tree {
  fn new() -> Self {
    let tree = Self(tempdir().unwrap());
    let root = tree.root();
    create(root, &[("fraktor-actor", "crates/actor/bundle"), ("fraktor-actor-kernel", "crates/actor/kernel")]);
    let baseline = "PEKKO_BASELINE_TAG=v2.0.0\nPEKKO_BASELINE_COMMIT=9fbd2283b1cf701c90a1223bf621942c191db61f\n";
    write(root, "tools/pekko-source/pekko-baseline.env", baseline);
    write(root, LIST, "");
    for path in [RULES, PARENT, PART] {
      write(root, path, documented(DOCUMENT, path));
    }
    write(root, PARENT_ENTRY, &entry(PARENT, "task_slot_impl").to_string());
    let mut part = entry(PART, "task_slot_cancel_impl");
    part["proof_part_of"] = json!(PARENT);
    write(root, PART_ENTRY, &part.to_string());
    tree
  }

  fn root(&self) -> &Path {
    self.0.path()
  }

  /// Sets a field of a registration.
  fn set(&self, file: &str, field: &str, value: Value) {
    self.edit(file, |entry| entry[field] = value);
  }

  fn unset(&self, file: &str, field: &str) {
    self.edit(file, |entry| drop(entry.as_object_mut().unwrap().remove(field).unwrap()));
  }

  fn edit(&self, file: &str, change: impl FnOnce(&mut Value)) {
    let mut entry = serde_json::from_str(&fs::read_to_string(self.root().join(file)).unwrap()).unwrap();
    change(&mut entry);
    write(self.root(), file, &entry.to_string());
  }

  fn replace(&self, path: &str, from: &str, to: &str) {
    let text = fs::read_to_string(self.root().join(path)).unwrap();
    assert!(text.contains(from), "{path} has no {from:?}");
    write(self.root(), path, &text.replacen(from, to, 1));
  }

  fn remove(&self, path: &str) {
    fs::remove_file(self.root().join(path)).unwrap();
  }

  /// `<rule>: <message>` of every error that `qnt-spec-lint` prints for the part.
  fn lint(&self) -> Vec<String> {
    let output = qnt_spec_lint(self.root());
    let stderr = String::from_utf8(output.stderr).unwrap();
    let errors: Vec<String> = stderr
      .lines()
      .filter(|line| line.starts_with(PART))
      .map(|line| line.split_once("error[qnt-spec-lint/").unwrap().1.replacen("]: ", ": ", 1))
      .collect();
    assert_eq!(output.status.code(), Some(i32::from(stderr.contains(": error["))), "{stderr}");
    errors
  }

  /// `<code>: <detail>` of every error that `spec-kind` prints for the part.
  fn kind(&self) -> Vec<String> {
    let output = run_cli(self.root());
    let stderr = String::from_utf8(output.stderr).unwrap();
    let errors: Vec<&str> = stderr.lines().filter(|line| line.starts_with('[')).collect();
    assert_eq!(output.status.code(), Some(i32::from(!errors.is_empty())), "{stderr}");
    let of_part = |line: &&str| Some(line.strip_prefix('[')?.replacen(&format!("] {PART}: "), ": ", 1));
    errors.iter().filter(|line| line.contains(&format!("] {PART}: "))).filter_map(of_part).collect()
  }

  #[track_caller]
  fn passes(&self) {
    assert_eq!((self.lint(), self.kind()), (vec![], vec![]));
  }

  /// Both commands name the broken rule, and the spec has to follow the rules of any other one.
  #[track_caller]
  fn is_no_part(&self, broken: &str) {
    let (lint, kind) = (self.lint(), self.kind());
    assert_eq!(lint.first(), Some(&format!("proof-part: {broken}")), "{lint:#?}");
    assert_eq!(kind.first(), Some(&format!("PROOF_PART: {broken}")), "{kind:#?}");
    assert_eq!(&lint[1..], ordinary_lint(), "{broken}");
    assert!(kind.len() == 2 && kind[1].starts_with("NO_CONTRACT_ABOVE: "), "{kind:#?}");
  }
}

fn entry(spec: &str, main: &str) -> Value {
  json!({"spec": spec, "main": main, "invariant": "invariant", "max_steps": 1, "full_max_steps": 1})
}

/// What `qnt-spec-lint` says about a spec that has no state and no scenario, and is no part.
fn ordinary_lint() -> [&'static str; 3] {
  [
    "state-record: the module has no record `type State`",
    "state-record: the module has no `var state`",
    "required-declaration: the module has no witness scenario",
  ]
}

#[test]
fn a_valid_proof_part_passes_both_commands() {
  assert_eq!(documented(DOCUMENT, PART), documented(JAPANESE, PART));
  let tree = Tree::new();
  tree.passes();
  tree.unset(PART_ENTRY, "full_max_steps");
  tree.passes();
  // A comment declares nothing.
  tree.replace(PART, "module ", "// var x: int, run aTest = init\nmodule ");
  tree.passes();
}

/// The form of the parts of `std_fork_join_handover_impl`: its actions take the action that sets
/// the state, and the contract is checked against what the model shows.
#[test]
fn a_part_may_pass_the_actions_of_its_parent_on() {
  let tree = Tree::new();
  tree.replace(RULES, "contractHolds(c: Contract): bool", "contractHolds(c: Contract, idle: bool): bool");
  tree.replace(PARENT, "contractHolds(state.seen)", "contractHolds(state.seen, state.slot == Task)");
  tree.replace(
    PART,
    "contractHolds(model::state.seen)",
    "contractHolds(model::state.seen, model::sightOf(model::state))",
  );
  tree.replace(PART, "= model::init", "= model::arrangeFree(model::become)");
  let step = "= {\n    nondet w = model::WORKERS.oneOf()\n    model::callbackStep(model::state, w, model::become)\n  }";
  tree.replace(PART, "= model::cancel", step);
  tree.passes();
}

#[test]
fn a_spec_without_the_declaration_follows_every_rule() {
  let tree = Tree::new();
  tree.unset(PART_ENTRY, "proof_part_of");
  assert_eq!(tree.lint(), ordinary_lint());
  let no_state = "its registered main module has no `var state: State` with one field of `contract::Contract`";
  assert_eq!(tree.kind(), [format!("NO_CONTRACT_ABOVE: {no_state}")]);
}

#[test]
fn the_parent_is_an_existing_spec_of_the_repository() {
  let tree = Tree::new();
  let gone = "crates/actor/kernel/specs/impl/gone_impl.qnt";
  tree.set(PART_ENTRY, "proof_part_of", json!(gone));
  tree.is_no_part(&format!("its parent `{gone}` does not exist"));
  for path in [
    json!(null),
    json!(""),
    json!(1),
    json!([PARENT]),
    json!("crates/actor/kernel/specs/impl/../impl/task_slot_impl.qnt"),
    json!("./crates/actor/kernel/specs/impl/task_slot_impl.qnt"),
    json!(tree.root().join(PARENT)),
    json!("Cargo.toml"),
  ] {
    tree.set(PART_ENTRY, "proof_part_of", path.clone());
    tree.is_no_part(&format!(
      "`proof_part_of` has to be the normalized path of a `.qnt` file from the repository root, not {path}"
    ));
  }
}

#[test]
fn a_part_is_not_its_own_parent() {
  let tree = Tree::new();
  tree.set(PART_ENTRY, "proof_part_of", json!(PART));
  tree.is_no_part("`proof_part_of` names the spec itself");
}

#[test]
fn a_part_is_no_parent_of_another_part() {
  let tree = Tree::new();
  tree.set(PARENT_ENTRY, "proof_part_of", json!(RULES));
  tree.is_no_part(&format!("its parent `{PARENT}` is a proof part itself"));
}

#[test]
fn a_part_takes_one_step() {
  let tree = Tree::new();
  for (field, value) in [
    ("max_steps", json!(2)),
    ("max_steps", json!(0)),
    ("max_steps", json!("1")),
    ("max_steps", json!(true)),
    ("max_steps", json!(1.0)),
    ("full_max_steps", json!(2)),
    ("full_max_steps", json!(null)),
  ] {
    tree.set(PART_ENTRY, field, value.clone());
    tree.is_no_part(&format!("`{field}` has to be 1, not {value}"));
    tree.set(PART_ENTRY, field, json!(1));
  }
  tree.unset(PART_ENTRY, "max_steps");
  tree.is_no_part("`max_steps` has to be 1, not null");
}

#[test]
fn a_part_and_its_parent_have_one_registration_each_under_their_names() {
  let tree = Tree::new();
  tree.remove(PARENT_ENTRY);
  tree.is_no_part(&format!("{PARENT_ENTRY} is not the one entry for `{PARENT}`"));

  let tree = Tree::new();
  fs::rename(tree.root().join(PART_ENTRY), tree.root().join("quint-verify/other.json")).unwrap();
  tree.is_no_part(&format!("{PART_ENTRY} is not the one entry for `{PART}`"));

  let tree = Tree::new();
  write(tree.root(), "quint-verify/another.json", &entry(PART, "task_slot_cancel_impl").to_string());
  tree.is_no_part(&format!("{PART_ENTRY} is not the one entry for `{PART}`"));
}

#[test]
fn a_part_imports_its_parent() {
  let missing = format!("it does not import its parent `{PARENT}`");
  let tree = Tree::new();
  tree.replace(PART, IMPORT, "");
  tree.is_no_part(&missing);

  let tree = Tree::new();
  tree.replace(PART, IMPORT, &format!("  // {}", IMPORT.trim_start()));
  tree.is_no_part(&missing);

  // An import through another file does not count.
  let tree = Tree::new();
  tree.replace(PART, "\"./task_slot_impl\"", "\"./task_slot_other_impl\"");
  write(tree.root(), OTHER, &format!("module task_slot_impl {{\n{IMPORT}}}\n"));
  tree.is_no_part(&missing);
}

#[test]
fn a_part_and_its_parent_are_models() {
  let tree = Tree::new();
  tree.replace(PARENT, "// spec-kind: impl", "// spec-kind: boundary");
  tree.is_no_part(&format!("it and its parent `{PARENT}` are not both `impl` specs"));

  // `spec-kind` asks no `interface` spec for a contract, so only the broken rule can stop this one.
  let tree = Tree::new();
  tree.replace(PART, "// spec-kind: impl", "// spec-kind: interface");
  let broken = format!("it and its parent `{PARENT}` are not both `impl` specs");
  assert_eq!(tree.kind(), [format!("PROOF_PART: {broken}")]);
  assert!(tree.lint().contains(&format!("proof-part: {broken}")));
}

/// A declaration of its own is an error even where the part then follows the rules of any other
/// spec.
#[test]
fn a_part_has_no_state_and_no_scenario() {
  let only_the_parent = "and only its parent may have a `var` or a `run`";
  let tree = Tree::new();
  tree.replace(PART, "  // fraktor-added: any", "  var own: int\n\n  // fraktor-added: any");
  assert!(tree.lint().contains(&format!("proof-part: it declares `var own`, {only_the_parent}")));
  assert_eq!(tree.kind()[0], format!("PROOF_PART: it declares `var own`, {only_the_parent}"));

  let tree = Tree::new();
  let text = fs::read_to_string(tree.root().join(PART)).unwrap();
  let run = "\n  // fraktor-added: one step.\n  run oneStepTest = init.then(step).expect(invariant)\n}\n";
  write(tree.root(), PART, &format!("{}{run}", text.strip_suffix("}\n").unwrap()));
  let broken = format!("it declares `run oneStepTest`, {only_the_parent}");
  assert_eq!(tree.lint(), [
    format!("proof-part: {broken}"),
    ordinary_lint()[0].to_owned(),
    ordinary_lint()[1].to_owned()
  ]);
  assert_eq!(tree.kind()[0], format!("PROOF_PART: {broken}"));

  // The parent's own text follows every rule, and it still is no part.
  let tree = Tree::new();
  let whole = documented(DOCUMENT, PARENT).replace("module task_slot_impl {\n", "module task_slot_cancel_impl {\n");
  write(tree.root(), PART, &whole);
  let broken = format!("it declares `var state`, {only_the_parent}");
  assert_eq!(tree.lint(), [format!("proof-part: {broken}")]);
  assert_eq!(tree.kind(), [format!("PROOF_PART: {broken}")]);
}

#[test]
fn a_part_imports_no_state_that_its_parent_does_not_import() {
  let tree = Tree::new();
  let import = "  import task_slot_other_impl as other from \"./task_slot_other_impl\"\n";
  write(tree.root(), OTHER, "module task_slot_other_impl {\n  var x: int\n}\n");
  tree.replace(PART, IMPORT, &format!("{IMPORT}{import}"));
  tree.is_no_part(&format!("it imports `var x` of `{OTHER}`, which its parent does not import"));
  tree.replace(PARENT, "\n  // Pekko", &format!("{import}\n  // Pekko"));
  assert_eq!((tree.lint(), tree.kind()), (vec![], vec![]));
}

/// The declaration is valid here, and the contract is missing further up.
#[test]
fn a_part_of_a_parent_without_a_contract_is_rejected() {
  let not_joined = "its registered invariant does not join `contract::contractHolds(state.seen)`";
  let no_field = "its registered main module has no `var state: State` with one field of `contract::Contract`";
  let no_import = "has not one line `import <x>_rules as contract from \"<file>\"`";
  let import = "  import task_slot_rules as contract from \"../boundary/task_slot_boundary\"\n";
  for (from, to, detail) in [
    ("    contract::contractHolds(state.seen),\n", "", not_joined),
    ("seen: contract::Contract }", "seen: int }", no_field),
    (import, "", no_import),
  ] {
    let tree = Tree::new();
    tree.replace(PARENT, from, to);
    assert_eq!(tree.kind(), [format!("NO_CONTRACT_ABOVE: its parent {PARENT} {detail}")]);
  }
  // Rules that promise nothing are no contract.
  let tree = Tree::new();
  tree.replace(RULES, "contractHolds", "holds");
  let detail = format!("imports `task_slot_rules` from {RULES}, which is no `interface` or `boundary` spec with that");
  let said = tree.kind();
  assert!(said[0].starts_with(&format!("NO_CONTRACT_ABOVE: its parent {PARENT} {detail}")), "{said:?}");
}

/// A row excuses the parent alone.
#[test]
fn a_row_of_the_parent_does_not_cover_its_part() {
  let tree = Tree::new();
  tree.replace(PARENT, "    contract::contractHolds(state.seen),\n", "");
  tree.remove(LIST);
  for args in [&["add", "-A"][..], &["commit", "-q", "-m", "base"]] {
    git(tree.root(), args);
  }
  write(tree.root(), LIST, &format!("{PARENT}\n"));
  let said = tree.kind();
  assert!(said.len() == 1 && said[0].starts_with("NO_CONTRACT_ABOVE: its parent "), "{said:?}");
}

/// The proof of a part covers the contract of its parent, on the state of its parent.
#[test]
fn a_part_checks_the_contract_of_its_parent() {
  let not_joined = "its registered invariant does not join `contract::contractHolds(model::state.seen)`";
  let rules = "import task_slot_rules as contract from \"../boundary/task_slot_boundary\"";
  let other_rules = format!("does not import the contract of its parent, {RULES}, as `contract`");
  for (from, to, detail) in [
    (KEPT, "contract::contractHolds(contract::initial)", not_joined),
    (KEPT, "contract::contractHolds(model::state.seenBefore)", not_joined),
    (KEPT, "true", not_joined),
    (rules, "import task_slot_rules as contract from \"./task_slot_impl\"", &other_rules),
    (
      IMPORT,
      "  import task_slot_steps as model from \"./task_slot_impl\"\n",
      "its registered main module has not one line `import task_slot_impl as <name> from \"<file of its parent>\"`",
    ),
  ] {
    let tree = Tree::new();
    tree.replace(PART, from, to);
    assert_eq!(tree.kind(), [format!("NO_CONTRACT_ABOVE: {detail}")], "{to}");
  }
}

/// A part needs no state of its own, and what it declares follows the rules of any other state.
#[test]
fn a_part_follows_the_state_rules_for_what_it_declares() {
  let above_init = "  // fraktor-added: any state";
  let with = |declaration: &str| {
    let tree = Tree::new();
    tree.replace(PART, above_init, &format!("  // fraktor-added: its own.\n  {declaration}\n\n{above_init}"));
    tree
  };
  for (declaration, error) in [
    ("type State = model::State", "state-record: the module has no record `type State`"),
    ("pure val initial: int = 0", "state-record: `initial` is no `State`"),
  ] {
    let tree = with(declaration);
    assert_eq!((tree.lint(), tree.kind()), (vec![error.to_owned()], vec![]), "{declaration}");
  }
  with("type State = { x: int }").passes();
}

/// Without registrations `qnt-spec-lint` has no part, and every spec follows the rules of any
/// other one.
#[test]
fn a_tree_without_registrations_has_no_part() {
  let tree = Tree::new();
  fs::remove_dir_all(tree.root().join("quint-verify")).unwrap();
  assert_eq!(tree.lint(), ordinary_lint());
  // A `quint-verify` that is there and cannot be read stops the command.
  write(tree.root(), "quint-verify", "");
  let output = qnt_spec_lint(tree.root());
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert!(!output.status.success() && stderr.contains("quint-verify: "), "{stderr}");
}

/// The other rules of `0.2.x` hold for a part.
#[test]
fn a_part_follows_the_other_rules() {
  for (from, to, error) in [
    ("action step: bool", "action move: bool", "required-declaration: the module has no `action step: bool`"),
    ("action init: bool", "action start: bool", "required-declaration: the module has no `action init: bool`"),
    ("module task_slot_cancel_impl", "module other", "module-name: module `other` does not have the name of its file"),
    (KEPT, "true", "contract: `val invariant` does not join `contractHolds(...)`"),
    ("  // fraktor-added: any", "  // any", "provenance: "),
  ] {
    let tree = Tree::new();
    tree.replace(PART, from, to);
    let said = tree.lint();
    assert!(said.len() == 1 && said[0].starts_with(error), "{error}: {said:#?}");
  }
}
