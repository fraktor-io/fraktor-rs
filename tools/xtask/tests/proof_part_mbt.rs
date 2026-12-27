// SPDX-License-Identifier: Apache-2.0
//! Live `quint-connect` and hash-verified `FRAKTOR_MBT_MODE=cache` replay of
//! `tools/xtask/specs/boundary/proof_part_boundary.qnt` on the commands `xtask qnt-spec-lint` and
//! `xtask spec-kind` (#3212).
//!
//! At each step the driver writes the registrations and the texts of the call to a repository on
//! disk, runs both commands on it, and reads the rule that each of them names. A negative control
//! gives one command a tree on which it answers as one without the rule, or with a rule too many,
//! would, and names the step, the command and the two answers at which the replay stops.

use std::{cell::RefCell, collections::BTreeSet, fs, path::Path, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Map, Value};
use workflow_verify::xtask_cli;

#[path = "spec_kind/itf_cache_replay.rs"]
#[expect(
  dead_code,
  reason = "every argument of this spec is a constructor, so the `json_*` readers serve other replays"
)]
mod itf_cache_replay;
use itf_cache_replay::{replay_cached_entry, ReplayMode};

#[path = "spec_kind/repository.rs"]
mod repository;
use repository::write;

#[path = "spec_kind/proof_part_tree.rs"]
mod proof_part_tree;
use proof_part_tree::{Tree, IMPORT, OTHER, PARENT, PARENT_ENTRY, PART, PART_ENTRY, RULES};

const SPEC: &str = "specs/boundary/proof_part_boundary.qnt";
const MAIN: &str = "proof_part_boundary";
const SEED: &str = "0x3212";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 5] =
  [("eligibleTest", 3), ("entryTest", 9), ("parentTest", 8), ("sourceTest", 6), ("firstRuleTest", 9)];
/// What each answer but `Eligible` says.
const MESSAGES: [(&str, &str); 12] = [
  ("EntryNotSole", "quint-verify/task_slot_cancel_impl.json is not the one entry for "),
  ("ParentMalformed", "`proof_part_of` has to be the normalized path of a `.qnt` file"),
  ("ParentMissing", "its parent `crates/actor/kernel/specs/impl/gone_impl.qnt` does not exist"),
  ("ParentItself", "`proof_part_of` names the spec itself"),
  ("StepsNotOne", "`max_steps` has to be 1, not "),
  ("FullStepsNotOne", "`full_max_steps` has to be 1, not "),
  ("ParentEntryNotSole", "quint-verify/task_slot_impl.json is not the one entry for "),
  ("ParentIsPart", "its parent `crates/actor/kernel/specs/impl/task_slot_impl.qnt` is a proof part itself"),
  ("NotImpl", "it and its parent `crates/actor/kernel/specs/impl/task_slot_impl.qnt` are not both `impl` specs"),
  ("OwnDeclaration", "it declares `"),
  ("ParentNotImported", "it does not import its parent "),
  ("ForeignState", "it imports `var x` of `crates/actor/kernel/specs/impl/task_slot_third_impl.qnt`"),
];

/// What a command under test does wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// `qnt-spec-lint` accepts a part that takes more than one step.
  LintAcceptsTwoSteps,
  /// `spec-kind` accepts a part with a `var` or a `run`.
  KindAcceptsOwnDeclaration,
  /// `qnt-spec-lint` asks for `full_max_steps`.
  LintRejectsAbsentFullSteps,
  /// `spec-kind` rejects a state that the parent imports as well.
  KindRejectsSharedState,
}

/// The name of a constructor.
fn tag<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<String, D::Error> {
  #[derive(Deserialize)]
  struct Constructor {
    tag: String,
  }
  Constructor::deserialize(from).map(|constructor| constructor.tag)
}

/// `Facts` of the model, each by the name of its constructor.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Facts {
  part_entry:     String,
  named:          String,
  max_steps:      String,
  full_max_steps: String,
  parent_entry:   String,
  part_header:    String,
  parent_header:  String,
  own:            String,
  parent_import:  String,
  third:          String,
}

impl Facts {
  /// `constructor` reads a field by its name in the model.
  fn read(constructor: impl Fn(&str) -> std::result::Result<String, String>) -> std::result::Result<Self, String> {
    Ok(Self {
      part_entry:     constructor("partEntry")?,
      named:          constructor("named")?,
      max_steps:      constructor("maxSteps")?,
      full_max_steps: constructor("fullMaxSteps")?,
      parent_entry:   constructor("parentEntry")?,
      part_header:    constructor("partHeader")?,
      parent_header:  constructor("parentHeader")?,
      own:            constructor("own")?,
      parent_import:  constructor("parentImport")?,
      third:          constructor("third")?,
    })
  }

  /// The example of section 4.4, as in the first state of the model.
  fn example() -> Self {
    Self {
      part_entry:     "UnderItsName".into(),
      named:          "AnotherSpec".into(),
      max_steps:      "One".into(),
      full_max_steps: "One".into(),
      parent_entry:   "Whole".into(),
      part_header:    "Impl".into(),
      parent_header:  "Impl".into(),
      own:            "NoOwn".into(),
      parent_import:  "Direct".into(),
      third:          "NoThird".into(),
    }
  }

  /// The facts that the two commands answer on, `qnt-spec-lint` first.
  fn for_commands(&self, fault: Option<Fault>) -> (Self, Self) {
    let (mut lint, mut kind) = (self.clone(), self.clone());
    let swap = |field: &mut String, from: &str, to: &str| {
      if field == from {
        *field = to.to_owned();
      }
    };
    match fault {
      | Some(Fault::LintAcceptsTwoSteps) => swap(&mut lint.max_steps, "Other", "One"),
      | Some(Fault::KindAcceptsOwnDeclaration) => kind.own = "NoOwn".to_owned(),
      | Some(Fault::LintRejectsAbsentFullSteps) => swap(&mut lint.full_max_steps, "Absent", "Other"),
      | Some(Fault::KindRejectsSharedState) => swap(&mut kind.third, "SharedThird", "ForeignThird"),
      | None => {},
    }
    (lint, kind)
  }

  /// A tree with these facts: the example, with one change for each fact that differs from it.
  fn tree(&self) -> Tree {
    let tree = Tree::of(xtask_cli);
    self.write_sources(&tree);
    self.write_entries(&tree);
    tree
  }

  fn write_sources(&self, tree: &Tree) {
    set_header(tree, PART, &self.part_header);
    set_header(tree, PARENT, &self.parent_header);
    match self.own.as_str() {
      | "NoOwn" => {},
      | "OwnVar" => declare(tree, PART, "var own: int"),
      | "OwnRun" => declare(tree, PART, "run ownTest = init"),
      | other => panic!("unknown declaration `{other}`"),
    }
    match self.parent_import.as_str() {
      | "Direct" => {},
      | "ThroughAnother" => {
        tree.replace(PART, "\"./task_slot_impl\"", "\"./task_slot_other_impl\"");
        write(tree.root(), OTHER, &format!("module task_slot_impl {{\n{IMPORT}}}\n"));
      },
      | "NoImport" => tree.replace(PART, IMPORT, ""),
      | other => panic!("unknown import `{other}`"),
    }
    let importers: &[&str] = match self.third.as_str() {
      | "NoThird" => return,
      | "SharedThird" => &[PART, PARENT],
      | "ForeignThird" => &[PART],
      | other => panic!("unknown third file `{other}`"),
    };
    let third = "crates/actor/kernel/specs/impl/task_slot_third_impl.qnt";
    write(tree.root(), third, "module task_slot_third_impl {\n  var x: int\n}\n");
    for importer in importers {
      declare(tree, importer, "import task_slot_third_impl as third from \"./task_slot_third_impl\"");
    }
  }

  fn write_entries(&self, tree: &Tree) {
    let named = match self.named.as_str() {
      | "AnotherSpec" => PARENT,
      | "NoPath" => "./crates/actor/kernel/specs/impl/task_slot_impl.qnt",
      | "Gone" => "crates/actor/kernel/specs/impl/gone_impl.qnt",
      | "Itself" => PART,
      | other => panic!("unknown parent `{other}`"),
    };
    tree.set(PART_ENTRY, "proof_part_of", json!(named));
    for (field, steps) in [("max_steps", &self.max_steps), ("full_max_steps", &self.full_max_steps)] {
      match steps.as_str() {
        | "One" => tree.set(PART_ENTRY, field, json!(1)),
        | "Other" => tree.set(PART_ENTRY, field, json!(2)),
        | "Absent" => tree.unset(PART_ENTRY, field),
        | other => panic!("unknown steps `{other}`"),
      }
    }
    match self.parent_entry.as_str() {
      | "Whole" => {},
      | "PartItself" => tree.set(PARENT_ENTRY, "proof_part_of", json!(RULES)),
      | "Unregistered" => tree.remove(PARENT_ENTRY),
      | "ParentUnderOtherName" => move_entry(tree, PARENT_ENTRY, "quint-verify/other_parent.json"),
      | "ParentTwice" => copy_entry(tree, PARENT_ENTRY, "quint-verify/other_parent.json"),
      | other => panic!("unknown entry of the parent `{other}`"),
    }
    match self.part_entry.as_str() {
      | "UnderItsName" => {},
      | "UnderOtherName" => move_entry(tree, PART_ENTRY, "quint-verify/other_part.json"),
      | "Twice" => copy_entry(tree, PART_ENTRY, "quint-verify/other_part.json"),
      | other => panic!("unknown entry of the part `{other}`"),
    }
  }
}

fn set_header(tree: &Tree, path: &str, header: &str) {
  let line = match header {
    | "Impl" => return,
    | "Boundary" => "// spec-kind: boundary\n",
    | "Interface" => "// spec-kind: interface\n",
    | "Undeclared" => "",
    | other => panic!("unknown header `{other}`"),
  };
  tree.replace(path, "// spec-kind: impl\n", line);
}

/// Adds a line at the top of the module.
fn declare(tree: &Tree, path: &str, line: &str) {
  let name = path.rsplit('/').next().and_then(|file| file.strip_suffix(".qnt")).unwrap();
  let module = format!("module {name} {{\n");
  tree.replace(path, &module, &format!("{module}  {line}\n"));
}

fn move_entry(tree: &Tree, from: &str, to: &str) {
  copy_entry(tree, from, to);
  tree.remove(from);
}

fn copy_entry(tree: &Tree, from: &str, to: &str) {
  fs::copy(tree.root().join(from), tree.root().join(to)).unwrap();
}

/// The answer of a command, by the name that the model gives it. `errors` are the ones on the part,
/// and `prefix` begins the one that names a broken rule.
fn answer(errors: &[String], prefix: &str) -> String {
  if errors.is_empty() {
    return "Eligible".to_owned();
  }
  let said: Vec<&str> = errors.iter().filter_map(|error| error.strip_prefix(prefix)).collect();
  let named = |rest: &str| MESSAGES.iter().find(|(_, message)| rest.starts_with(message)).map(|(name, _)| *name);
  match said.as_slice() {
    | [rest] => named(rest).unwrap_or_else(|| panic!("unknown rule: {rest}")).to_owned(),
    | _ => panic!("the errors have not one `{prefix}`: {errors:#?}"),
  }
}

/// What the commands answer. The model state also holds what they were asked.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Answers {
  #[serde(deserialize_with = "tag")]
  lint: String,
  #[serde(deserialize_with = "tag")]
  kind: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct View {
  seen: Answers,
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  fault: Option<Fault>,
  view:  View,
  log:   Log,
}

impl Replay {
  /// `constructor` reads an argument of the action by its name.
  fn call(
    &mut self,
    action: &str,
    constructor: impl Fn(&str) -> std::result::Result<String, String>,
  ) -> std::result::Result<View, String> {
    let facts = match action {
      | "Init" => Facts::example(),
      | "Judge" => Facts::read(constructor)?,
      | other => return Err(format!("unknown action `{other}`")),
    };
    let (lint, kind) = facts.for_commands(self.fault);
    let tree = kind.tree();
    let kind = answer(&tree.kind(), "PROOF_PART: ");
    // `spec-kind --proof-part`, which `scripts/quint-check-specs.sh` asks, answers as `spec-kind`.
    let one = match tree.verdict() {
      | Ok(verdict) if verdict == "proof-part" => vec![],
      | Ok(verdict) => panic!("a registered part is `{verdict}`"),
      | Err(broken) => vec![broken],
    };
    assert_eq!(answer(&one, ""), kind, "{action}: `spec-kind --proof-part` and `spec-kind` differ");
    self.view.seen = Answers { lint: answer(&lint.tree().lint(), "proof-part: "), kind };
    self.log.borrow_mut().push((action.to_owned(), self.view.clone()));
    Ok(self.view.clone())
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view.clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let constructor = |name: &str| {
      let pick = step.nondet_picks.get(name).cloned().ok_or_else(|| format!("no argument `{name}`"))?;
      tag(pick).map_err(|err| format!("{name}: {err}"))
    };
    self.call(&step.action_taken, constructor).unwrap_or_else(|err| panic!("{}: {err}", step.action_taken));
    Ok(())
  }
}

fn call_json(replay: &mut Replay, action: &str, fields: &Map<String, Value>) -> std::result::Result<View, String> {
  replay.call(action, |name| {
    let field = fields.get(name).ok_or_else(|| format!("no argument `{name}`"))?;
    tag(field).map_err(|err| format!("{name}: {err}"))
  })
}

/// Replays one named run, or random walks for `init`.
fn replay(name: &str, fault: Option<Fault>) -> (std::result::Result<(), String>, Vec<(String, View)>) {
  let log = Log::default();
  let mut driver = Replay { fault, view: View::default(), log: Rc::clone(&log) };
  let test_name = format!("{MAIN} {name} {fault:?}");
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
  let result = match (ReplayMode::from_env().unwrap(), name) {
    | (ReplayMode::Cache, _) => {
      let directory = Path::new(env!("CARGO_MANIFEST_DIR"));
      replay_cached_entry(directory, &format!("{MAIN}/{name}"), |action, fields| call_json(&mut driver, action, fields))
    },
    | (ReplayMode::Live, "init") => run_test(driver, Config {
      test_name,
      gen_config: RunConfig {
        spec,
        main,
        init: Some("init".into()),
        step: Some("step".into()),
        max_samples: Some(10),
        max_steps: Some(8),
        seed,
      },
    })
    .map_err(|err| format!("{err:#}")),
    | (ReplayMode::Live, _) => run_test(driver, Config {
      test_name,
      gen_config: TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed },
    })
    .map_err(|err| format!("{err:#}")),
  };
  let log = log.borrow().clone();
  (result, log)
}

/// Where a replay stops: the step, the call, and each command as `(name, model, command)`.
#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step:     usize,
  action:   String,
  commands: Vec<(&'static str, String, String)>,
}

fn divergence(run: &str, fault: Fault) -> Divergence {
  let (clean, wanted) = replay(run, None);
  clean.unwrap_or_else(|err| panic!("{run} must pass without a fault: {err}"));
  let (result, log) = replay(run, Some(fault));
  let error = result.expect_err("a command with the fault must not match the model");
  assert!(error.to_ascii_lowercase().contains("state invariant failed"), "{fault:?} on {run}: {error}");
  let step = log.len() - 1;
  let (action, got) = log[step].clone();
  let model = wanted[step].1.clone();
  let mut commands = vec![("lint", model.seen.lint, got.seen.lint), ("kind", model.seen.kind, got.seen.kind)];
  commands.retain(|(_, model, command)| model != command);
  Divergence { step, action, commands }
}

fn diverges(step: usize, command: &'static str, model: &str, said: &str) -> Divergence {
  Divergence { step, action: "Judge".into(), commands: vec![(command, model.into(), said.into())] }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_every_run_and_random_walks() {
  let mut answers = BTreeSet::new();
  for (run, states) in RUNS {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|err| panic!("{run}: {err}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
    answers.extend(log.into_iter().map(|(_, view)| (view.seen.lint, view.seen.kind)));
  }
  let all = MESSAGES.iter().map(|(name, _)| *name).chain(["Eligible"]);
  assert_eq!(answers, all.map(|name| (name.to_owned(), name.to_owned())).collect(), "an answer is never replayed");
  let (result, log) = replay("init", None);
  result.unwrap_or_else(|err| panic!("random walks: {err}"));
  assert!(log.len() >= 80, "the walks have {} states", log.len());
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn lint_accepts_two_steps_diverges() {
  let expected = diverges(6, "lint", "StepsNotOne", "Eligible");
  assert_eq!(divergence("entryTest", Fault::LintAcceptsTwoSteps), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn kind_accepts_own_declaration_diverges() {
  let expected = diverges(1, "kind", "OwnDeclaration", "Eligible");
  assert_eq!(divergence("sourceTest", Fault::KindAcceptsOwnDeclaration), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn lint_rejects_absent_full_steps_diverges() {
  let expected = diverges(1, "lint", "Eligible", "FullStepsNotOne");
  assert_eq!(divergence("eligibleTest", Fault::LintRejectsAbsentFullSteps), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn kind_rejects_shared_state_diverges() {
  let expected = diverges(2, "kind", "Eligible", "ForeignState");
  assert_eq!(divergence("eligibleTest", Fault::KindRejectsSharedState), expected);
}
