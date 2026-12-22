// SPDX-License-Identifier: Apache-2.0
//! Replays every case of `tools/xtask/specs/lean_layout.qnt` through the decisions `xtask
//! lean-layout` runs (#2224).

use std::{cell::RefCell, rc::Rc};

use check_domain::lean_layout::{file_verdict, judge_target, passes, Directories, FileVerdict, TargetVerdict};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const TARGET_CASES: usize = 240;
const FILE_CASES: usize = 12;
const CASES: usize = 256;
const DECLARED: [&str; 5] = ["", "product", "tooling", "examples", "other"];
const SRC_DIRS: [&str; 6] = ["product", "tooling/ledger-domain", "examples", "", "products", "product/../tooling"];
const GROUPED: Directories<'static> = Directories { product: "product", tooling: "tooling", examples: "examples" };
const UNGROUPED: Directories<'static> = Directories { product: "", tooling: "", examples: "" };

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
  /// Every group may live anywhere, as if the directory table were never filled in.
  BlankDirectories,
  /// A second owner of a file is not counted.
  SecondOwnerIgnored,
  /// The number of targets a run found is not looked at.
  EmptyRunAccepted,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Input {
  kind:         String,
  product:      bool,
  examples:     bool,
  tooling:      bool,
  group:        String,
  src_dir:      String,
  owners:       u32,
  library_root: bool,
  listed:       bool,
  targets:      u32,
  faults:       u32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct View {
  index:  usize,
  input:  Input,
  result: String,
}

fn case_at(index: usize) -> Input {
  let blank = Input::default();
  if index < TARGET_CASES {
    return Input {
      kind: "target".into(),
      product: index % 2 == 1,
      examples: index / 2 % 2 == 1,
      tooling: index / 4 % 2 == 1,
      group: DECLARED[index / 8 % 5].into(),
      src_dir: SRC_DIRS[index / 40].into(),
      ..blank
    };
  }
  let file = index - TARGET_CASES;
  if file < FILE_CASES {
    return Input {
      kind: "file".into(),
      owners: file as u32 % 3,
      library_root: file / 3 % 2 == 1,
      listed: file / 6 == 1,
      ..blank
    };
  }
  let run = (file - FILE_CASES) as u32;
  Input { kind: "run".into(), targets: run % 2, faults: run / 2, ..blank }
}

fn target_result(input: &Input, dirs: Directories<'_>) -> &'static str {
  let rust_paths =
    [(input.product, "crates/a/src/x.rs"), (input.examples, "examples/src/y.rs"), (input.tooling, "tools/z/src/*")];
  let named = rust_paths.into_iter().filter(|(named, _)| *named).map(|(_, path)| path);
  let group = (!input.group.is_empty()).then_some(input.group.as_str());
  match judge_target(named, group, &input.src_dir, dirs) {
    | TargetVerdict::Placed(_) => "placed",
    | TargetVerdict::MixedGroups => "mixed-groups",
    | TargetVerdict::MissingGroup => "missing-group",
    | TargetVerdict::UnknownGroup => "unknown-group",
    | TargetVerdict::RedundantGroup => "redundant-group",
    | TargetVerdict::WrongDirectory(_) => "wrong-directory",
  }
}

fn file_result(owners: u32, input: &Input) -> &'static str {
  match file_verdict(owners, input.library_root, input.listed) {
    | FileVerdict::Owned => "owned",
    | FileVerdict::Shared => "shared",
    | FileVerdict::Unlisted => "unlisted",
    | FileVerdict::NoOwner => "no-owner",
    | FileVerdict::SeveralOwners => "several-owners",
  }
}

fn evaluate(input: &Input, fault: Option<Fault>) -> &'static str {
  match input.kind.as_str() {
    | "target" => target_result(input, if fault == Some(Fault::BlankDirectories) { UNGROUPED } else { GROUPED }),
    | "file" => {
      let owners = if fault == Some(Fault::SecondOwnerIgnored) { input.owners.min(1) } else { input.owners };
      file_result(owners, input)
    },
    | _ => {
      let targets = if fault == Some(Fault::EmptyRunAccepted) { input.targets.max(1) } else { input.targets };
      if passes(targets, input.faults) {
        "pass"
      } else {
        "fail"
      }
    },
  }
}

struct Replay {
  observations: Rc<RefCell<Vec<View>>>,
  fault:        Option<Fault>,
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.observations.borrow().last().unwrap().clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn step(&mut self, _step: &Step) -> Result<()> {
    let index = self.observations.borrow().len();
    let input = case_at(index);
    let result = evaluate(&input, self.fault).to_owned();
    self.observations.borrow_mut().push(View { index, input, result });
    Ok(())
  }
}

fn replay(fault: Option<Fault>) -> (Result<()>, Vec<View>) {
  let observations = Rc::new(RefCell::new(Vec::new()));
  let result = run_test(Replay { observations: Rc::clone(&observations), fault }, Config {
    test_name:  format!("lean layout {fault:?}"),
    gen_config: RunConfig {
      spec:        "specs/lean_layout.qnt".into(),
      main:        None,
      init:        Some("first".into()),
      step:        None,
      max_samples: Some(1),
      max_steps:   Some(CASES - 1),
      seed:        "0x2224".into(),
    },
  });
  let observations = observations.borrow().clone();
  (result, observations)
}

fn first_divergence(fault: Fault) -> View {
  let (result, observations) = replay(Some(fault));
  let error = result.expect_err("the replay must reach the case the fault changes");
  assert!(error.to_string().contains("State invariant failed"), "{fault:?} result divergence: {error:#}");
  observations.last().unwrap().clone()
}

#[test]
fn replays_every_lean_layout_case() {
  let (result, observations) = replay(None);
  result.unwrap();
  assert_eq!(observations.len(), CASES);
}

#[test]
fn rejects_a_blank_directory_table() {
  let view = first_divergence(Fault::BlankDirectories);
  assert_eq!(view.index, 2, "examples target in product/");
  assert_eq!(view.result, "placed", "step 2 result accepted instead of wrong-directory");
}

#[test]
fn rejects_ignoring_a_second_owner() {
  let view = first_divergence(Fault::SecondOwnerIgnored);
  assert_eq!(view.index, TARGET_CASES + 2, "file with two owners");
  assert_eq!(view.result, "owned", "step 242 result accepted instead of several-owners");
}

#[test]
fn rejects_accepting_an_empty_run() {
  let view = first_divergence(Fault::EmptyRunAccepted);
  assert_eq!(view.index, TARGET_CASES + FILE_CASES, "run without targets");
  assert_eq!(view.result, "pass", "step 252 result accepted instead of fail");
}
