// SPDX-License-Identifier: Apache-2.0
//! Replays every case of `tools/xtask/specs/light_check.qnt` through the decisions `xtask
//! light-check` runs (#2363).

use std::{cell::RefCell, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use xtask_domain::light_check::{file_role, place, reach, Placement, Reach};

const PLACE_CASES: usize = 16;
const CASES: usize = 32;
/// A role of the spec and a path that has it, among `TESTS`.
const ROLES: [(&str, &str); 4] = [
  ("test-target", "tests/group/part.rs"),
  ("source", "src/lib.rs"),
  ("test-support", "tests/common/mod.rs"),
  ("other", "Cargo.toml"),
];
const TESTS: [(&str, &str); 2] = [("one", "tests/one.rs"), ("group", "tests/group/main.rs")];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
  /// A check is left out for its cost although no CI job runs it.
  LocalOnlyLeftOut,
  /// A check is left to a job that CI does not start for a documentation-only change.
  DocsOnlyLeftOut,
  /// A changed file under `tests/` that no target owns is dropped instead of reported.
  SupportDropped,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Input {
  kind: String,
  touched: bool,
  light: bool,
  in_ci: bool,
  docs_only: bool,
  role: String,
  lib: bool,
  bins: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct View {
  index: usize,
  input: Input,
  result: String,
}

fn case_at(index: usize) -> Input {
  if index < PLACE_CASES {
    return Input {
      kind: "place".into(),
      touched: index % 2 == 1,
      light: index / 2 % 2 == 1,
      in_ci: index / 4 % 2 == 1,
      docs_only: index / 8 == 1,
      ..Input::default()
    };
  }
  let file = index - PLACE_CASES;
  Input {
    kind: "reach".into(),
    role: ROLES[file / 4].0.into(),
    lib: file % 2 == 1,
    bins: file / 2 % 2 == 1,
    ..Input::default()
  }
}

fn placed(input: &Input, fault: Option<Fault>) -> &'static str {
  let in_ci = input.in_ci || fault == Some(Fault::LocalOnlyLeftOut);
  let docs_only = input.docs_only && fault != Some(Fault::DocsOnlyLeftOut);
  match place(input.touched, input.light, in_ci, docs_only) {
    | Placement::Run => "run",
    | Placement::LeaveToCi => "leave-to-ci",
    | Placement::Unaffected => "unaffected",
  }
}

fn reached(input: &Input, fault: Option<Fault>) -> &'static str {
  let path = ROLES.iter().find(|(role, _)| *role == input.role).unwrap().1;
  match reach(file_role(path, &TESTS).0, input.lib, input.bins) {
    | Reach::Target => "target",
    | Reach::Unit { lib: true, bins: true } => "lib+bins",
    | Reach::Unit { lib: true, .. } => "lib",
    | Reach::Unit { .. } => "bins",
    | Reach::Unresolved if fault == Some(Fault::SupportDropped) => "nothing",
    | Reach::Unresolved => "unresolved",
    | Reach::Nothing => "nothing",
  }
}

struct Replay {
  observations: Rc<RefCell<Vec<View>>>,
  fault: Option<Fault>,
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
    let result = if input.kind == "place" { placed(&input, self.fault) } else { reached(&input, self.fault) };
    self.observations.borrow_mut().push(View { index, input, result: result.to_owned() });
    Ok(())
  }
}

fn replay(fault: Option<Fault>) -> (Result<()>, Vec<View>) {
  let observations = Rc::new(RefCell::new(Vec::new()));
  let result = run_test(
    Replay { observations: Rc::clone(&observations), fault },
    Config {
      test_name: format!("light check {fault:?}"),
      gen_config: RunConfig {
        spec: "specs/light_check.qnt".into(),
        main: None,
        init: Some("first".into()),
        step: None,
        max_samples: Some(1),
        max_steps: Some(CASES - 1),
        seed: "0x2363".into(),
      },
    },
  );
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
fn replays_every_light_check_case() {
  let (result, observations) = replay(None);
  result.unwrap();
  assert_eq!(observations.len(), CASES);
}

#[test]
fn rejects_leaving_out_a_check_no_ci_job_runs() {
  let view = first_divergence(Fault::LocalOnlyLeftOut);
  assert_eq!(view.index, 1, "a touched heavy check without a CI job");
  assert_eq!(view.result, "leave-to-ci", "step 1 result left out instead of run");
}

#[test]
fn rejects_leaving_a_check_to_a_job_a_docs_only_change_skips() {
  let view = first_divergence(Fault::DocsOnlyLeftOut);
  assert_eq!(view.index, 13, "a touched heavy check of a documentation-only change");
  assert_eq!(view.result, "leave-to-ci", "step 13 result left out instead of run");
}

#[test]
fn rejects_dropping_a_shared_test_file() {
  let view = first_divergence(Fault::SupportDropped);
  assert_eq!(view.index, PLACE_CASES + 8, "a changed file under tests/ that no target owns");
  assert_eq!(view.result, "nothing", "step 24 result dropped instead of unresolved");
}
