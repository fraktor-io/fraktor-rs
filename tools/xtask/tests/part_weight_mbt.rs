// SPDX-License-Identifier: Apache-2.0
//! Replays `tools/xtask/specs/boundary/part_weight_boundary.qnt` on
//! `check_domain::matrix_plan::weight`, which gives every part of the three planned matrices its
//! weight. A negative control takes one rule away.

use std::{cell::RefCell, rc::Rc};

use check_domain::matrix_plan::{weight, Cost};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "specs/boundary/part_weight_boundary.qnt";
const MAIN: &str = "part_weight_boundary";
const RUN: &str = "everyKindOfPartTest";
const SEED: &str = "0x2177";

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
struct Part {
  base:    u64,
  longest: u64,
  test:    u64,
  tests:   u64,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
struct Weighed {
  part:    Part,
  seconds: u64,
}

#[derive(Debug, Deserialize, Eq, PartialEq)]
struct View {
  weighed: Weighed,
}

/// A rule that the weight under test does not have.
#[derive(Clone, Copy, Debug)]
enum Fault {
  LongestTestIgnored,
  RoundedDown,
}

type Log = Rc<RefCell<Vec<Weighed>>>;

struct Replay {
  fault:   Option<Fault>,
  weighed: Weighed,
  log:     Log,
}

impl Replay {
  fn weigh_part(&mut self, part: Part) {
    let Part { base, longest, test, tests } = part;
    let seconds = match self.fault {
      | None => weight(Cost { base, longest, test }, tests),
      | Some(Fault::LongestTestIgnored) => weight(Cost { base, longest: 0, test }, tests),
      | Some(Fault::RoundedDown) => weight(Cost { base, longest: longest.max(test * tests / 100), test: 0 }, tests),
    };
    self.weighed = Weighed { part, seconds };
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(Self { weighed: driver.weighed })
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    match step.action_taken.as_str() {
      | "Init" => self.weighed = Weighed::default(),
      | "WeighPart" => {
        let part = step.nondet_picks.get("part").cloned().expect("`WeighPart` has a part");
        self.weigh_part(Part::deserialize(part)?);
      },
      | other => panic!("unknown action `{other}`"),
    }
    self.log.borrow_mut().push(self.weighed);
    Ok(())
  }
}

/// Replays the named run, or random walks for `init`.
fn replay(name: &str, fault: Option<Fault>) -> (Result<()>, Vec<Weighed>) {
  let log = Log::default();
  let driver = Replay { fault, weighed: Weighed::default(), log: Rc::clone(&log) };
  let test_name = format!("{MAIN} {name} {fault:?}");
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
  let result = if name == "init" {
    let gen_config = RunConfig {
      spec,
      main,
      init: Some("init".into()),
      step: Some("step".into()),
      max_samples: Some(4),
      max_steps: Some(20),
      seed,
    };
    run_test(driver, Config { test_name, gen_config })
  } else {
    let gen_config = TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed };
    run_test(driver, Config { test_name, gen_config })
  };
  let log = log.borrow().clone();
  (result, log)
}

/// The step at which the replay stops under `fault`, with the seconds of the model and those of the
/// driver.
fn divergence(fault: Fault) -> (usize, u64, u64) {
  let (clean, wanted) = replay(RUN, None);
  clean.unwrap_or_else(|err| panic!("{RUN} must pass without a fault: {err:#}"));
  let (result, log) = replay(RUN, Some(fault));
  let error = result.expect_err("a weight without the rule must not match the model");
  assert!(error.to_string().contains("State invariant failed"), "{fault:?}: {error:#}");
  let step = log.len() - 1;
  (step, wanted[step].seconds, log[step].seconds)
}

#[test]
fn replays_every_kind_of_part_and_random_walks() {
  let (result, log) = replay(RUN, None);
  result.unwrap_or_else(|err| panic!("{RUN}: {err:#}"));
  let seconds: Vec<u64> = log.iter().map(|weighed| weighed.seconds).collect();
  assert_eq!(seconds, [0, 509, 262, 228, 7, 8, 2, 19, 0]);

  let (result, log) = replay("init", None);
  result.unwrap_or_else(|err| panic!("random walks: {err:#}"));
  assert_eq!(log.len(), 4 * 21);
  for decides in [true, false] {
    let long = |part: Part| part.longest > (part.test * part.tests).div_ceil(100);
    assert!(log.iter().any(|weighed| long(weighed.part) == decides), "the longest test decides: {decides}");
  }
}

#[test]
fn accept_a_part_without_its_longest_test_diverges() {
  assert_eq!(divergence(Fault::LongestTestIgnored), (2, 262, 228));
}

#[test]
fn accept_a_weight_rounded_down_diverges() {
  assert_eq!(divergence(Fault::RoundedDown), (5, 8, 7));
}
