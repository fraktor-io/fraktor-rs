// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the budget of an expectation on [`ExpectationBudget`] (#3780). A unit of the spec is one
//! millisecond.

use fraktor_persistence_domain::ExpectationBudget;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{pick, run_mbt, Walks};

const SPEC: &str = "../../persistence/domain/specs/boundary/expectation_budget_boundary.qnt";
const UNIT: u64 = ExpectationBudget::LEAST_INTERVAL;

/// What the budget tells the expectation.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  wait: u64,
  used_up: bool,
}

struct Budget {
  budget: ExpectationBudget,
}

impl Budget {
  fn new() -> Self {
    Self { budget: ExpectationBudget::new(0, UNIT) }
  }
}

impl ReplayDriver for Budget {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &[] }
  }

  /// A broken version makes the call of the sound one.
  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.budget = match step.action_taken() {
      | "init" => Self::new().budget,
      | "begin" => ExpectationBudget::new(pick::<u64>(step, "limit") * UNIT, pick::<u64>(step, "interval") * UNIT),
      | "mutantKeepsAnIntervalOfZero" => ExpectationBudget::new(2 * UNIT, 0),
      | "turn" => self.budget.after_turn(pick::<u64>(step, "took") * UNIT),
      | "mutantChargesAllTheWork" | "mutantChargesNoWork" => self.budget.after_turn(4 * UNIT),
      | "mutantChargesAWholeInterval" => self.budget.after_turn(0),
      | other => panic!("unknown action {other}"),
    };
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let wait = self.budget.next_wait();
    assert_eq!(wait % UNIT, 0, "a wait of whole units");
    Ok(Observed { wait: wait / UNIT, used_up: self.budget.is_used_up() })
  }
}

impl Driver for Budget {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Budget> for Observed {
  fn from_driver(driver: &Budget) -> QuintResult<Self> {
    driver.observe_state()
  }
}

fn follow(step: &str) -> Result<usize, String> {
  run_mbt(SPEC, &Walks { step, count: 60, steps: 15 }, Budget::new())
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn expectation_budget_matches_quint_spec() {
  let states = follow("step").unwrap_or_else(|difference| panic!("{difference}"));
  assert!(states > 300, "replayed only {states} states");
}

/// A wrong cost shows in the same step, or in a later one when less than an interval is left.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn expectation_budget_leaves_each_broken_spec_where_it_differs() {
  const LATER: &[&str] = &[" turn.", " mutant"];
  let versions: [(&str, &[&str], &[&str]); 4] = [
    ("mutantChargesAllTheWork", LATER, &["wait: expected ", "usedUp: expected true, got false"]),
    ("mutantChargesAWholeInterval", LATER, &["wait: expected ", "usedUp: expected true, got false"]),
    ("mutantChargesNoWork", LATER, &["wait: expected ", "usedUp: expected false, got true"]),
    ("mutantKeepsAnIntervalOfZero", &[" mutantKeepsAnIntervalOfZero."], &["wait: expected 0, got 1"]),
  ];
  for (broken, actions, answers) in versions {
    let difference = follow(&format!("{broken}Step")).expect_err(broken);
    let named = |names: &[&str]| names.iter().any(|name| difference.contains(name));
    assert!(named(actions) && named(answers), "{broken} differs elsewhere: {difference}");
  }
}
