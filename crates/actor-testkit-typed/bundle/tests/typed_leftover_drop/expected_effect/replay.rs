// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `specs/boundary/behavior_test_kit_expect_effect_drop_boundary.qnt` against a real
//! `BehaviorTestKit`.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;

use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use super::super::replay_trail::{differences_after, Compared, Differences, Fields, Trail};
use super::stage::{Answer, Method, Stage, Verdict};

const SPEC: &str = "specs/boundary/behavior_test_kit_expect_effect_drop_boundary.qnt";
const MAIN: &str = "behavior_test_kit_expect_effect_drop_boundary";
const SEED: &str = "0x3993";
const WALKS: (usize, usize) = (100, 8);
/// Enough walks for each call and each answer to come in one of them.
const WALKS_WITH_A_MUTANT: (usize, usize) = (50, 3);

/// What the test has seen of the kit so far.
#[derive(Clone, Debug, Deserialize)]
#[serde(from = "Model")]
struct Observed {
  has_more: bool,
  dropped: usize,
  verdict: Verdict,
  test_goes_on: bool,
}

/// The state of the model. The test sees of the `kept` effects only whether there is one.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
  kept: usize,
  dropped: usize,
  verdict: Verdict,
  test_goes_on: bool,
}

/// Whether the test can go on with another kit.
pub(super) fn another_kit_runs() -> bool {
  let mut other = BehaviorTestKit::new(Behaviors::receive(|ctx: &mut dyn ActorContext<u8>, message| {
    ctx.self_ref().tell(message + 1);
    Behaviors::same()
  }));
  other.run(1);
  other.self_inbox().receive_message() == 2
}

impl From<Model> for Observed {
  fn from(model: Model) -> Self {
    let Model { kept, dropped, verdict, test_goes_on } = model;
    Self { has_more: kept > 0, dropped, verdict, test_goes_on }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("hasMore", self.has_more.to_string()),
      ("dropped", self.dropped.to_string()),
      ("verdict", format!("{:?}", self.verdict)),
      ("testGoesOn", self.test_goes_on.to_string()),
    ]
  }
}

/// The calls that the walks took while the kit had an effect.
type Taken = BTreeSet<(Method, Answer)>;

struct KitDriver {
  stage: Option<Stage>,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

impl KitDriver {
  fn stage(&mut self) -> &mut Stage {
    self.stage.as_mut().expect("the walk has made the kit")
  }

  fn check(&mut self, method: Method, answer: Answer) {
    if self.stage().has_more() {
      self.taken.borrow_mut().insert((method, answer));
    }
    self.stage().expect(method, answer);
  }
}

/// The value that the model has picked for `name`.
fn picked<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for KitDriver {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => self.stage = Some(Stage::new()),
      | "record" | "recordFirst" => self.stage().record(),
      | "check" | "mutantDropHidesFailure" | "mutantEffectLeaks" => {
        self.check(picked(step, "method")?, picked(step, "answer")?);
      },
      | "mutantDropFailsCheck" => self.check(picked(step, "method")?, Answer::Fits),
      | "mutantExpectEffectAborts" => self.check(Method::ExpectEffect, picked(step, "answer")?),
      | "mutantMatchingAborts" => self.check(Method::ExpectEffectMatching, picked(step, "answer")?),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for KitDriver {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<KitDriver> for Compared<Observed> {
  fn from_driver(driver: &KitDriver) -> QuintResult<Self> {
    let stage = driver.stage.as_ref().expect("the walk has made the kit");
    let observed = Observed {
      has_more: stage.has_more(),
      dropped: stage.dropped(),
      verdict: stage.verdict(),
      test_goes_on: another_kit_runs(),
    };
    Ok(Self::observed(observed, &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, Taken) {
  let (trail, taken) = (Rc::default(), Rc::default());
  let driver = KitDriver { stage: None, trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_string(),
    },
  };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let (_, differences) = trail.borrow().outcome();
  let taken = taken.borrow().clone();
  (differences, taken)
}

fn calls(methods: &[Method], answers: &[Answer]) -> Taken {
  methods.iter().flat_map(|method| answers.iter().map(|answer| (*method, *answer))).collect()
}

const EVERY_ANSWER: [Answer; 3] = [Answer::Fits, Answer::Differs, Answer::Breaks];
const FAILURES: [Answer; 2] = [Answer::Differs, Answer::Breaks];

fn matches_the_spec(mode: ReplayMode) {
  let (differences, taken) = replay(mode, "step", WALKS);
  assert_eq!(differences, Differences::new(), "the kit follows {MAIN}.qnt");
  assert_eq!(taken, calls(&Method::ALL, &EVERY_ANSWER), "the walks check an effect with each call and each answer");
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

/// Every walk leaves the model after the mutant, and only in one of the fields of `expected`. Each
/// of them is the only one that differs in some walk. The walks take `taken`.
fn rejects(mode: ReplayMode, mutant: &str, expected: &[ExpectedDiff], taken: &Taken) {
  let (differences, found) = replay(mode, &format!("mutantStep{mutant}"), WALKS_WITH_A_MUTANT);
  let action = format!("mutant{mutant}");
  let expected: Differences = expected.iter().flat_map(|field| differences_after(&action, &[*field])).collect();
  assert_eq!(differences, expected, "walks with mutant{mutant}");
  assert_eq!(found, *taken, "the calls of the walks with mutant{mutant}");
}

fn rejects_each_mutant(mode: ReplayMode) {
  let ended = [("testGoesOn", "false", "true")];
  rejects(mode, "ExpectEffectAborts", &ended, &calls(&[Method::ExpectEffect], &FAILURES));
  rejects(mode, "MatchingAborts", &ended, &calls(&[Method::ExpectEffectMatching], &FAILURES));

  let failed = [("verdict", "DropFailed", "Passed")];
  rejects(mode, "DropFailsCheck", &failed, &calls(&Method::ALL, &[Answer::Fits]));
  let hidden = [("verdict", "DropFailed", "AssertionFailed"), ("verdict", "DropFailed", "ComparisonFailed")];
  rejects(mode, "DropHidesFailure", &hidden, &calls(&Method::ALL, &FAILURES));
  rejects(mode, "EffectLeaks", &[("dropped", "0", "1")], &calls(&Method::ALL, &EVERY_ANSWER));
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn expected_effect_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn expected_effect_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn expected_effect_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn expected_effect_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
