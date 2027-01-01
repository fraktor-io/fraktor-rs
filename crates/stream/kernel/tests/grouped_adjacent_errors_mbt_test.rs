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

//! Replays the errors of `GroupedAdjacentByWeightedStage` in `specs/interface/window_limit_ops_contract.qnt`: what the
//! supervision decider and the downstream get when the key or the cost function fails, or the comparison of two keys.
//!
//! An error is known by its instance. Each one that a function raises is recorded, and what arrives is looked up with
//! `StreamError::same_instance`. An instance that nobody raised is shown as one of `Nobody`, which the spec does not have.
//! When the cost function fails, the key function would fail as well, with an error that is not recorded, so a stage
//! that asks it first or for nothing shows it.
//!
//! The destructor of every element and key panics. While another panic unwinds it only counts that the two met,
//! because a second panic would end this process; `grouped_adjacent_drop_test.rs` lets it. An element that the
//! downstream got is not counted, and its destructor does nothing.
//!
//! The downstream asks again after every group. A stage that does not ask after an error refuses the next element.

extern crate fraktor_actor;

use std::{
  cell::RefCell,
  panic::panic_any,
  rc::Rc,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
};

use fraktor_stream_domain::supervision::SupervisionDirective;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{windowing::GroupedAdjacentByWeightedStage, FlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{to_value, Value};

const SPEC: &str = "specs/interface/window_limit_ops_contract.qnt";
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
/// No step of this test makes the interpreter handle as many events.
const EVENTS: usize = 1_000;
/// `paramN` of the runs.
const MAX_WEIGHT: u64 = 2;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum UserFunction {
  CostFunction,
  KeyFunction,
  KeyComparison,
  /// The origin of an instance that no function of this test raised.
  Nobody,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Directive {
  Stop,
  Resume,
  Restart,
}

/// An error by the function that raised it and its position among the errors of the run.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct UserError {
  function: UserFunction,
  number: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Received {
  NoError,
  Got(UserError),
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Adjacent {
  raised: usize,
  judged: Vec<UserError>,
  received: Received,
  sizes: Vec<usize>,
  released: usize,
  met: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  phase: u8,
  emitted_count: usize,
  adjacent: Adjacent,
}

impl Seen {
  /// The first field in which `actual` differs, with both values.
  fn difference(&self, actual: &Self) -> Option<String> {
    let (expected, actual) = (to_value(self).expect("plain data"), to_value(actual).expect("plain data"));
    [
      "/phase",
      "/adjacent/raised",
      "/adjacent/judged",
      "/adjacent/received",
      "/adjacent/sizes",
      "/adjacent/released",
      "/adjacent/met",
      "/emittedCount",
    ]
    .into_iter()
    .find_map(|field| {
      let (want, got) = (expected.pointer(field), actual.pointer(field));
      let show = |value: Option<&Value>| value.expect("a field of the state").to_string();
      (want != got).then(|| format!("{field}: expected {}, got {}", show(want), show(got)))
    })
  }
}

/// How the functions of the user fail.
#[derive(Clone, Copy, Debug)]
enum Failing {
  /// `new`, with functions that panic with the error.
  NewPanics,
  /// `try_new`, with functions that return the error.
  TryNewReturnsErr,
  /// `try_new`, with functions that panic with the error.
  TryNewPanics,
}

const EVERY_WAY: [Failing; 3] = [Failing::NewPanics, Failing::TryNewReturnsErr, Failing::TryNewPanics];

/// What the destructors have counted.
#[derive(Default)]
struct Releases {
  elements: AtomicUsize,
  met: AtomicUsize,
}

/// A value whose destructor panics, unless the downstream took `releases` out.
struct Brittle {
  releases: Option<Arc<Releases>>,
  is_element: bool,
}

impl Drop for Brittle {
  fn drop(&mut self) {
    let Some(releases) = self.releases.take() else { return };
    releases.elements.fetch_add(usize::from(self.is_element), Ordering::SeqCst);
    if thread::panicking() {
      releases.met.fetch_add(1, Ordering::SeqCst);
    } else {
      panic!("the destructor of a user value (expected)");
    }
  }
}

/// A key of the user. Comparing it raises `refusal`, if there is one.
struct Key {
  number: u32,
  refusal: Option<StreamError>,
  _brittle: Brittle,
}

impl PartialEq for Key {
  fn eq(&self, other: &Self) -> bool {
    if let Some(error) = self.refusal.as_ref().or(other.refusal.as_ref()) {
      panic_any(error.clone());
    }
    self.number == other.number
  }
}

struct Element {
  key: Result<u32, StreamError>,
  cost: Result<u64, StreamError>,
  refusal: Option<StreamError>,
  brittle: Brittle,
}

impl Element {
  fn key(&self) -> Result<Key, StreamError> {
    let brittle = || Brittle { releases: self.brittle.releases.clone(), is_element: false };
    self.key.clone().map(|number| Key { number, refusal: self.refusal.clone(), _brittle: brittle() })
  }
}

fn unwrapped<T>(answer: Result<T, StreamError>) -> T {
  answer.unwrap_or_else(|error| panic_any(error))
}

impl Failing {
  fn stage(self) -> GroupedAdjacentByWeightedStage<Element, Key> {
    match self {
      | Self::NewPanics => GroupedAdjacentByWeightedStage::new(
        |element: &Element| unwrapped(element.key()),
        MAX_WEIGHT,
        |element| unwrapped(element.cost.clone()),
      ),
      | Self::TryNewReturnsErr => {
        GroupedAdjacentByWeightedStage::try_new(Element::key, MAX_WEIGHT, |element| element.cost.clone())
      },
      | Self::TryNewPanics => GroupedAdjacentByWeightedStage::try_new(
        |element: &Element| Ok::<_, StreamError>(unwrapped(element.key())),
        MAX_WEIGHT,
        |element| Ok(unwrapped(element.cost.clone())),
      ),
    }
  }
}

#[derive(Default)]
struct Arrived {
  sizes: Vec<usize>,
  completed: bool,
  failure: Option<StreamError>,
}

struct Downstream(Arc<Mutex<Arrived>>);

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let mut group = cx.grab::<Vec<Element>>(IN)?;
    group.iter_mut().for_each(|element| element.brittle.releases = None);
    assert!(group.iter().all(|element| element.key.is_ok() && element.cost.is_ok()), "a group holds a failed element");
    self.0.lock().expect("arrived").sizes.push(group.len());
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("arrived").completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("arrived").failure = Some(error);
    Ok(())
  }
}

struct Upstream;

impl OutHandler for Upstream {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// The running graph `Upstream ~> stage ~> Downstream`, whose decider answers what the spec chose.
struct Bench {
  graph: GraphInterpreter,
  key: u32,
  raised: Vec<(UserFunction, StreamError)>,
  answer: Arc<Mutex<SupervisionDirective>>,
  judged: Arc<Mutex<Vec<StreamError>>>,
  arrived: Arc<Mutex<Arrived>>,
  releases: Arc<Releases>,
}

impl Bench {
  fn start(failing: Failing) -> Self {
    let answer = Arc::new(Mutex::new(SupervisionDirective::Stop));
    let (judged, arrived) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Arrived::default())));
    let (answers, errors) = (answer.clone(), judged.clone());
    let attributes = Attributes::supervision_strategy(SupervisionDecider::new(move |error| {
      errors.lock().expect("judged").push(error.clone());
      *answers.lock().expect("answer")
    }));
    let env = MaterializationEnv::empty();
    let (stage, _) = failing
      .stage()
      .create_logic_and_materialized_value(0, 1, &CreateContext::new(&attributes, &env))
      .expect("the logic of the stage");
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream));
    let mut downstream = StageLogic::new(vec![1], vec![]);
    downstream.set_in_handler(0, Box::new(Downstream(arrived.clone())));
    let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
    let mut graph = GraphInterpreter::new(vec![upstream, stage, downstream], connections);
    graph.init();
    graph.with_stage_context(2, |cx| cx.pull(IN).expect("the first demand"));
    graph.execute(EVENTS);
    Self { graph, key: 0, raised: Vec::new(), answer, judged, arrived, releases: Arc::default() }
  }

  fn push(&mut self, key: Result<u32, StreamError>, cost: Result<u64, StreamError>, refusal: Option<StreamError>) {
    let brittle = Brittle { releases: Some(self.releases.clone()), is_element: true };
    let element = Element { key, cost, refusal, brittle };
    self.graph.with_stage_context(0, |cx| cx.push(OUT, element).expect("the stage has asked for an element"));
    self.graph.execute(EVENTS);
  }

  fn fail(&mut self, function: UserFunction, directive: Directive) {
    *self.answer.lock().expect("answer") = match directive {
      | Directive::Stop => SupervisionDirective::Stop,
      | Directive::Resume => SupervisionDirective::Resume,
      | Directive::Restart => SupervisionDirective::Restart,
    };
    // Every error has the same text, so only its instance tells it from another one.
    let (error, unrecorded) = (StreamError::from_message("boom"), StreamError::from_message("boom"));
    self.raised.push((function, error.clone()));
    match function {
      | UserFunction::CostFunction => self.push(Err(unrecorded), Err(error), None),
      | UserFunction::KeyFunction => self.push(Err(error), Ok(1), None),
      | UserFunction::KeyComparison => self.push(Ok(self.key), Ok(1), Some(error)),
      | UserFunction::Nobody => panic!("the spec has no error of nobody"),
    }
  }

  fn play(&mut self, step: &dyn StepView) {
    self.releases.elements.store(0, Ordering::SeqCst);
    match step.action_taken() {
      | "PushSameOrOverflow" => self.push(Ok(self.key), Ok(1), None),
      | "PushNewKey" => {
        self.key += 1;
        self.push(Ok(self.key), Ok(1), None);
      },
      | "FunctionFails" => self.fail(pick(step, "function"), pick(step, "directive")),
      // The decider would resume, so a stage that asks it goes on.
      | "ComparisonFails" => self.fail(UserFunction::KeyComparison, Directive::Resume),
      | "Complete" => {
        self.graph.with_stage_context(0, |cx| cx.complete(OUT));
        self.graph.execute(EVENTS);
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn identify(&self, error: &StreamError) -> UserError {
    let position = self.raised.iter().position(|(_, raised)| raised.same_instance(error));
    position.map_or(UserError { function: UserFunction::Nobody, number: 0 }, |index| UserError {
      function: self.raised[index].0,
      number: index + 1,
    })
  }

  fn seen(&self) -> Seen {
    let arrived = self.arrived.lock().expect("arrived");
    Seen {
      phase: match (arrived.completed, &arrived.failure) {
        | (false, None) => 0,
        | (true, None) => 1,
        | (false, Some(_)) => 2,
        | (true, Some(error)) => panic!("the downstream got a completion and {error:?}"),
      },
      emitted_count: arrived.sizes.len(),
      adjacent: Adjacent {
        raised: self.raised.len(),
        judged: self.judged.lock().expect("judged").iter().map(|error| self.identify(error)).collect(),
        received: arrived.failure.as_ref().map_or(Received::NoError, |error| Received::Got(self.identify(error))),
        sizes: arrived.sizes.clone(),
        released: self.releases.elements.load(Ordering::SeqCst),
        met: self.releases.met.load(Ordering::SeqCst),
      },
    }
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  T::deserialize(step.nondet_pick(name).expect("an argument of the action").clone()).expect("a value of the spec")
}

#[derive(Default, Debug)]
struct Progress {
  steps: usize,
  action: String,
  difference: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(transparent)]
struct Compared {
  seen: Seen,
  #[serde(skip)]
  progress: Option<Rc<RefCell<Progress>>>,
}

impl PartialEq for Compared {
  /// The state of the model is on the left, the one of the implementation on the right.
  fn eq(&self, actual: &Self) -> bool {
    let Some(difference) = self.seen.difference(&actual.seen) else {
      return true;
    };
    let mut progress = actual.progress.as_ref().expect("the state of the implementation").borrow_mut();
    let message = format!("step {} {} {difference}", progress.steps - 1, progress.action);
    progress.difference.get_or_insert(message);
    false
  }
}

struct Adjacents {
  failing: Failing,
  bench: Option<Bench>,
  progress: Rc<RefCell<Progress>>,
}

impl ReplayDriver for Adjacents {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["adjacent", "lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let mut progress = self.progress.borrow_mut();
    progress.steps += 1;
    progress.action = step.action_taken().to_owned();
    if step.action_taken() == "Start" {
      self.bench = Some(Bench::start(self.failing));
    } else {
      self.bench.as_mut().expect("a run begins with `Start`").play(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Compared> {
    let seen = self.bench.as_ref().expect("a run begins with `Start`").seen();
    Ok(Compared { seen, progress: Some(self.progress.clone()) })
  }
}

impl State<Adjacents> for Compared {
  fn from_driver(driver: &Adjacents) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Adjacents {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays `run` and returns its number of states, or the first field in which the stage differs.
fn replay(run: &str, failing: Failing, mode: ReplayMode) -> Result<usize, String> {
  let config = TestRunner {
    test_name: run.into(),
    gen_config: TestConfig {
      spec: SPEC.into(),
      main: None,
      test: run.into(),
      max_samples: Some(1),
      seed: "0x739".into(),
    },
  };
  let progress = Rc::new(RefCell::new(Progress::default()));
  let driver = Adjacents { failing, bench: None, progress: progress.clone() };
  let result = match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  };
  let mut report = progress.borrow_mut();
  match (result, report.difference.take()) {
    | (Ok(()), None) => Ok(report.steps),
    | (Err(_), Some(difference)) => Err(difference),
    | (status, difference) => panic!("{run}: replay status {status:?}, difference {difference:?}"),
  }
}

fn replay_runs(mode: ReplayMode) {
  for (run, states) in [
    ("adjacentCostErrorStopsTest", 3),
    ("adjacentCostErrorResumesTest", 7),
    ("adjacentCostErrorRestartsTest", 7),
    ("adjacentKeyErrorStopsTest", 4),
    ("adjacentKeyErrorResumesTest", 8),
    ("adjacentKeyErrorOfTheLastElementTest", 5),
    ("adjacentKeyErrorRestartsTest", 8),
    ("adjacentSecondErrorStopsTest", 4),
    ("adjacentComparisonErrorFailsTest", 3),
    ("adjacentComparisonErrorAfterAResumedOneTest", 5),
  ] {
    for failing in EVERY_WAY {
      assert_eq!(replay(run, failing, mode), Ok(states), "{run} {failing:?}");
    }
  }
}

fn reject_bugs(mode: ReplayMode) {
  let cost = |number| format!(r#"{{"function":{{"tag":"CostFunction"}},"number":{number}}}"#);
  let key = |number| format!(r#"{{"function":{{"tag":"KeyFunction"}},"number":{number}}}"#);
  let comparison = |number| format!(r#"{{"function":{{"tag":"KeyComparison"}},"number":{number}}}"#);
  let got = |error| format!(r#"{{"tag":"Got","value":{error}}}"#);
  for (run, difference) in [
    (
      "bugAdjacentStopSubstitutesTheErrorTest",
      format!("step 2 FunctionFails /adjacent/received: expected {}, got {}", got(cost(2)), got(cost(1))),
    ),
    ("bugAdjacentStopGoesOnTest", "step 2 FunctionFails /phase: expected 0, got 2".into()),
    (
      "bugAdjacentErrorSkipsTheDeciderTest",
      format!("step 2 FunctionFails /adjacent/judged: expected [], got [{}]", key(1)),
    ),
    (
      "bugAdjacentKeyRunsBeforeTheCostTest",
      format!("step 2 FunctionFails /adjacent/judged: expected [{}], got [{}]", key(1), cost(1)),
    ),
    ("bugAdjacentResumeDropsTheGroupTest", "step 3 Complete /adjacent/sizes: expected [], got [1]".into()),
    ("bugAdjacentResumeKeepsTheElementTest", "step 3 Complete /adjacent/sizes: expected [2], got [1]".into()),
    ("bugAdjacentRestartKeepsTheGroupTest", "step 3 Complete /adjacent/sizes: expected [1], got []".into()),
    ("bugAdjacentComparisonAsksTheDeciderTest", "step 2 ComparisonFails /phase: expected 0, got 2".into()),
    (
      "bugAdjacentComparisonSubstitutesTheErrorTest",
      format!("step 2 ComparisonFails /adjacent/received: expected {}, got {}", got(comparison(2)), got(comparison(1))),
    ),
    ("bugAdjacentComparisonLeaksTheElementTest", "step 2 ComparisonFails /adjacent/released: expected 1, got 2".into()),
    ("bugAdjacentComparisonReleasesMeetTest", "step 2 ComparisonFails /adjacent/met: expected 2, got 0".into()),
  ] {
    for failing in EVERY_WAY {
      assert_eq!(replay(run, failing, mode), Err(difference.clone()), "{run} {failing:?}");
    }
  }
}

#[test]
#[ignore = "MBT replay: requires Quint or the trace cache"]
fn grouped_adjacent_errors_replay_the_runs() {
  replay_runs(ReplayMode::from_env().expect("a replay mode"));
}

#[test]
#[ignore = "MBT negative controls: requires Quint or the trace cache"]
fn grouped_adjacent_errors_reject_the_bug_runs() {
  reject_bugs(ReplayMode::from_env().expect("a replay mode"));
}

/// The same from the cached traces, which need no Quint, so that a plain `cargo test` notices a divergence.
#[test]
fn grouped_adjacent_errors_follow_the_cached_traces() {
  replay_runs(ReplayMode::Cache);
  reject_bugs(ReplayMode::Cache);
}
