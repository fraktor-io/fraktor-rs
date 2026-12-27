// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `specs/interface/bidi_atop_identity_contract.qnt` on `BidiFlow::atop` and
//! `BidiFlow::atop_mat`: which flow comes back, how many stages it has, what it materializes to and
//! which way its elements take.

extern crate fraktor_actor;

use std::{
  any::Any,
  cell::RefCell,
  rc::Rc,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  graph_ops::{BidiFlow, ClosedGraph, GraphDsl, GraphFlow},
  shape::{Inlet, Outlet},
  stage::MaterializationEnv,
  traversal::{Keep, NotUsed},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Serialize};
use serde_json::to_value;

const SPEC: &str = "specs/interface/bidi_atop_identity_contract.qnt";
/// No graph of this test makes the interpreter handle as many events.
const EVENTS: usize = 1_000;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Layer {
  IdentityFlow,
  NamedIdentity,
  UserFlow,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Combiner {
  KeepLeft,
  KeepRight,
  KeepBoth,
  KeepNone,
  OwnPair,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Mat {
  #[serde(rename = "NoValue")]
  Absent,
  #[serde(rename = "LeftValue")]
  OfLeft,
  #[serde(rename = "RightValue")]
  OfRight,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Side {
  OnTheLeft,
  OnTheRight,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  is_left: bool,
  is_right: bool,
  stage_count: usize,
  value: Vec<Mat>,
  down: Vec<Side>,
  up: Vec<Side>,
}

/// The user flows that an element has passed.
type Path = Vec<Side>;
type Bidi<M> = BidiFlow<Path, Path, Path, Path, M>;

/// What a flow of this test may materialize to.
trait Materialized: Send + 'static {
  fn values(self) -> Vec<Mat>;
}

impl Materialized for NotUsed {
  fn values(self) -> Vec<Mat> {
    vec![Mat::Absent]
  }
}

impl Materialized for Mat {
  fn values(self) -> Vec<Mat> {
    vec![self]
  }
}

impl<L: Materialized, R: Materialized> Materialized for (L, R) {
  fn values(self) -> Vec<Mat> {
    [self.0.values(), self.1.values()].concat()
  }
}

/// A flow of the user: two stages, which add `side` to the path of each element, and a value.
fn user_flow(side: Side, value: Mat) -> Bidi<Mat> {
  let pass = move |mut path: Path| {
    path.push(side);
    path
  };
  BidiFlow::from_flows(GraphFlow::from_fn(pass), GraphFlow::from_fn(pass)).map_materialized_value(move |NotUsed| value)
}

/// `flow` between two sources with one element each and two sinks, or the ends alone.
struct Bench {
  graph: ClosedGraph<Vec<Mat>>,
  paths: [Arc<Mutex<Vec<Path>>>; 2],
}

impl Bench {
  fn new<M: Materialized>(flow: Option<&Bidi<M>>) -> Self {
    let paths = [(); 2].map(|()| Arc::new(Mutex::new(Vec::new())));
    let mut builder = GraphDsl::new();
    let [(down_source, down_sink), (up_source, up_sink)] = paths.each_ref().map(|path| Self::ends(&mut builder, path));
    let value = if let Some(flow) = flow {
      let (shape, value) = flow.add_to(&mut builder).expect("the flow is composed correctly");
      builder.connect(down_source, shape.top().inlet()).expect("the inlet at the top is open");
      builder.connect(shape.top().outlet(), down_sink).expect("the outlet at the top is open");
      builder.connect(up_source, shape.bottom().inlet()).expect("the inlet at the bottom is open");
      builder.connect(shape.bottom().outlet(), up_sink).expect("the outlet at the bottom is open");
      builder.map(value, M::values).expect("the value of this builder")
    } else {
      builder.connect(down_source, down_sink).expect("the ends are open");
      builder.connect(up_source, up_sink).expect("the ends are open");
      let value = builder.not_used();
      builder.map(value, NotUsed::values).expect("the value of this builder")
    };
    Self { graph: builder.build(value).expect("every port is wired"), paths }
  }

  fn ends(builder: &mut GraphDsl, seen: &Arc<Mutex<Vec<Path>>>) -> (Outlet<Path>, Inlet<Path>) {
    let seen = seen.clone();
    let record = GraphFlow::from_fn(move |path: Path| seen.lock().unwrap().push(path));
    let (outlet, source) = Source::single(Path::new()).graph().add_to(builder).expect("a source");
    let (record, recorded) = record.add_to(builder).expect("a recorder");
    let (inlet, sink) = Sink::ignore().graph().add_to(builder).expect("a sink");
    builder.connect(record.outlet(), inlet).expect("the recorder is open");
    builder.discard(source).expect("the value of the source");
    builder.discard(recorded).expect("the value of the recorder");
    builder.discard(sink).expect("the value of the sink");
    (outlet, record.inlet())
  }

  /// Runs the graph to its end and returns the value and the path of the one element of each way.
  fn run(&self) -> (Vec<Mat>, [Path; 2]) {
    let (mut interpreter, value) = self.graph.materialize(&MaterializationEnv::empty()).expect("one island");
    interpreter.init();
    interpreter.execute(EVENTS);
    assert!(interpreter.is_completed());
    let path = |way: usize| match self.paths[way].lock().unwrap().as_slice() {
      | [path] => path.clone(),
      | paths => panic!("one element passes each way, got {paths:?}"),
    };
    (value, [path(0), path(1)])
  }
}

/// Whether `stacked` is `layer` itself, which it can only be if both have the same type.
fn is_itself<M: Materialized, N: Materialized>(stacked: &Bidi<M>, layer: &Bidi<N>) -> bool {
  (layer as &dyn Any).downcast_ref() == Some(stacked)
}

fn observe<M: Materialized, L: Materialized, R: Materialized>(
  stacked: &Bidi<M>,
  left: &Bidi<L>,
  right: &Bidi<R>,
) -> Observation {
  let bench = Bench::new(Some(stacked));
  let (value, [down, up]) = bench.run();
  Observation {
    is_left: is_itself(stacked, left),
    is_right: is_itself(stacked, right),
    stage_count: bench.graph.stage_count() - Bench::new::<NotUsed>(None).graph.stage_count(),
    value,
    down,
    up,
  }
}

/// Stacks `left` on `right` with `atop`, or with `atop_mat` if there is a combiner.
fn stack<L: Materialized, R: Materialized>(left: &Bidi<L>, right: &Bidi<R>, combine: Option<Combiner>) -> Observation {
  let (l, r) = (left.clone(), right.clone());
  match combine {
    | None => observe(&l.atop(r), left, right),
    | Some(Combiner::KeepLeft) => observe(&l.atop_mat(r, Keep::left), left, right),
    | Some(Combiner::KeepRight) => observe(&l.atop_mat(r, Keep::right), left, right),
    | Some(Combiner::KeepBoth) => observe(&l.atop_mat(r, Keep::both), left, right),
    | Some(Combiner::KeepNone) => observe(&l.atop_mat(r, Keep::none), left, right),
    | Some(Combiner::OwnPair) => observe(&l.atop_mat(r, |l, r| (l, r)), left, right),
  }
}

fn not_a_user_flow(layer: Layer) -> Bidi<NotUsed> {
  match layer {
    | Layer::IdentityFlow => BidiFlow::identity(),
    | Layer::NamedIdentity => BidiFlow::identity().named("identity"),
    | Layer::UserFlow => panic!("a user flow has a value"),
  }
}

fn stack_layers(left: Layer, right: Layer, combine: Option<Combiner>) -> Observation {
  let own_left = || user_flow(Side::OnTheLeft, Mat::OfLeft);
  let own_right = || user_flow(Side::OnTheRight, Mat::OfRight);
  match (left, right) {
    | (Layer::UserFlow, Layer::UserFlow) => stack(&own_left(), &own_right(), combine),
    | (Layer::UserFlow, right) => stack(&own_left(), &not_a_user_flow(right), combine),
    | (left, Layer::UserFlow) => stack(&not_a_user_flow(left), &own_right(), combine),
    | (left, right) => stack(&not_a_user_flow(left), &not_a_user_flow(right), combine),
  }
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
  state: Observation,
  #[serde(skip)]
  progress: Option<Rc<RefCell<Progress>>>,
}

impl PartialEq for Compared {
  /// The state of the model is on the left, the one of the implementation on the right.
  fn eq(&self, actual: &Self) -> bool {
    if self.state == actual.state {
      return true;
    }
    let (expected, observed) = (to_value(&self.state).unwrap(), to_value(&actual.state).unwrap());
    let (field, want) = expected.as_object().unwrap().iter().find(|(key, value)| observed[*key] != **value).unwrap();
    let mut progress = actual.progress.as_ref().expect("implementation state").borrow_mut();
    let message =
      format!("step {} {}.{field}: expected {want}, got {}", progress.steps - 1, progress.action, observed[field]);
    progress.difference.get_or_insert(message);
    false
  }
}

struct AtopDriver {
  stacked: Option<Observation>,
  progress: Rc<RefCell<Progress>>,
}

impl ReplayDriver for AtopDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let mut progress = self.progress.borrow_mut();
    progress.steps += 1;
    progress.action = step.action_taken().to_owned();
    let layer = |name| Layer::deserialize(step.nondet_pick(name).expect("a recorded layer").clone());
    let combine = match step.action_taken() {
      | "Atop" => None,
      | "AtopMat" => Some(Combiner::deserialize(step.nondet_pick("combine").expect("a combiner").clone())?),
      | action => panic!("unknown action {action}"),
    };
    self.stacked = Some(stack_layers(layer("left")?, layer("right")?, combine));
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Compared> {
    let state = self.stacked.clone().expect("a stacked flow");
    Ok(Compared { state, progress: Some(self.progress.clone()) })
  }
}

impl State<AtopDriver> for Compared {
  fn from_driver(driver: &AtopDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for AtopDriver {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays `run` and returns its number of states, or the first field in which the flow differs.
fn replay(run: &str, mode: ReplayMode) -> Result<usize, String> {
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
  let driver = AtopDriver { stacked: None, progress: progress.clone() };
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
    ("keptFlowIsReturnedItselfTest", 3),
    ("droppedValueMakesAnotherFlowTest", 4),
    ("otherCombinerSeesNotUsedTest", 4),
    ("twoIdentitiesTest", 3),
    ("namedIdentityIsAFlowLikeAnyOtherTest", 3),
    ("userFlowsAreWiredTest", 5),
  ] {
    assert_eq!(replay(run, mode), Ok(states), "{run}");
  }
}

fn reject_mutants(mode: ReplayMode) {
  for (run, difference) in [
    ("mutantKeepsTheDroppedValueTest", "step 1 AtopMat.isRight: expected true, got false"),
    ("mutantWiresTheIdentityTest", "step 1 AtopMat.stageCount: expected 4, got 2"),
    ("mutantCopiesTheKeptFlowTest", "step 1 AtopMat.isRight: expected false, got true"),
    ("mutantLeavesTheNamedIdentityOutTest", "step 1 AtopMat.stageCount: expected 2, got 4"),
  ] {
    assert_eq!(replay(run, mode), Err(difference.to_owned()), "{run}");
  }
}

#[test]
#[ignore = "MBT replay: requires Quint or the trace cache"]
fn bidi_atop_identity_replays_all_runs() {
  replay_runs(ReplayMode::from_env().unwrap());
}

#[test]
#[ignore = "MBT negative controls: requires Quint or the trace cache"]
fn bidi_atop_identity_rejects_mutants() {
  reject_mutants(ReplayMode::from_env().unwrap());
}

/// The same from the cached traces, which need no Quint, so that a plain `cargo test` notices a divergence.
#[test]
fn bidi_atop_identity_follows_the_cached_traces() {
  replay_runs(ReplayMode::Cache);
  reject_mutants(ReplayMode::Cache);
}
