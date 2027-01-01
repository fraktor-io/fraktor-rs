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

//! Replays `specs/interface/via_identity_contract.qnt` on `Source::via`, `Source::via_mat`, `Flow::via`,
//! `Flow::via_mat` and `Flow::to_mat`: which graph comes back, how many stages it has, what it materializes
//! to and which operators an element passes. Each composition runs on plain elements and on pairs, whose
//! identity is `FlowWithContext::identity` (`FlowWithContext.scala:29-32`).

use std::{
  any::Any,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  async_time::FlowWithContext,
  dsl::{Flow, Sink, Source},
  graph_ops::{ClosedGraph, GraphDsl, GraphFlow, GraphFragment},
  shape::{Inlet, Outlet},
  stage::MaterializationEnv,
  traversal::{Keep, NotUsed},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/via_identity_contract.qnt";
/// No graph of this test makes the interpreter handle as many events.
const EVENTS: usize = 1_000;

const RUNS: &[(&str, usize)] = &[
  ("aSourceViaTheIdentityIsItselfTest", 2),
  ("aSourceThatDropsItsValueIsAnotherOneTest", 2),
  ("aSourceWiresTheIdentityForAnotherCombinerTest", 2),
  ("theIdentityThatIsPassedInTest", 6),
  ("theIdentityItselfTest", 5),
  ("twoIdentitiesTest", 2),
  ("aSinkBehindTheIdentityTest", 4),
  ("aNamedIdentityIsAFlowLikeAnyOtherTest", 5),
  ("userPartsAreWiredTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugTheSourceRunsTheIdentity",
    run: "aSourceViaTheIdentityIsItselfTest",
    edits: &[("{ ...both, isLeft: true, stageCount: 1 }", "{ ...both, isLeft: true }")],
    violates: ("onlyTheIdentityIsLeftOut", "via"),
    diverges: "aSourceViaTheIdentityIsItselfTest step 0 Via.stageCount: expected 2, got 1",
  },
  Mutant {
    name: "BugTheSourceIsCopied",
    run: "aSourceViaTheIdentityIsItselfTest",
    edits: &[("{ ...both, isLeft: true, stageCount: 1 }", "{ ...both, stageCount: 1 }")],
    violates: ("theSameGraphOnlyIfItsValueIsKept", "via"),
    diverges: "aSourceViaTheIdentityIsItselfTest step 0 Via.isLeft: expected false, got true",
  },
  Mutant {
    name: "BugTheSourceLeavesTheIdentityOutForBoth",
    run: "aSourceWiresTheIdentityForAnotherCombinerTest",
    edits: &[("| KeepBoth => both\n", "| KeepBoth => { ...both, stageCount: 1 }\n")],
    violates: ("onlyTheIdentityIsLeftOut", "viaMat"),
    diverges: "aSourceWiresTheIdentityForAnotherCombinerTest step 0 ViaMat.stageCount: expected 1, got 2",
  },
  Mutant {
    name: "BugTheDroppedValueStays",
    run: "aSourceThatDropsItsValueIsAnotherOneTest",
    edits: &[(
      "| KeepRight => { ...both, stageCount: 1, value: [NoValue] }",
      "| KeepRight => { ...both, stageCount: 1, value: [LeftValue] }",
    )],
    violates: ("theValueIsAlwaysCombined", "viaMat"),
    diverges: r#"aSourceThatDropsItsValueIsAnotherOneTest step 0 ViaMat.value: expected [{"tag":"LeftValue"}], got [{"tag":"NoValue"}]"#,
  },
  Mutant {
    name: "BugANamedIdentityIsLeftOut",
    run: "aNamedIdentityIsAFlowLikeAnyOtherTest",
    edits: &[("if (right == IdentityFlow)\n      match", "if (right != UserPart)\n      match")],
    violates: ("onlyTheIdentityIsLeftOut", "viaMat"),
    diverges: "aNamedIdentityIsAFlowLikeAnyOtherTest step 0 Via.isLeft: expected true, got false",
  },
  Mutant {
    name: "BugTheIdentityInFrontOfAFlowRuns",
    run: "theIdentityItselfTest",
    edits: &[(
      "{ ...both, stageCount: 1, isRight: combine == KeepRight,\n",
      "{ ...both, isRight: combine == KeepRight,\n",
    )],
    violates: ("onlyTheIdentityIsLeftOut", "viaMat"),
    diverges: "theIdentityItselfTest step 0 ViaMat.stageCount: expected 2, got 1",
  },
  Mutant {
    name: "BugTheIdentityBehindAFlowRuns",
    run: "theIdentityThatIsPassedInTest",
    edits: &[("{ ...both, stageCount: 1, isLeft: combine == KeepLeft,", "{ ...both, isLeft: combine == KeepLeft,")],
    violates: ("onlyTheIdentityIsLeftOut", "via"),
    diverges: "theIdentityThatIsPassedInTest step 0 Via.stageCount: expected 2, got 1",
  },
  Mutant {
    name: "BugTheIdentityInFrontOfASinkRuns",
    run: "aSinkBehindTheIdentityTest",
    edits: &[(
      "{ ...both, stageCount: 1, isRight: combine == KeepRight }",
      "{ ...both, isRight: combine == KeepRight }",
    )],
    violates: ("onlyTheIdentityIsLeftOut", "viaMat"),
    diverges: "aSinkBehindTheIdentityTest step 0 ViaMat.stageCount: expected 2, got 1",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Operator {
  SourceVia,
  FlowVia,
  FlowTo,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Part {
  IdentityFlow,
  NamedIdentity,
  #[serde(rename = "UserPart")]
  User,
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
  path: Vec<Side>,
}

/// The user operators that an element has passed.
type Path = Vec<Side>;
/// The path of each element that reaches the end.
type Arrived = Arc<Mutex<Vec<Path>>>;

/// An element that records its path, and the identity flow of its type.
trait Element: Clone + Send + Sync + 'static {
  fn new() -> Self;
  fn pass(self, side: Side) -> Self;
  fn into_path(self) -> Path;
  fn identity() -> Flow<Self, Self, NotUsed>;
}

impl Element for Path {
  fn new() -> Self {
    Self::new()
  }

  fn pass(mut self, side: Side) -> Self {
    self.push(side);
    self
  }

  fn into_path(self) -> Path {
    self
  }

  fn identity() -> Flow<Self, Self, NotUsed> {
    Flow::from_graph(GraphFlow::identity())
  }
}

impl Element for (Path, char) {
  fn new() -> Self {
    (Path::new(), 'c')
  }

  fn pass(self, side: Side) -> Self {
    (self.0.pass(side), self.1)
  }

  fn into_path(self) -> Path {
    assert_eq!(self.1, 'c', "the context stays with its element");
    self.0
  }

  fn identity() -> Flow<Self, Self, NotUsed> {
    FlowWithContext::identity().as_flow()
  }
}

/// What an operator of this test may materialize to.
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

/// A composition that runs between the ends that it lacks.
trait Composition: Clone + PartialEq + 'static {
  /// Runs the graph to its end. Returns its stages without the ones of the ends, its value, and the path of
  /// its one element.
  fn run(&self, arrived: &Arrived) -> (usize, Vec<Mat>, Path);
}

fn finish(graph: &ClosedGraph<Vec<Mat>>, ends: usize, arrived: &Arrived) -> (usize, Vec<Mat>, Path) {
  let (mut interpreter, value) = graph.materialize(&MaterializationEnv::empty()).expect("one island");
  interpreter.init();
  interpreter.execute(EVENTS);
  assert!(interpreter.is_completed());
  let paths = arrived.lock().unwrap();
  let [path] = paths.as_slice() else { panic!("one element arrives, got {paths:?}") };
  (graph.stage_count() - ends, value, path.clone())
}

/// The stage of a sink that records the path of its elements.
fn recorder<E: Element>(arrived: &Arrived) -> GraphFragment<Inlet<E>, NotUsed> {
  let arrived = arrived.clone();
  let record = GraphFlow::from_fn(move |element: E| arrived.lock().unwrap().push(element.into_path()));
  GraphFragment::new(move |builder| {
    let (record, value) = record.add_to(builder)?;
    let (inlet, ignored) = Sink::ignore().graph().add_to(builder)?;
    builder.discard(ignored)?;
    builder.connect(record.outlet(), inlet)?;
    Ok((record.inlet(), value))
  })
}

/// The stages of `Source.single` and of [`recorder`].
const SOURCE: usize = 1;
const RECORDER: usize = 2;
/// [`user_sink`] has a stage more than the one that the spec counts.
const SECOND_STAGE_OF_THE_SINK: usize = 1;

impl<E: Element, M: Materialized> Composition for GraphFragment<Outlet<E>, M> {
  fn run(&self, arrived: &Arrived) -> (usize, Vec<Mat>, Path) {
    let mut builder = GraphDsl::new();
    let (outlet, value) = self.add_to(&mut builder).expect("the source is composed correctly");
    let (inlet, recorded) = recorder(arrived).add_to(&mut builder).expect("a recorder");
    builder.connect(outlet, inlet).expect("both ends are open");
    builder.discard(recorded).expect("the value of the recorder");
    let value = builder.map(value, M::values).expect("the value of this builder");
    finish(&builder.build(value).expect("every port is wired"), RECORDER, arrived)
  }
}

impl<E: Element, M: Materialized> Composition for GraphFlow<E, E, M> {
  fn run(&self, arrived: &Arrived) -> (usize, Vec<Mat>, Path) {
    let mut builder = GraphDsl::new();
    let (outlet, source) = Source::single(E::new()).graph().add_to(&mut builder).expect("a source");
    let (shape, value) = self.add_to(&mut builder).expect("the flow is composed correctly");
    let (inlet, recorded) = recorder(arrived).add_to(&mut builder).expect("a recorder");
    builder.connect(outlet, shape.inlet()).expect("the inlet is open");
    builder.connect(shape.outlet(), inlet).expect("the outlet is open");
    builder.discard(source).expect("the value of the source");
    builder.discard(recorded).expect("the value of the recorder");
    let value = builder.map(value, M::values).expect("the value of this builder");
    finish(&builder.build(value).expect("every port is wired"), SOURCE + RECORDER, arrived)
  }
}

impl<E: Element, M: Materialized> Composition for GraphFragment<Inlet<E>, M> {
  fn run(&self, arrived: &Arrived) -> (usize, Vec<Mat>, Path) {
    let mut builder = GraphDsl::new();
    let (outlet, source) = Source::single(E::new()).graph().add_to(&mut builder).expect("a source");
    let (inlet, value) = self.add_to(&mut builder).expect("the sink is composed correctly");
    builder.connect(outlet, inlet).expect("both ends are open");
    builder.discard(source).expect("the value of the source");
    let value = builder.map(value, M::values).expect("the value of this builder");
    finish(&builder.build(value).expect("every port is wired"), SOURCE + SECOND_STAGE_OF_THE_SINK, arrived)
  }
}

/// Whether `composed` is `part` itself, which it can only be if both have the same type.
fn is_itself<C: Composition, P: 'static>(composed: &C, part: &P) -> bool {
  (part as &dyn Any).downcast_ref() == Some(composed)
}

fn observe<C: Composition, L: 'static, R: 'static>(
  composed: &C,
  (left, right): (&L, &R),
  arrived: &Arrived,
) -> Observation {
  let (stage_count, value, path) = composed.run(arrived);
  Observation { is_left: is_itself(composed, left), is_right: is_itself(composed, right), stage_count, value, path }
}

/// A source of the user with one stage and a value.
fn user_source<E: Element>() -> Source<E, Mat> {
  Source::single(E::new().pass(Side::OnTheLeft)).map_materialized_value(|_| Mat::OfLeft)
}

/// A flow of the user with one stage and a value.
fn user_flow<E: Element>(side: Side, value: Mat) -> Flow<E, E, Mat> {
  Flow::from_function(move |element: E| element.pass(side)).map_materialized_value(move |_| value)
}

/// A sink of the user with two stages and a value.
fn user_sink<E: Element>(arrived: &Arrived) -> Sink<E, Mat> {
  let arrived = arrived.clone();
  let record = move |element: E| arrived.lock().unwrap().push(element.pass(Side::OnTheRight).into_path());
  Sink::foreach(record).map_materialized_value(|_| Mat::OfRight)
}

fn not_a_user_flow<E: Element>(part: Part) -> Flow<E, E, NotUsed> {
  match part {
    | Part::IdentityFlow => E::identity(),
    | Part::NamedIdentity => E::identity().named("identity"),
    | Part::User => panic!("an operator of the user has a value"),
  }
}

/// `$left.$mat($right, combine)` for each combiner, or `$via` without one.
macro_rules! compose {
  ($left:expr, $right:expr, $combine:expr, $arrived:expr, $via:expr, $mat:ident) => {{
    let (left, right) = ($left, $right);
    let (l, r, parts) = (left.clone(), right.clone(), (left.graph(), right.graph()));
    match $combine {
      | None => observe($via(l, r).graph(), parts, $arrived),
      | Some(Combiner::KeepLeft) => observe(l.$mat(r, Keep::left).graph(), parts, $arrived),
      | Some(Combiner::KeepRight) => observe(l.$mat(r, Keep::right).graph(), parts, $arrived),
      | Some(Combiner::KeepBoth) => observe(l.$mat(r, Keep::both).graph(), parts, $arrived),
      | Some(Combiner::KeepNone) => observe(l.$mat(r, Keep::none).graph(), parts, $arrived),
      | Some(Combiner::OwnPair) => observe(l.$mat(r, |l, r| (l, r)).graph(), parts, $arrived),
    }
  }};
}

fn source_via<E: Element, R: Materialized>(right: &Flow<E, E, R>, combine: Option<Combiner>) -> Observation {
  compose!(&user_source(), right, combine, &Arrived::default(), Source::via, via_mat)
}

fn flow_via<E: Element, L: Materialized, R: Materialized>(
  left: &Flow<E, E, L>,
  right: &Flow<E, E, R>,
  combine: Option<Combiner>,
) -> Observation {
  compose!(left, right, combine, &Arrived::default(), Flow::via, via_mat)
}

/// `Flow` has no `to`, so a step without a combiner takes [`Keep::left`], as `Flow.to` does.
fn flow_to<E: Element, L: Materialized>(left: &Flow<E, E, L>, combine: Option<Combiner>) -> Observation {
  let arrived = Arrived::default();
  compose!(left, &user_sink(&arrived), combine, &arrived, |l: Flow<_, _, _>, r| l.to_mat(r, Keep::left), to_mat)
}

fn compose_parts<E: Element>(operator: Operator, left: Part, right: Part, combine: Option<Combiner>) -> Observation {
  let own_left = || user_flow::<E>(Side::OnTheLeft, Mat::OfLeft);
  let own_right = || user_flow::<E>(Side::OnTheRight, Mat::OfRight);
  match (operator, left, right) {
    | (Operator::SourceVia, Part::User, Part::User) => source_via(&own_right(), combine),
    | (Operator::SourceVia, Part::User, right) => source_via(&not_a_user_flow::<E>(right), combine),
    | (Operator::FlowTo, Part::User, Part::User) => flow_to(&own_left(), combine),
    | (Operator::FlowTo, left, Part::User) => flow_to(&not_a_user_flow::<E>(left), combine),
    | (Operator::FlowVia, Part::User, Part::User) => flow_via(&own_left(), &own_right(), combine),
    | (Operator::FlowVia, Part::User, right) => flow_via(&own_left(), &not_a_user_flow::<E>(right), combine),
    | (Operator::FlowVia, left, Part::User) => flow_via(&not_a_user_flow::<E>(left), &own_right(), combine),
    | (Operator::FlowVia, left, right) => flow_via(&not_a_user_flow::<E>(left), &not_a_user_flow::<E>(right), combine),
    | parts => panic!("the model composes no {parts:?}"),
  }
}

#[derive(Default)]
struct Composer(Option<Observation>);

impl ReplayDriver for Composer {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let combine = match step.action_taken() {
      | "Via" => None,
      | "ViaMat" => Some(pick(step, "combine")),
      | other => panic!("unknown action {other}"),
    };
    let (operator, left, right) = (pick(step, "operator"), pick(step, "left"), pick(step, "right"));
    let plain = compose_parts::<Path>(operator, left, right, combine);
    let pairs = compose_parts::<(Path, char)>(operator, left, right, combine);
    assert_eq!(pairs, plain, "{left:?} {operator:?} {right:?}: a flow with context is a flow of pairs");
    self.0 = Some(plain);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.clone().expect("each step composes two parts"))
  }
}

impl Driver for Composer {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Composer> for Observation {
  fn from_driver(driver: &Composer) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn via_identity_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Composer::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn via_identity_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Composer::default);
}
