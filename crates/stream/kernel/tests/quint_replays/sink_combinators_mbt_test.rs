// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `specs/interface/sink_combinators_contract.qnt` on real stream actors for `Sink::count`,
//! `Sink::cancelled`, `Sink::ignore`, `Sink::never`, `Sink::foreach`, `Sink::contramap`,
//! `Sink::forall`, `Sink::none`, `Sink::exists`, `Sink::combine`, `Sink::combine_mat`,
//! `Sink::combine_many`, and `Sink::pre_materialize`.
//!
//! The replay looks at every combined sink itself, and not only at the sender: `Sink::combine_many` drops the
//! materialized values, so the driver takes each one out when the stream is materialized.

use std::{
  mem,
  sync::{
    atomic::{AtomicI64, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::{AbruptStageTerminationError, AbruptTerminationError, StreamError},
  graph_ops::{
    junction::{Broadcast, Concat, Partition},
    GraphFragment,
  },
  operators::{basic_sources_sinks::SinkValue, sink::SinkCompletion},
  shape::{Outlet, UniformFanOutShape},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{
    assert_rejects_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt, Mutant,
  },
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/sink_combinators_contract.qnt";
const SENDER_FAILURE: &str = "the sender failed";
const POISON: u32 = 2;
const TRIGGER: u32 = 3;

const RUNS: &[(&str, usize)] = &[
  ("countCountsElementsTest", 6),
  ("countFailsAbruptlyOnShutdownTest", 4),
  ("cancelledCancelsImmediatelyTest", 2),
  ("ignoreFailsAbruptlyOnShutdownTest", 3),
  ("neverCompletesAndAbortsTest", 3),
  ("neverFailsAbruptlyOnShutdownTest", 3),
  ("foreachRunsOnEveryElementTest", 4),
  ("foreachFailsWhenItsFunctionThrowsTest", 4),
  ("foreachRestartsOnFailureTest", 5),
  ("foreachAbortsInIgnoreSinkTest", 4),
  ("contramapTransformsInputTest", 4),
  ("forallShortCircuitsOnMismatchTest", 4),
  ("forallRestartsOnFailureTest", 4),
  ("noneRestartsThenShortCircuitsTest", 4),
  ("existsShortCircuitsAndRestartsTest", 4),
  ("existsMatchesTriggerTest", 4),
  ("combineEmptyCancelsImmediatelyTest", 1),
  ("combineSingleBypassTest", 4),
  ("combineSingleRoutedTest", 4),
  ("combineSingleTransformedTest", 4),
  ("combineMatCombinesBothTest", 4),
  ("combineMatTransformedTest", 4),
  ("combineManyFansOutTest", 4),
  ("combineManyTransformedTest", 4),
  ("combineManyFailsEveryBranchTest", 4),
  ("combineManyAbortsEveryBranchTest", 4),
  ("preMaterializeFeedsSinkTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugNeverSinkPullsUpstream",
    run: "neverCompletesAndAbortsTest",
    edits: &[("else if (op == Never) Waiting", "else if (op == Never) Asked")],
    violates: ("neverSinkNeverPulls", "init"),
    diverges: r#"neverCompletesAndAbortsTest step 0 Begin.upstream: expected {"tag":"Asked"}, got {"tag":"Waiting"}"#,
  },
  Mutant {
    name: "BugCountMiscounts",
    run: "countCountsElementsTest",
    edits: &[("| Count => Num(xs.length())", "| Count => Num(xs.length() + 1)")],
    violates: ("countEqualsLength", "upstreamCompletes"),
    diverges: r#"countCountsElementsTest step 4 UpstreamCompletes.value: expected {"tag":"Num","value":4}, got {"tag":"Num","value":3}"#,
  },
  Mutant {
    name: "BugContramapForgetsIncrement",
    run: "contramapTransformsInputTest",
    edits: &[("xs.foldl(0, (acc, x) => acc + x + 1)", "xs.foldl(0, (acc, x) => acc + x)")],
    violates: ("contramapIncrementsEveryElement", "upstreamCompletes"),
    diverges: r#"contramapTransformsInputTest step 3 UpstreamCompletes.value: expected {"tag":"Num","value":4}, got {"tag":"Num","value":6}"#,
  },
  Mutant {
    name: "BugIgnoreLeavesAbruptPending",
    run: "ignoreFailsAbruptlyOnShutdownTest",
    edits: &[("value: abruptValue(state.operator)", "value: Pending")],
    violates: ("valueMatchesTerminalState", "materializerShutsDown"),
    diverges: r#"ignoreFailsAbruptlyOnShutdownTest step 1 MaterializerShutsDown.value: expected {"tag":"Pending"}, got {"tag":"Abrupt","value":{"tag":"IgnoreSinkStage"}}"#,
  },
  Mutant {
    name: "BugForallDoesNotShortCircuit",
    run: "forallShortCircuitsOnMismatchTest",
    edits: &[("| Forall => BoolVal(false)", "| Forall => BoolVal(true)")],
    violates: ("forallShortCircuitsFalse", "give"),
    diverges: r#"forallShortCircuitsOnMismatchTest step 2 Give.value: expected {"tag":"BoolVal","value":true}, got {"tag":"BoolVal","value":false}"#,
  },
  Mutant {
    name: "BugCombineEmptyDoesNotCancel",
    run: "combineEmptyCancelsImmediatelyTest",
    edits: &[("op == CancelledSink or op == CombineEmpty", "op == CancelledSink")],
    violates: ("cancelledSinksCancelImmediately", "init"),
    diverges: r#"combineEmptyCancelsImmediatelyTest step 0 Begin.upstream: expected {"tag":"Asked"}, got {"tag":"Cancelled"}"#,
  },
  Mutant {
    name: "BugSingleRoutedBypassesStrategy",
    run: "combineSingleRoutedTest",
    edits: &[("    op == CombineSingleRouted\n", "    false\n")],
    violates: ("routedStrategySeesEveryElement", "give"),
    diverges: "combineSingleRoutedTest step 1 Give.routed: expected 0, got 1",
  },
  Mutant {
    name: "BugSingleTransformedBypassesStrategy",
    run: "combineSingleTransformedTest",
    edits: &[("op == CombineSingleTransformed or\n", "false or\n")],
    violates: ("routedStrategySeesEveryElement", "give"),
    diverges: "combineSingleTransformedTest step 1 Give.routed: expected 0, got 1",
  },
  Mutant {
    name: "BugForeachIsOneStage",
    run: "foreachAbortsInIgnoreSinkTest",
    edits: &[("      op == Foreach or\n", "")],
    violates: ("foreachEndsInIgnoreSink", "materializerShutsDown"),
    diverges: r#"foreachAbortsInIgnoreSinkTest step 2 MaterializerShutsDown.value: expected {"tag":"Abrupt","value":{"tag":"OtherStage"}}, got {"tag":"Abrupt","value":{"tag":"IgnoreSinkStage"}}"#,
  },
  Mutant {
    name: "BugForeachCountsTheRejectedElement",
    run: "foreachRestartsOnFailureTest",
    edits: &[("xs.select(x => x != POISON).length()", "xs.length()")],
    violates: ("foreachSkipsWhatItsFunctionRejects", "upstreamCompletes"),
    diverges: r#"foreachRestartsOnFailureTest step 4 UpstreamCompletes.value: expected {"tag":"Num","value":3}, got {"tag":"Num","value":2}"#,
  },
  Mutant {
    name: "BugBranchesStayPending",
    run: "combineManyFansOutTest",
    edits: &[(
      "allBranches(state.operator, branchValue(state.operator, state.given))",
      "allBranches(state.operator, Pending)",
    )],
    violates: ("everyBranchEndsWithTheStream", "upstreamCompletes"),
    diverges: r#"combineManyFansOutTest step 3 UpstreamCompletes.branches: expected [{"tag":"Pending"},{"tag":"Pending"},{"tag":"Pending"}], got [{"tag":"Num","value":2},{"tag":"Num","value":2},{"tag":"Num","value":2}]"#,
  },
  Mutant {
    name: "BugOneBranchMissesAnElement",
    run: "combineManyTransformedTest",
    edits: &[("Num(sumTransformed(xs)) else Num(xs.length())", "Num(sumTransformed(xs) - 10) else Num(xs.length())")],
    violates: ("combinedValueAddsTheBranches", "upstreamCompletes"),
    diverges: r#"combineManyTransformedTest step 3 UpstreamCompletes.branches: expected [{"tag":"Num","value":20},{"tag":"Num","value":20},{"tag":"Num","value":20}], got [{"tag":"Num","value":30},{"tag":"Num","value":30},{"tag":"Num","value":30}]"#,
  },
];

/// Where the replay leaves the model when the fan-out strategy lets the last branch go on after the sender.
const LAST_BRANCH_GOES_ON: &[(&str, &str)] = &[
  (
    "combineManyFansOutTest",
    r#"step 3 UpstreamCompletes.branches: expected [{"tag":"Num","value":2},{"tag":"Num","value":2},{"tag":"Num","value":2}], got [{"tag":"Num","value":2},{"tag":"Num","value":2},{"tag":"Pending"}]"#,
  ),
  (
    "combineManyTransformedTest",
    r#"step 3 UpstreamCompletes.branches: expected [{"tag":"Num","value":30},{"tag":"Num","value":30},{"tag":"Num","value":30}], got [{"tag":"Num","value":30},{"tag":"Num","value":30},{"tag":"Pending"}]"#,
  ),
];

/// Where the replay leaves the model when the fan-out strategy fails the last branch after the sender.
const LAST_BRANCH_FAILS: &[(&str, &str)] = &[
  (
    "combineManyFansOutTest",
    r#"step 3 UpstreamCompletes.branches: expected [{"tag":"Num","value":2},{"tag":"Num","value":2},{"tag":"Num","value":2}], got [{"tag":"Num","value":2},{"tag":"Num","value":2},{"tag":"FailedByUpstream"}]"#,
  ),
  (
    "combineManyTransformedTest",
    r#"step 3 UpstreamCompletes.branches: expected [{"tag":"Num","value":30},{"tag":"Num","value":30},{"tag":"Num","value":30}], got [{"tag":"Num","value":30},{"tag":"Num","value":30},{"tag":"FailedByUpstream"}]"#,
  ),
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Operator {
  Count,
  CancelledSink,
  Ignore,
  Never,
  Foreach,
  Contramap,
  Forall,
  NoneOf,
  Exists,
  CombineEmpty,
  CombineSingleBypass,
  CombineSingleRouted,
  CombineSingleTransformed,
  CombineMat,
  CombineMatTransformed,
  CombineMany,
  CombineManyTransformed,
  PreMaterialized,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Strategy {
  Stop,
  Restart,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Upstream {
  Asked,
  Waiting,
  Completed,
  Failed,
  Cancelled,
  Aborted,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum AbortedStage {
  IgnoreSinkStage,
  OtherStage,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Value {
  Pending,
  Done,
  BoolVal(bool),
  Num(i64),
  FailedByUpstream,
  FailedByFunction,
  Abrupt(AbortedStage),
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  upstream: Upstream,
  value: Value,
  /// Calls of the function that the user gave to the fan-out strategy.
  routed: i64,
  /// The outcome of each combined sink, in the order of the sinks.
  branches: Vec<Value>,
}

/// A combined sink, seen through its own materialized value.
enum Branch {
  Count(SinkValue<i64>),
  /// `Sink::foreach`, which adds up what its function gives for the elements.
  Foreach {
    completion: SinkCompletion,
    sum: Arc<AtomicI64>,
  },
}

impl Branch {
  fn value(&self) -> Value {
    match self {
      | Self::Count(value) => outcome(value.value(), Value::Num),
      | Self::Foreach { completion, sum } => outcome(completion.value(), |()| Value::Num(sum.load(Ordering::SeqCst))),
    }
  }
}

/// The branches of a combined sink that has dropped their materialized values.
#[derive(Clone, Default)]
struct Branches(Arc<Mutex<Vec<(usize, Branch)>>>);

impl Branches {
  /// Sink number `index`, a `Sink::foreach` that adds up `weight` of each element.
  fn foreach<T: Send + 'static>(&self, index: usize, weight: fn(T) -> i64) -> Sink<T, NotUsed> {
    let sum = Arc::new(AtomicI64::new(0));
    let (added, branches) = (sum.clone(), self.clone());
    let sink = Sink::foreach(move |element: T| {
      added.fetch_add(weight(element), Ordering::SeqCst);
    });
    sink.map_materialized_value(move |completion| {
      let branch = Branch::Foreach { completion, sum: sum.clone() };
      branches.0.lock().expect("branches").push((index, branch));
      NotUsed
    })
  }

  /// The `count` sinks that the stream has materialized, in the order of the sinks.
  fn materialized(self, count: usize) -> Handle {
    let mut branches = mem::take(&mut *self.0.lock().expect("branches"));
    branches.sort_by_key(|(index, _)| *index);
    assert_eq!(branches.iter().map(|(index, _)| *index).collect::<Vec<_>>(), (0..count).collect::<Vec<_>>());
    Handle::Combined(branches.into_iter().map(|(_, branch)| branch).collect())
  }
}

/// What a fan-out strategy that differs from Pekko's `Broadcast` does with its last branch once the sender has
/// completed. The sender sees no difference.
#[derive(Clone, Copy)]
enum LastBranch {
  GoesOn,
  Fails,
}

/// `Broadcast(n)`, or one with a wrong last branch.
fn broadcast<T: Clone + Send + Sync + 'static>(
  outputs: usize,
  last_branch: Option<LastBranch>,
) -> GraphFragment<UniformFanOutShape<T>, NotUsed> {
  let bare = Broadcast::<T>::new(outputs, false).expect("broadcast");
  let Some(last_branch) = last_branch else {
    return GraphFragment::from_stage(bare);
  };
  GraphFragment::new(move |builder| {
    let shape = builder.add(bare);
    let concat = builder.add(Concat::<T>::new(2).expect("two inlets"));
    let rest = match last_branch {
      | LastBranch::GoesOn => Source::never(),
      // `Concat` asks for it only after the sender has completed.
      | LastBranch::Fails => Source::from_vec_then_fail(Vec::new(), StreamError::from_message(SENDER_FAILURE)),
    };
    let (rest, value) = rest.graph().add_to(builder)?;
    builder.discard(value)?;
    let mut outlets = shape.outlets().to_vec();
    let last = outlets.pop().expect("an output");
    builder.connect(last, concat.in_port(0))?;
    builder.connect(rest, concat.in_port(1))?;
    outlets.push(concat.outlet());
    Ok((UniformFanOutShape::new(shape.inlet(), outlets), builder.not_used()))
  })
}

/// A strategy whose branches take another element type than the combined sink: ten times the element.
fn transforming(
  outputs: usize,
  calls: Arc<AtomicI64>,
  last_branch: Option<LastBranch>,
) -> GraphFragment<UniformFanOutShape<u32, i64>, NotUsed> {
  GraphFragment::new(move |builder| {
    let transform = Flow::from_function(move |element: u32| {
      calls.fetch_add(1, Ordering::SeqCst);
      i64::from(element) * 10
    });
    let (flow, value) = transform.graph().add_to(builder)?;
    builder.discard(value)?;
    let (fan_out, value) = broadcast(outputs, last_branch).add_to(builder)?;
    builder.discard(value)?;
    builder.connect(flow.outlet(), fan_out.inlet())?;
    Ok((UniformFanOutShape::new(flow.inlet(), fan_out.outlets().to_vec()), builder.not_used()))
  })
}

enum Handle {
  Count(SinkValue<i64>),
  Cancelled,
  Completion(SinkCompletion),
  Foreach(Branch),
  Contramap(SinkValue<Vec<u32>>),
  Bool(SinkValue<bool>),
  Combined(Vec<Branch>),
}

/// What the caller sees of a materialized value.
fn outcome<T>(result: Option<Result<T, StreamError>>, value: impl FnOnce(T) -> Value) -> Value {
  match result {
    | None => Value::Pending,
    | Some(Ok(result)) => value(result),
    | Some(Err(error)) => map_error(&error),
  }
}

fn map_error(error: &StreamError) -> Value {
  if let Some(abrupt) = error.downcast_ref::<AbruptStageTerminationError>() {
    let ignore = AbruptStageTerminationError::new("ignoreSink");
    return Value::Abrupt(if *abrupt == ignore { AbortedStage::IgnoreSinkStage } else { AbortedStage::OtherStage });
  }
  if error.to_string() == SENDER_FAILURE {
    return Value::FailedByUpstream;
  }
  Value::FailedByFunction
}

/// The sum that the caller makes of the values of the combined sinks, once all have ended.
fn combined(branches: &[Value]) -> Value {
  let mut sum = 0;
  for branch in branches {
    match branch {
      | Value::Num(value) => sum += value,
      | other => return *other,
    }
  }
  Value::Num(sum)
}

fn apply_strategy<M: Send + 'static>(sink: Sink<u32, M>, strategy: Strategy) -> Sink<u32, M> {
  match strategy {
    | Strategy::Stop => sink,
    | Strategy::Restart => sink.with_attributes(Attributes::supervision_strategy(SupervisionDecider::restarting())),
  }
}

struct SinkBench {
  system: RestingSystem,
  sender: PortUser,
  operator: Operator,
  handle: Handle,
  routed: Arc<AtomicI64>,
  sender_end: Option<Upstream>,
}

impl SinkBench {
  fn start(mut system: RestingSystem, operator: Operator, strategy: Strategy, last_branch: Option<LastBranch>) -> Self {
    let sender = PortUser::default();
    let stage = sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0));
    let source = Source::from_graph(GraphFragment::from_stage(stage));
    let mat = &system.materializer;
    let routed = Arc::new(AtomicI64::new(0));

    let handle = match operator {
      | Operator::Count => Handle::Count(source.run_with(&Sink::count(), mat).expect("count runs")),
      | Operator::CancelledSink => {
        source.run_with(&Sink::cancelled(), mat).expect("cancelled runs");
        Handle::Cancelled
      },
      | Operator::Ignore => Handle::Completion(source.run_with(&Sink::ignore(), mat).expect("ignore runs")),
      | Operator::Never => Handle::Completion(source.run_with(&Sink::never(), mat).expect("never runs")),
      | Operator::Foreach => {
        let sum = Arc::new(AtomicI64::new(0));
        let counter = sum.clone();
        let sink = Sink::foreach(move |element: u32| {
          assert_ne!(element, POISON, "poison");
          counter.fetch_add(1, Ordering::SeqCst);
        });
        let completion = source.run_with(&apply_strategy(sink, strategy), mat).expect("foreach runs");
        Handle::Foreach(Branch::Foreach { completion, sum })
      },
      | Operator::Contramap => {
        let sink = Sink::seq().contramap(|x: u32| x + 1);
        Handle::Contramap(source.run_with(&sink, mat).expect("contramap runs"))
      },
      | Operator::Forall => {
        let sink = apply_strategy(
          Sink::forall(|x: u32| {
            assert_ne!(x, POISON, "poison");
            x != TRIGGER
          }),
          strategy,
        );
        Handle::Bool(source.run_with(&sink, mat).expect("forall runs"))
      },
      | Operator::NoneOf => {
        let sink = apply_strategy(
          Sink::none(|x: u32| {
            assert_ne!(x, POISON, "poison");
            x == TRIGGER
          }),
          strategy,
        );
        Handle::Bool(source.run_with(&sink, mat).expect("none runs"))
      },
      | Operator::Exists => {
        let sink = apply_strategy(
          Sink::exists(|x: u32| {
            assert_ne!(x, POISON, "poison");
            x == TRIGGER
          }),
          strategy,
        );
        Handle::Bool(source.run_with(&sink, mat).expect("exists runs"))
      },
      | Operator::CombineEmpty => {
        let sink = Sink::combine(Vec::<Sink<u32, SinkValue<i64>>>::new(), |n| broadcast(n, None));
        let counts = source.run_with(&sink, mat).expect("combine empty runs");
        Handle::Combined(counts.into_iter().map(Branch::Count).collect())
      },
      | Operator::CombineSingleBypass => {
        let sink = Sink::combine(vec![Sink::count()], |n| {
          let fragment = broadcast(n, None);
          assert!(fragment.is_type_preserving_fan_out(), "bare Broadcast must be type-preserving");
          fragment
        });
        let counts = source.run_with(&sink, mat).expect("combine bypass runs");
        Handle::Combined(counts.into_iter().map(Branch::Count).collect())
      },
      | Operator::CombineSingleRouted => {
        let calls = routed.clone();
        let sink = Sink::combine(vec![Sink::count()], |n| {
          let partitioner = move |_: &u32| {
            calls.fetch_add(1, Ordering::SeqCst);
            0
          };
          let fragment = GraphFragment::from_stage(Partition::new(n, partitioner).expect("partition"));
          assert!(!fragment.is_type_preserving_fan_out(), "Partition must not be type-preserving");
          fragment
        });
        let counts = source.run_with(&sink, mat).expect("combine routed runs");
        Handle::Combined(counts.into_iter().map(Branch::Count).collect())
      },
      | Operator::CombineSingleTransformed => {
        let branches = Branches::default();
        let sink =
          Sink::combine(vec![branches.foreach(0, |element| element)], |n| transforming(n, routed.clone(), last_branch));
        source.run_with(&sink, mat).expect("combine transformed runs");
        branches.materialized(1)
      },
      | Operator::CombineMat => {
        let sink = Sink::combine_mat(Sink::count(), Sink::count(), |n| broadcast(n, last_branch), |a, b| [a, b]);
        let counts = source.run_with(&sink, mat).expect("combine_mat runs");
        Handle::Combined(counts.into_iter().map(Branch::Count).collect())
      },
      | Operator::CombineMatTransformed => {
        let branches = Branches::default();
        let sink = Sink::combine_mat(
          branches.foreach(0, |element| element),
          branches.foreach(1, |element| element),
          |n| transforming(n, routed.clone(), last_branch),
          |_, _| NotUsed,
        );
        source.run_with(&sink, mat).expect("combine_mat transformed runs");
        branches.materialized(2)
      },
      | Operator::CombineMany => {
        let branches = Branches::default();
        let [first, second, third] = [0, 1, 2].map(|index| branches.foreach(index, |_: u32| 1));
        let sink = Sink::combine_many(first, second, vec![third], |n| broadcast(n, last_branch));
        source.run_with(&sink, mat).expect("combine_many runs");
        branches.materialized(3)
      },
      | Operator::CombineManyTransformed => {
        let branches = Branches::default();
        let [first, second, third] = [0, 1, 2].map(|index| branches.foreach(index, |element: i64| element));
        let strategy = |n| transforming(n, routed.clone(), last_branch);
        let sink = Sink::combine_many(first, second, vec![third], strategy);
        source.run_with(&sink, mat).expect("combine_many transformed runs");
        branches.materialized(3)
      },
      | Operator::PreMaterialized => {
        let (value, sink) = Sink::count().pre_materialize(mat).expect("pre_materialize runs");
        source.run_with(&sink, mat).expect("outer stream runs");
        Handle::Count(value)
      },
    };
    system.rest();
    Self { system, sender, operator, handle, routed, sender_end: None }
  }

  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Give" => self.sender.act(Act::Give(pick::<u32>(step, "element"))),
      | "UpstreamCompletes" => {
        self.sender_end = Some(Upstream::Completed);
        self.sender.act(Act::Complete);
      },
      | "UpstreamFails" => {
        self.sender_end = Some(Upstream::Failed);
        self.sender.act(Act::Fail(StreamError::from_message(SENDER_FAILURE)));
      },
      | "MaterializerShutsDown" => {
        self.sender_end = Some(Upstream::Aborted);
        self.system.materializer.shutdown();
      },
      | "Idle" => {},
      | other => panic!("unknown action `{other}`"),
    }
    self.system.rest();
  }

  fn seen(&self) -> Seen {
    let sight = self.sender.sight();
    let upstream = self.sender_end.unwrap_or_else(|| {
      if sight.output_end.is_some() {
        Upstream::Cancelled
      } else if sight.asked {
        Upstream::Asked
      } else {
        Upstream::Waiting
      }
    });
    let branches: Vec<_> = match &self.handle {
      | Handle::Combined(branches) => branches.iter().map(Branch::value).collect(),
      | _ => Vec::new(),
    };
    let value = match &self.handle {
      | Handle::Count(value) => self.count(value),
      | Handle::Cancelled => Value::Done,
      | Handle::Completion(completion) => outcome(completion.value(), |()| Value::Done),
      | Handle::Foreach(foreach) => foreach.value(),
      | Handle::Contramap(value) => {
        outcome(value.value(), |elements| Value::Num(elements.into_iter().map(i64::from).sum()))
      },
      | Handle::Bool(value) => outcome(value.value(), Value::BoolVal),
      | Handle::Combined(_) => combined(&branches),
    };
    Seen { upstream, value, routed: self.routed.load(Ordering::SeqCst), branches }
  }

  /// The value of `Sink::count`. A pre-materialized one ends with the outer stream, whose termination reaches it
  /// as the failure of its publisher.
  fn count(&self, value: &SinkValue<i64>) -> Value {
    match value.value() {
      | Some(Err(error))
        if self.operator == Operator::PreMaterialized && error.downcast_ref::<AbruptTerminationError>().is_some() =>
      {
        Value::Abrupt(AbortedStage::OtherStage)
      },
      | result => outcome(result, Value::Num),
    }
  }
}

struct SinkCombinatorsDriver {
  threads: bool,
  last_branch: Option<LastBranch>,
  bench: Option<SinkBench>,
}

impl SinkCombinatorsDriver {
  const fn on_this_thread() -> Self {
    Self { threads: false, last_branch: None, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, last_branch: None, bench: None }
  }

  /// Combines the sinks with a fan-out strategy whose last branch does not end as the sender does.
  const fn with_last_branch(last_branch: LastBranch) -> Self {
    Self { threads: false, last_branch: Some(last_branch), bench: None }
  }
}

impl ReplayDriver for SinkCombinatorsDriver {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Begin" {
      let operator: Operator = pick(step, "operator");
      let strategy: Strategy = pick(step, "strategy");
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(SinkBench::start(system, operator, strategy, self.last_branch));
      return Ok(());
    }
    self.bench.as_mut().expect("Begin comes first").play(step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("Begin comes first").seen())
  }
}

impl Driver for SinkCombinatorsDriver {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<SinkCombinatorsDriver> for Seen {
  fn from_driver(driver: &SinkCombinatorsDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for SinkCombinatorsDriver {
  fn drop(&mut self) {
    if let Some(bench) = self.bench.take() {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn sink_combinators_replays_the_runs() {
  replay_mbt(SPEC, RUNS, SinkCombinatorsDriver::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn sink_combinators_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, SinkCombinatorsDriver::on_threads);
}

#[test]
fn sink_combinators_follows_the_cached_runs() {
  replay_cached_runs("sink_combinators_contract", RUNS, SinkCombinatorsDriver::on_this_thread);
}

#[test]
fn sink_combinators_follows_the_cached_runs_on_threads() {
  replay_cached_runs("sink_combinators_contract", RUNS, SinkCombinatorsDriver::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn sink_combinators_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, SinkCombinatorsDriver::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn sink_combinators_rejects_a_wrong_last_branch() {
  let driver = SinkCombinatorsDriver::with_last_branch;
  assert_rejects_run_mutants(SPEC, LAST_BRANCH_GOES_ON, || driver(LastBranch::GoesOn));
  assert_rejects_run_mutants(SPEC, LAST_BRANCH_FAILS, || driver(LastBranch::Fails));
}
