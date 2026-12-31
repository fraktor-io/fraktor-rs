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

use std::sync::{
  atomic::{AtomicI64, Ordering},
  Arc,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, AbruptTerminationError, StreamError},
  graph_ops::{
    junction::{Broadcast, Partition},
    GraphFragment,
  },
  operators::{basic_sources_sinks::SinkValue, sink::SinkCompletion},
  shape::Outlet,
  supervision::SupervisionDecider,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant},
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
  ("contramapTransformsInputTest", 4),
  ("forallShortCircuitsOnMismatchTest", 4),
  ("forallRestartsOnFailureTest", 4),
  ("noneRestartsThenShortCircuitsTest", 4),
  ("existsShortCircuitsAndRestartsTest", 4),
  ("existsMatchesTriggerTest", 4),
  ("combineEmptyCancelsImmediatelyTest", 1),
  ("combineSingleBypassTest", 4),
  ("combineSingleRoutedTest", 4),
  ("combineMatCombinesBothTest", 4),
  ("combineManyFansOutTest", 4),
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
    edits: &[(
      "state' = { ...state, upstream: Aborted, value: Abrupt }",
      "state' = { ...state, upstream: Aborted, value: Pending }",
    )],
    violates: ("valueMatchesTerminalState", "materializerShutsDown"),
    diverges: r#"ignoreFailsAbruptlyOnShutdownTest step 1 MaterializerShutsDown.value: expected {"tag":"Pending"}, got {"tag":"Abrupt"}"#,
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
  CombineMat,
  CombineMany,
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
enum Value {
  Pending,
  Done,
  BoolVal(bool),
  Num(i64),
  FailedByUpstream,
  FailedByFunction,
  Abrupt,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  upstream: Upstream,
  value: Value,
  /// Calls of the partitioner that the user gave to the fan-out strategy.
  routed: i64,
}

enum Handle {
  Count(SinkValue<i64>),
  Cancelled,
  Completion(SinkCompletion),
  Foreach { completion: SinkCompletion, seen: Arc<AtomicI64> },
  Contramap(SinkValue<Vec<u32>>),
  Bool(SinkValue<bool>),
  CombineEmpty(Vec<SinkValue<i64>>),
  CombineCounts(Vec<SinkValue<i64>>),
  CombinePair(SinkValue<i64>, SinkValue<i64>),
  CombineMany { seen: Arc<AtomicI64> },
}

fn map_error(error: &StreamError, allow_abrupt_termination: bool) -> Value {
  if error.downcast_ref::<AbruptStageTerminationError>().is_some()
    || (allow_abrupt_termination && error.downcast_ref::<AbruptTerminationError>().is_some())
  {
    return Value::Abrupt;
  }
  if error.to_string() == SENDER_FAILURE {
    return Value::FailedByUpstream;
  }
  Value::FailedByFunction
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
  fn start(mut system: RestingSystem, operator: Operator, strategy: Strategy) -> Self {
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
        let seen = Arc::new(AtomicI64::new(0));
        let counter = seen.clone();
        let sink = Sink::foreach(move |_| {
          counter.fetch_add(1, Ordering::SeqCst);
        });
        Handle::Foreach { completion: source.run_with(&sink, mat).expect("foreach runs"), seen }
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
        let sink = Sink::combine(Vec::<Sink<u32, SinkValue<i64>>>::new(), |n| {
          GraphFragment::from_stage(Broadcast::new(n, false).expect("broadcast"))
        });
        Handle::CombineEmpty(source.run_with(&sink, mat).expect("combine empty runs"))
      },
      | Operator::CombineSingleBypass => {
        let sink = Sink::combine(vec![Sink::count()], |n| {
          let fragment = GraphFragment::from_stage(Broadcast::new(n, false).expect("broadcast"));
          assert!(fragment.is_type_preserving_fan_out(), "bare Broadcast must be type-preserving");
          fragment
        });
        Handle::CombineCounts(source.run_with(&sink, mat).expect("combine bypass runs"))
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
        Handle::CombineCounts(source.run_with(&sink, mat).expect("combine routed runs"))
      },
      | Operator::CombineMat => {
        let sink = Sink::combine_mat(
          Sink::count(),
          Sink::count(),
          |n| GraphFragment::from_stage(Broadcast::new(n, false).expect("broadcast")),
          |a, b| (a, b),
        );
        let (a, b) = source.run_with(&sink, mat).expect("combine_mat runs");
        Handle::CombinePair(a, b)
      },
      | Operator::CombineMany => {
        let seen = Arc::new(AtomicI64::new(0));
        let mk = |counter: Arc<AtomicI64>| {
          Sink::foreach(move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
          })
        };
        let sink = Sink::combine_many(mk(seen.clone()), mk(seen.clone()), vec![mk(seen.clone())], |n| {
          GraphFragment::from_stage(Broadcast::new(n, false).expect("broadcast"))
        });
        source.run_with(&sink, mat).expect("combine_many runs");
        Handle::CombineMany { seen }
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
    let allow_abrupt_termination = matches!(self.operator, Operator::PreMaterialized);
    let value = match &self.handle {
      | Handle::Count(v) => match v.value() {
        | None => Value::Pending,
        | Some(Ok(n)) => Value::Num(n),
        | Some(Err(e)) => map_error(&e, allow_abrupt_termination),
      },
      | Handle::Cancelled => Value::Done,
      | Handle::Completion(c) => match c.value() {
        | None => Value::Pending,
        | Some(Ok(())) => Value::Done,
        | Some(Err(e)) => map_error(&e, false),
      },
      | Handle::Foreach { completion, seen } => match completion.value() {
        | None => Value::Pending,
        | Some(Ok(())) => Value::Num(seen.load(Ordering::SeqCst)),
        | Some(Err(e)) => map_error(&e, false),
      },
      | Handle::Contramap(v) => match v.value() {
        | None => Value::Pending,
        | Some(Ok(xs)) => Value::Num(xs.into_iter().map(i64::from).sum()),
        | Some(Err(e)) => map_error(&e, false),
      },
      | Handle::Bool(v) => match v.value() {
        | None => Value::Pending,
        | Some(Ok(b)) => Value::BoolVal(b),
        | Some(Err(e)) => map_error(&e, false),
      },
      | Handle::CombineEmpty(vs) => {
        assert!(vs.is_empty(), "empty combine must materialize empty Vec");
        Value::Num(0)
      },
      | Handle::CombineCounts(vs) => {
        assert_eq!(vs.len(), 1);
        match vs[0].value() {
          | None => Value::Pending,
          | Some(Ok(n)) => Value::Num(n),
          | Some(Err(e)) => map_error(&e, false),
        }
      },
      | Handle::CombinePair(a, b) => match (a.value(), b.value()) {
        | (Some(Ok(x)), Some(Ok(y))) => Value::Num(x + y),
        | (Some(Err(e)), _) | (_, Some(Err(e))) => map_error(&e, false),
        | _ => Value::Pending,
      },
      | Handle::CombineMany { seen } => match self.sender_end {
        | None => Value::Pending,
        | Some(Upstream::Completed) => Value::Num(seen.load(Ordering::SeqCst)),
        | Some(Upstream::Failed) => Value::FailedByUpstream,
        | Some(Upstream::Aborted) => Value::Abrupt,
        | Some(_) => Value::Pending,
      },
    };
    Seen { upstream, value, routed: self.routed.load(Ordering::SeqCst) }
  }
}

struct SinkCombinatorsDriver {
  threads: bool,
  bench: Option<SinkBench>,
}

impl SinkCombinatorsDriver {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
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
      self.bench = Some(SinkBench::start(system, operator, strategy));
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
