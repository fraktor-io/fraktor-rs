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

//! Replays `specs/interface/last_reduce_sink_contract.qnt` on `HeadSink`, `Sink::last`,
//! `Sink::last_option` and `Sink::try_reduce` behind an upstream that does only what the spec says.

use std::{error::Error, fmt};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, NoSuchElementError, StreamError},
  graph_ops::{GraphFragment, GraphStage},
  operators::{
    basic_sources_sinks::{HeadSink, SinkValue},
    SinkStage,
  },
  shape::{Inlet, Outlet},
  stage::{CreateContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::Keep,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/last_reduce_sink_contract.qnt";
const POISON: u32 = 50;

const RUNS: &[(&str, usize)] = &[
  ("headTest", 2),
  ("headOfABrokenStreamTest", 2),
  ("headOfAnEmptyStreamTest", 2),
  ("lastTest", 5),
  ("lastOfABrokenStreamTest", 2),
  ("lastOfAStreamThatBreaksLateTest", 3),
  ("lastOfAnEmptyStreamTest", 2),
  ("lastOptionTest", 4),
  ("lastOptionOfABrokenStreamTest", 2),
  ("lastOptionOfAnEmptyStreamTest", 2),
  ("reduceTest", 5),
  ("reduceOfABrokenStreamTest", 3),
  ("reduceStopsTest", 4),
  ("reduceResumesTest", 5),
  ("reduceRestartsTest", 5),
  ("reduceRestartsWithNothingBehindTest", 4),
  ("reduceTakesTheFirstElementAsItIsTest", 4),
  ("reduceOfAnEmptyStreamTest", 2),
  ("stopLeavesLastOpenTest", 4),
  ("stopLeavesLastOptionOpenTest", 2),
  ("stopFailsHeadTest", 2),
  ("stopFailsReduceTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugHeadWaitsForTheEnd",
    run: "headTest",
    edits: &[("{ ...taken, upstream: Cancelled, value: Gave(element) }", "{ ...taken, value: Gave(element) }")],
    violates: ("headGivesTheFirstElementAndCancels", "give"),
    diverges: r#"headTest step 1 Give.upstream: expected {"tag":"Asked"}, got {"tag":"Cancelled"}"#,
  },
  // `HeadSink` before this contract covered it: the failure of an empty stream had no type of its own.
  Mutant {
    name: "BugHeadFailsWithoutAType",
    run: "headOfAnEmptyStreamTest",
    edits: &[("| Head => NoSuchElement(HEAD_OF_EMPTY_STREAM)", "| Head => FailedWithTheUpstream")],
    violates: ("headOfAnEmptyStreamNamesItself", "upstreamCompletes"),
    diverges: r#"headOfAnEmptyStreamTest step 1 UpstreamCompletes.value: expected {"tag":"FailedWithTheUpstream"}, got {"tag":"NoSuchElement","value":"head of empty stream"}"#,
  },
  Mutant {
    name: "BugLastGivesTheFirstElement",
    run: "lastOptionTest",
    edits: &[(
      "reduced(s.strategy, kept, element) else Something(element))",
      "reduced(s.strategy, kept, element) else if (kept == Nothing) Something(element) else kept)",
    )],
    violates: ("lastGivesTheLastElement", "upstreamCompletes"),
    diverges: r#"lastOptionTest step 3 UpstreamCompletes.value: expected {"tag":"Gave","value":1}, got {"tag":"Gave","value":2}"#,
  },
  Mutant {
    name: "BugLastSharesTheMessageOfReduce",
    run: "lastOfAnEmptyStreamTest",
    edits: &[("| Last => NoSuchElement(LAST_OF_EMPTY_STREAM)", "| Last => NoSuchElement(REDUCE_OVER_EMPTY_STREAM)")],
    violates: ("lastOfAnEmptyStreamNamesItself", "upstreamCompletes"),
    diverges: r#"lastOfAnEmptyStreamTest step 1 UpstreamCompletes.value: expected {"tag":"NoSuchElement","value":"reduce over empty stream"}, got {"tag":"NoSuchElement","value":"last of empty stream"}"#,
  },
  Mutant {
    name: "BugLastOptionFailsWithoutAnElement",
    run: "lastOptionOfAnEmptyStreamTest",
    edits: &[("| LastOption => GaveNone", "| LastOption => NoSuchElement(LAST_OF_EMPTY_STREAM)")],
    violates: ("lastOptionNeverMissesAnElement", "upstreamCompletes"),
    diverges: r#"lastOptionOfAnEmptyStreamTest step 1 UpstreamCompletes.value: expected {"tag":"NoSuchElement","value":"last of empty stream"}, got {"tag":"GaveNone"}"#,
  },
  // `Reduce` before this contract: the failure of an empty stream had no type of its own.
  Mutant {
    name: "BugReduceFailsWithoutAType",
    run: "reduceOfAnEmptyStreamTest",
    edits: &[("| Reduce => NoSuchElement(REDUCE_OVER_EMPTY_STREAM)", "| Reduce => FailedWithTheUpstream")],
    violates: ("reduceOfAnEmptyStreamNamesItself", "upstreamCompletes"),
    diverges: r#"reduceOfAnEmptyStreamTest step 1 UpstreamCompletes.value: expected {"tag":"FailedWithTheUpstream"}, got {"tag":"NoSuchElement","value":"reduce over empty stream"}"#,
  },
  Mutant {
    name: "BugRestartKeepsTheReduction",
    run: "reduceRestartsWithNothingBehindTest",
    edits: &[("else if (strategy == Restart) Nothing", "else if (strategy == Restart) kept")],
    violates: ("aRestartEmptiesTheReduction", "upstreamCompletes"),
    diverges: r#"reduceRestartsWithNothingBehindTest step 3 UpstreamCompletes.value: expected {"tag":"Gave","value":1}, got {"tag":"NoSuchElement","value":"reduce over empty stream"}"#,
  },
  Mutant {
    name: "BugABrokenStreamCountsAsEmpty",
    run: "lastOfABrokenStreamTest",
    edits: &[(
      "state' = { ...state, upstream: Broken, value: FailedWithTheUpstream }",
      "state' = { ...state, upstream: Broken, value: answerWithoutAValue(state.operator) }",
    )],
    violates: ("theFirstErrorIsKept", "upstreamBreaks"),
    diverges: r#"lastOfABrokenStreamTest step 1 UpstreamBreaks.value: expected {"tag":"NoSuchElement","value":"last of empty stream"}, got {"tag":"FailedWithTheUpstream"}"#,
  },
  // `TakeLastSink` before this contract: it had a `postStop`.
  Mutant {
    name: "BugLastHearsTheStop",
    run: "stopLeavesLastOpenTest",
    edits: &[("if (hearsTheStop(s.operator)) Abrupt else Pending", "Abrupt")],
    violates: ("onlyHeadAndReduceHearTheStop", "materializerStops"),
    diverges: r#"stopLeavesLastOpenTest step 2 MaterializerStops.value: expected {"tag":"Abrupt"}, got {"tag":"Pending"}"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Operator {
  Head,
  Last,
  LastOption,
  Reduce,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Strategy {
  Stop,
  Resume,
  Restart,
}

impl Strategy {
  fn decider(self) -> SupervisionDecider {
    match self {
      | Self::Stop => SupervisionDecider::stopping(),
      | Self::Resume => SupervisionDecider::resuming(),
      | Self::Restart => SupervisionDecider::restarting(),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Upstream {
  Asked,
  Completed,
  Broken,
  Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Value {
  Pending,
  Gave(u32),
  GaveNone,
  NoSuchElement(String),
  FailedWithTheUpstream,
  FailedWithTheFunction,
  Abrupt,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  operator: Operator,
  strategy: Strategy,
  given: Vec<u32>,
  upstream: Upstream,
  stopped: bool,
  value: Value,
}

/// The error of the reducing function.
#[derive(Debug)]
struct Poisoned;

impl fmt::Display for Poisoned {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the function does not take this element")
  }
}

impl Error for Poisoned {}

fn add(sum: &mut u32, element: u32) -> Result<(), Poisoned> {
  if element == POISON {
    return Err(Poisoned);
  }
  *sum += element;
  Ok(())
}

/// `Sink.head`: [`HeadSink`] with its inlet.
struct Head;

impl GraphStage for Head {
  type Mat = SinkValue<u32>;
  type Shape = Inlet<u32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Inlet<u32> {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    _outlets: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, SinkValue<u32>), StreamError> {
    HeadSink::new().create_logic_and_materialized_value(inlets[0], cx)
  }
}

enum Answer {
  Element(SinkValue<u32>),
  Option(SinkValue<Option<u32>>),
}

impl Answer {
  fn value(&self) -> Option<Result<Option<u32>, StreamError>> {
    match self {
      | Self::Element(value) => value.value().map(|end| end.map(Some)),
      | Self::Option(value) => value.value(),
    }
  }
}

struct Bench {
  system: RestingSystem,
  operator: Operator,
  strategy: Strategy,
  given: Vec<u32>,
  upstream_end: Option<Upstream>,
  stopped: bool,
  upstream: PortUser,
  cause: StreamError,
  answer: Answer,
}

impl Bench {
  fn start(system: RestingSystem, operator: Operator, strategy: Strategy) -> Self {
    let upstream = PortUser::default();
    let stage = upstream.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0));
    let source = Source::from_graph(GraphFragment::from_stage(stage));
    let run = |sink: Sink<u32, SinkValue<u32>>| {
      let sink = sink.add_attributes(Attributes::supervision_strategy(strategy.decider()));
      source.clone().to_mat(sink, Keep::right).run(&system.materializer).expect("a running stream")
    };
    let answer = match operator {
      | Operator::Head => Answer::Element(run(Sink::from_graph(GraphFragment::from_stage(Head)))),
      | Operator::Last => Answer::Element(run(Sink::last())),
      | Operator::Reduce => Answer::Element(run(Sink::try_reduce(add))),
      | Operator::LastOption => {
        Answer::Option(source.run_with(&Sink::last_option(), &system.materializer).expect("a running stream"))
      },
    };
    let cause = StreamError::from_message("the upstream broke");
    let mut bench =
      Self { system, operator, strategy, given: vec![], upstream_end: None, stopped: false, upstream, cause, answer };
    bench.system.rest();
    bench
  }

  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Give" => {
        let element = pick(step, "element");
        self.given.push(element);
        self.upstream.act(Act::Give(element));
      },
      | "UpstreamCompletes" => {
        self.upstream_end = Some(Upstream::Completed);
        self.upstream.act(Act::Complete);
      },
      | "UpstreamBreaks" => {
        self.upstream_end = Some(Upstream::Broken);
        self.upstream.act(Act::Fail(self.cause.clone()));
      },
      | "MaterializerStops" => {
        self.stopped = true;
        self.system.materializer.shutdown();
      },
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn value(&self) -> Value {
    let error = match self.answer.value() {
      | None => return Value::Pending,
      | Some(Ok(Some(element))) => return Value::Gave(element),
      | Some(Ok(None)) => return Value::GaveNone,
      | Some(Err(error)) => error,
    };
    if error.same_instance(&self.cause) {
      Value::FailedWithTheUpstream
    } else if error.downcast_ref::<NoSuchElementError>().is_some() {
      Value::NoSuchElement(error.to_string())
    } else if error.downcast_ref::<Poisoned>().is_some() {
      Value::FailedWithTheFunction
    } else {
      assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "the spec has no such failure: {error}");
      Value::Abrupt
    }
  }

  fn seen(&self) -> Seen {
    let upstream = self.upstream.sight();
    Seen {
      operator: self.operator,
      strategy: self.strategy,
      given: self.given.clone(),
      upstream: match (upstream.output_end, self.upstream_end) {
        | (Some("cancelled"), _) => Upstream::Cancelled,
        | (_, Some(end)) => end,
        | _ => {
          assert!(upstream.asked, "the sink asks for the next element at once");
          Upstream::Asked
        },
      },
      stopped: self.stopped,
      value: self.value(),
    }
  }
}

struct LastReduce {
  threads: bool,
  bench: Option<Bench>,
}

impl LastReduce {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for LastReduce {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Begin" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, pick(step, "operator"), pick(step, "strategy")));
    } else {
      self.bench.as_mut().expect("a run starts with `Begin`").play(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("a run starts with `Begin`").seen())
  }
}

impl Driver for LastReduce {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<LastReduce> for Seen {
  fn from_driver(driver: &LastReduce) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for LastReduce {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = self.bench.take() {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn last_reduce_sink_replays_the_runs() {
  replay_mbt(SPEC, RUNS, LastReduce::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn last_reduce_sink_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, LastReduce::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn last_reduce_sink_follows_the_cached_runs() {
  replay_cached_runs("last_reduce_sink_contract", RUNS, LastReduce::on_this_thread);
}

/// The cached traces on the thread pools.
#[test]
fn last_reduce_sink_follows_the_cached_runs_on_threads() {
  replay_cached_runs("last_reduce_sink_contract", RUNS, LastReduce::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn last_reduce_sink_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, LastReduce::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn last_reduce_sink_rejects_the_mutants_on_threads() {
  assert_rejects_mutants(SPEC, MUTANTS, LastReduce::on_threads);
}
