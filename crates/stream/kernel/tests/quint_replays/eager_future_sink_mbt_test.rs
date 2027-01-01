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

//! Replays `specs/interface/eager_future_sink_contract.qnt` on `EagerFutureSink` between an upstream and a
//! created sink that do only what the spec says.

use std::{
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  graph_ops::{GraphFragment, GraphStage},
  operators::{basic_sources_sinks::SinkValue, lazy_future_unfold::EagerFutureSink, SinkStage},
  shape::{Inlet, Outlet},
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  traversal::{Keep, NotUsed},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{
    assert_rejects_cached_run_mutants, assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant,
  },
  port_user::{Act, PortUser, PortUserStage},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/eager_future_sink_contract.qnt";
const CAUSE: &str = "the user's code failed";

const RUNS: &[(&str, usize)] = &[
  ("completedFutureHoldsTheElementTest", 1),
  ("completedFutureHoldsTheLastElementTest", 1),
  ("completedFutureTest", 6),
  ("futureCompletesAfterAnElementTest", 5),
  ("completedFutureWithTheLastElementTest", 2),
  ("emptyUpstreamTest", 1),
  ("emptyUpstreamBeforeTheFutureTest", 2),
  ("failedFutureTest", 1),
  ("futureFailsLateTest", 2),
  ("futureFailsAfterTheUpstreamBrokeTest", 2),
  ("brokenUpstreamTest", 2),
  ("upstreamBreaksBehindAHeldElementTest", 2),
  ("upstreamCompletesBeforeTheSinkAsksTest", 2),
  ("innerLeavesTest", 3),
  ("innerLeavesWithADemandTest", 4),
  ("sinkBeforeTheFirstElementTest", 2),
  ("elementBeforeTheSinkAsksTest", 2),
  ("unusableSinkTest", 1),
  ("materializerStopsTest", 2),
];

const MUTANTS: &[Mutant<'_>] = &[
  // The stage of #3626: the result of a completed future comes before the first element, which then
  // meets an outlet without demand (`CannotPushWithoutPull`).
  Mutant {
    name: "BugResolvesBeforeTheFirstElement",
    run: "completedFutureHoldsTheElementTest",
    edits: &[(
      "resolved(greeted(started(greeting)), future)",
      "if (future == HasSink) greeted(resolved(started(greeting), future)) else resolved(greeted(started(greeting)), \
       future)",
    )],
    violates: ("theFirstElementIsHeld", "init"),
    diverges: r#"completedFutureHoldsTheElementTest step 0 Begin.inner: expected {"tag":"Failed"}, got {"tag":"Resting"}"#,
  },
  Mutant {
    name: "BugForgetsTheHeldElement",
    run: "completedFutureHoldsTheLastElementTest",
    edits: &[("s.upstream == Completed and not(holds(s))", "s.upstream == Completed")],
    violates: ("theFirstElementIsHeld", "init"),
    diverges: r#"completedFutureHoldsTheLastElementTest step 0 Begin.inner: expected {"tag":"Finished"}, got {"tag":"Resting"}"#,
  },
  Mutant {
    name: "BugForgetsTheFailureOfTheUpstream",
    run: "brokenUpstreamTest",
    edits: &[("if (s.upstream == Broken) { ...materialized, inner: Failed }\n    else if", "if")],
    violates: ("aBrokenUpstreamBreaksTheSink", "init"),
    diverges: r#"brokenUpstreamTest step 1 Resolve.inner: expected {"tag":"Resting"}, got {"tag":"Failed"}"#,
  },
  Mutant {
    name: "BugKeepsTheUpstreamOfALeaver",
    run: "innerLeavesTest",
    edits: &[("left({ ...state, inner: Left })", "{ ...state, inner: Left }")],
    violates: ("noDemandOutlivesTheStage", "innerLeaves"),
    diverges: r#"innerLeavesTest step 2 InnerLeaves.upstream: expected {"tag":"Unasked"}, got {"tag":"Cancelled"}"#,
  },
];

/// What the upstream does with the demand of the starting stage, before it returns.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Greeting {
  Silent,
  Gives,
  GivesTheLast,
  GivesAndBreaks,
  Completes,
  Breaks,
}

impl Greeting {
  fn acts(self) -> Vec<Act> {
    let (give, fail) = (Act::Give(1), Act::Fail(cause()));
    match self {
      | Self::Silent => vec![],
      | Self::Gives => vec![give],
      | Self::GivesTheLast => vec![give, Act::Complete],
      | Self::GivesAndBreaks => vec![give, fail],
      | Self::Completes => vec![Act::Complete],
      | Self::Breaks => vec![fail],
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  Unresolved,
  HasSink,
  HasUnusableSink,
  HasFailed,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Upstream {
  Asked,
  Unasked,
  Completed,
  Broken,
  Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum MatValue {
  Pending,
  Materialized,
  FailedWithCause,
  Abrupt,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Inner {
  Absent,
  Resting,
  Asking,
  Finished,
  Failed,
  Left,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  greeting: Greeting,
  given: usize,
  upstream: Upstream,
  value: MatValue,
  inner: Inner,
  got: usize,
}

fn cause() -> StreamError {
  StreamError::from_message(CAUSE)
}

/// Meets the first demand with `greeting` before the demand returns, as a source with elements does.
/// Later the hand of the test moves the stage.
struct Greeter {
  user: PortUser,
  greeting: Vec<Act>,
}

impl OutHandler for Greeter {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    OutHandler::on_pull(&mut self.user, cx)?;
    self.greeting.drain(..).try_for_each(|act| self.user.perform(cx, act))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.user.on_downstream_finish(cx, cause)
  }
}

struct GreetingUpstream {
  user: PortUser,
  stage: PortUserStage<Outlet<u32>>,
  greeting: Greeting,
}

impl GraphStage for GreetingUpstream {
  type Mat = NotUsed;
  type Shape = Outlet<u32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    self.stage.shape(stage)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let (mut logic, mat) = self.stage.create_logic_and_materialized_value(inlets, outlets, cx)?;
    logic.set_out_handler(0, Box::new(Greeter { user: self.user.clone(), greeting: self.greeting.acts() }));
    Ok((logic, mat))
  }
}

type CreateLogic<M> = dyn Fn(usize, &CreateContext<'_>) -> Result<(StageLogic, M), StreamError> + Send + Sync;

/// A stage with one inlet.
struct Consumer<M>(Box<CreateLogic<M>>);

impl<M: Send + 'static> GraphStage for Consumer<M> {
  type Mat = M;
  type Shape = Inlet<u32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    _: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, M), StreamError> {
    (self.0)(inlets[0], cx)
  }
}

type Created = Result<Sink<u32, NotUsed>, StreamError>;

/// The future of the sink, which the test completes.
#[derive(Clone, Default)]
struct Promise(Arc<Mutex<(Option<Created>, Option<Waker>)>>);

impl Promise {
  fn complete(&self, created: Created) {
    let waker = {
      let mut slot = self.0.lock().expect("promise");
      slot.0 = Some(created);
      slot.1.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

impl Future for Promise {
  type Output = Created;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Created> {
    let mut slot = self.0.lock().expect("promise");
    if let Some(created) = slot.0.take() {
      return Poll::Ready(created);
    }
    slot.1 = Some(cx.waker().clone());
    Poll::Pending
  }
}

struct Bench {
  system: RestingSystem,
  greeting: Greeting,
  given: usize,
  asks: usize,
  upstream_end: Option<Upstream>,
  promise: Promise,
  upstream: PortUser,
  inner: PortUser,
  value: SinkValue<NotUsed>,
}

impl Bench {
  fn start(system: RestingSystem, greeting: Greeting, future: Outcome) -> Self {
    let (upstream, inner, promise) = (PortUser::default(), PortUser::default(), Promise::default());
    resolve(&promise, &inner, future);
    let awaited = promise.clone();
    let eager = EagerFutureSink::<u32, NotUsed>::new(move || Box::pin(awaited.clone()));
    let source = GreetingUpstream {
      user: upstream.clone(),
      stage: upstream.clone().stage((0, 1), |stage| Outlet::new(stage, 0)),
      greeting,
    };
    let sink = Consumer(Box::new(move |inlet, cx| eager.create_logic_and_materialized_value(inlet, cx)));
    let graph = Source::from_graph(GraphFragment::from_stage(source))
      .to_mat(Sink::from_graph(GraphFragment::from_stage(sink)), Keep::right);
    let value = graph.run(&system.materializer).expect("a running stream");
    let (given, upstream_end) = match greeting {
      | Greeting::Silent => (0, None),
      | Greeting::Gives => (1, None),
      | Greeting::GivesTheLast => (1, Some(Upstream::Completed)),
      | Greeting::GivesAndBreaks => (1, Some(Upstream::Broken)),
      | Greeting::Completes => (0, Some(Upstream::Completed)),
      | Greeting::Breaks => (0, Some(Upstream::Broken)),
    };
    let mut bench = Self { system, greeting, given, asks: 0, upstream_end, promise, upstream, inner, value };
    bench.system.rest();
    bench
  }

  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Resolve" => resolve(&self.promise, &self.inner, pick(step, "future")),
      | "UpstreamGives" => {
        self.given += 1;
        self.upstream.act(Act::Give(1));
      },
      | "UpstreamCompletes" => {
        self.upstream_end = Some(Upstream::Completed);
        self.upstream.act(Act::Complete);
      },
      | "UpstreamBreaks" => {
        self.upstream_end = Some(Upstream::Broken);
        self.upstream.act(Act::Fail(cause()));
      },
      | "InnerAsks" => {
        self.asks += 1;
        self.inner.act(Act::Ask);
      },
      | "InnerLeaves" => self.inner.act(Act::CancelWithoutCause),
      | "MaterializerStops" => self.system.materializer.shutdown(),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn value(&self) -> MatValue {
    match self.value.value() {
      | None => MatValue::Pending,
      | Some(Ok(NotUsed)) => MatValue::Materialized,
      | Some(Err(error)) if error.to_string() == CAUSE => MatValue::FailedWithCause,
      | Some(Err(error)) if error.downcast_ref::<AbruptStageTerminationError>().is_some() => MatValue::Abrupt,
      | Some(Err(error)) => panic!("unexpected failure of the value: {error}"),
    }
  }

  fn seen(&self) -> Seen {
    let (upstream, inner, value) = (self.upstream.sight(), self.inner.sight(), self.value());
    Seen {
      greeting: self.greeting,
      given: self.given,
      upstream: match (upstream.output_end, self.upstream_end) {
        | (Some("cancelled"), _) => Upstream::Cancelled,
        | (_, Some(end)) => end,
        | _ if upstream.asked => Upstream::Asked,
        | _ => Upstream::Unasked,
      },
      value,
      inner: match inner.input_end {
        | _ if value != MatValue::Materialized => Inner::Absent,
        | Some("completed") => Inner::Finished,
        | Some("failed") => Inner::Failed,
        | Some(_) => Inner::Left,
        | None if self.asks > inner.got => Inner::Asking,
        | None => Inner::Resting,
      },
      got: inner.got,
    }
  }
}

/// Completes the future with a sink that the test moves, with one that does not materialize, or with an error.
fn resolve(promise: &Promise, inner: &PortUser, outcome: Outcome) {
  let sink = |fragment| Ok(Sink::from_graph(fragment));
  match outcome {
    | Outcome::Unresolved => {},
    | Outcome::HasSink => {
      let stage = inner.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0));
      promise.complete(sink(GraphFragment::from_stage(stage)));
    },
    | Outcome::HasUnusableSink => {
      promise.complete(sink(GraphFragment::from_stage(Consumer(Box::new(|_, _| Err(cause()))))));
    },
    | Outcome::HasFailed => promise.complete(Err(cause())),
  }
}

struct Eager {
  threads: bool,
  bench: Option<Bench>,
}

impl Eager {
  fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Eager {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Begin" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, pick(step, "greeting"), pick(step, "future")));
    } else {
      self.bench.as_mut().expect("a run starts with `Begin`").play(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("a run starts with `Begin`").seen())
  }
}

impl Driver for Eager {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Eager> for Seen {
  fn from_driver(driver: &Eager) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Eager {
  /// A run on threads says nothing about threads if they have done nothing. A stream that is gone does
  /// not hold the future: the outlet to the created sink and the stage do not keep each other alive.
  fn drop(&mut self) {
    if let Some(bench) = self.bench.take() {
      let promise = bench.promise.clone();
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
      drop(bench);
      promise.0.lock().expect("promise").1.take();
      assert_eq!(Arc::strong_count(&promise.0), 1, "the stream has let go of the future");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn eager_future_sink_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Eager::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn eager_future_sink_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Eager::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn eager_future_sink_follows_the_cached_runs() {
  replay_cached_runs("eager_future_sink_contract", RUNS, Eager::on_this_thread);
}

/// The cached traces on the thread pools.
#[test]
fn eager_future_sink_follows_the_cached_runs_on_threads() {
  replay_cached_runs("eager_future_sink_contract", RUNS, Eager::on_threads);
  let divergences: Vec<_> = MUTANTS
    .iter()
    .map(|mutant| (mutant.name, mutant.diverges.split_once(' ').expect("the run and its divergence").1))
    .collect();
  assert_rejects_cached_run_mutants("eager_future_sink_contract/mutant", &divergences, Eager::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn eager_future_sink_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Eager::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn eager_future_sink_rejects_the_mutants_on_threads() {
  assert_rejects_mutants(SPEC, MUTANTS, Eager::on_threads);
}
