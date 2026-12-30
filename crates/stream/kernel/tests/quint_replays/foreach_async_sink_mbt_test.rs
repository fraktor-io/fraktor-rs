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

//! Replays `specs/interface/foreach_async_sink_contract.qnt` on `Sink::foreach_async` behind an upstream that
//! does only what the spec says, with futures that end only when the spec says so.

use std::{
  collections::BTreeMap,
  error::Error,
  fmt,
  future::Future,
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
};

use fraktor_stream_domain::supervision::SupervisionDirective;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  io::IllegalArgumentError,
  operators::sink::SinkCompletion,
  shape::Outlet,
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

const SPEC: &str = "specs/interface/foreach_async_sink_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("emptySourceTest", 3),
  ("elementsRunTogetherTest", 6),
  ("aSlowFunctionHoldsTheUpstreamTest", 6),
  ("futuresEndInAnyOrderTest", 6),
  ("noMoreFuturesTogetherTest", 5),
  ("aFutureThatHasSucceededHoldsNoPlaceTest", 4),
  ("resumeSkipsTheFailedElementTest", 7),
  ("restartSkipsTheElementThatThrowsTest", 4),
  ("theLastFutureFailsUnderRestartTest", 4),
  ("stopFailsTheStreamTest", 6),
  ("stopFailsTheStreamThatThrowsTest", 2),
  ("stopAfterTheUpstreamHasCompletedTest", 4),
  ("aLateFailureChangesNothingTest", 5),
  ("aBrokenUpstreamDoesNotWaitTest", 4),
  ("noParallelismTest", 1),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugOneFutureTooMany",
    run: "noMoreFuturesTogetherTest",
    edits: &[("asked: s.open.size() < s.parallelism", "asked: s.open.size() <= s.parallelism")],
    violates: ("noMoreFuturesThanTheParallelism", "give"),
    diverges: "noMoreFuturesTogetherTest step 2 Give.asked: expected true, got false",
  },
  Mutant {
    name: "BugOneFutureAtATime",
    run: "aBrokenUpstreamDoesNotWaitTest",
    edits: &[("asked: s.open.size() < s.parallelism", "asked: s.open == Set()")],
    violates: ("aFreePlaceIsFilled", "give"),
    diverges: "aBrokenUpstreamDoesNotWaitTest step 1 Give.asked: expected false, got true",
  },
  Mutant {
    name: "BugCompletionPassesTheFutures",
    run: "futuresEndInAnyOrderTest",
    edits: &[("value: if (s.open == Set()) Done else Pending", "value: Done")],
    violates: ("doneAfterTheLastFuture", "upstreamCompletes"),
    diverges: r#"futuresEndInAnyOrderTest step 3 UpstreamCompletes.value: expected {"tag":"Done"}, got {"tag":"Pending"}"#,
  },
  Mutant {
    name: "BugAFailedLastFutureLeavesTheStreamOpen",
    run: "theLastFutureFailsUnderRestartTest",
    edits: &[("} else goesOn(judged)", "} else if (s.upstream == Completed) judged else goesOn(judged)")],
    violates: ("theLastFutureEndsTheStream", "futureFails"),
    diverges: r#"theLastFutureFailsUnderRestartTest step 3 FutureFails.value: expected {"tag":"Pending"}, got {"tag":"Done"}"#,
  },
  Mutant {
    name: "BugRestartFailsTheStream",
    run: "theLastFutureFailsUnderRestartTest",
    edits: &[("if (s.strategy == Stop) {", "if (s.strategy != Resume) {")],
    violates: ("onlyStopFailsTheStream", "give"),
    diverges: r#"theLastFutureFailsUnderRestartTest step 3 FutureFails.value: expected {"tag":"FailedWithTheFunction","value":1}, got {"tag":"Done"}"#,
  },
  Mutant {
    name: "BugStopGoesOn",
    run: "stopFailsTheStreamThatThrowsTest",
    edits: &[("if (s.strategy == Stop) {", "if (false) {")],
    violates: ("stopFailsTheStream", "give"),
    diverges: "stopFailsTheStreamThatThrowsTest step 1 Give.asked: expected true, got false",
  },
  Mutant {
    name: "BugALateFailureIsDecided",
    run: "aLateFailureChangesNothingTest",
    edits: &[("if (s.value != Pending) freed", "if (s.value != Pending and (succeeds or s.upstream == Broken)) freed")],
    violates: ("theStreamFailsOnce", "futureFails"),
    diverges: "aLateFailureChangesNothingTest step 4 FutureFails.decided: expected 2, got 1",
  },
  Mutant {
    name: "BugABrokenUpstreamWaitsForTheFutures",
    run: "aBrokenUpstreamDoesNotWaitTest",
    edits: &[(
      "upstream: Broken, value: FailedWithTheUpstream }",
      "upstream: Broken, value: if (s.open == Set()) FailedWithTheUpstream else Pending }",
    )],
    violates: ("theErrorOfTheUpstreamPasses", "upstreamBreaks"),
    diverges: r#"aBrokenUpstreamDoesNotWaitTest step 2 UpstreamBreaks.value: expected {"tag":"Pending"}, got {"tag":"FailedWithTheUpstream"}"#,
  },
  Mutant {
    name: "BugAFailureLeavesTheUpstreamRunning",
    run: "stopFailsTheStreamThatThrowsTest",
    edits: &[("if (s.upstream == Running) Cancelled else s.upstream", "s.upstream")],
    violates: ("noUpstreamRunsBehindTheEnd", "give"),
    diverges: r#"stopFailsTheStreamThatThrowsTest step 1 Give.upstream: expected {"tag":"Running"}, got {"tag":"Cancelled"}"#,
  },
  Mutant {
    name: "BugNoParallelismIsTaken",
    run: "noParallelismTest",
    edits: &[("if (parallelism < 1) {", "if (parallelism < 0) {")],
    violates: ("noSinkWithoutParallelism", "init"),
    diverges: "noParallelismTest step 0 Begin.asked: expected true, got false",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Strategy {
  Stop,
  Resume,
  Restart,
}

impl Strategy {
  const fn directive(self) -> SupervisionDirective {
    match self {
      | Self::Stop => SupervisionDirective::Stop,
      | Self::Resume => SupervisionDirective::Resume,
      | Self::Restart => SupervisionDirective::Restart,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  Runs,
  Succeeds,
  Fails,
  Throws,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Upstream {
  Unused,
  Running,
  Completed,
  Broken,
  Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Value {
  Pending,
  Done,
  FailedWithTheUpstream,
  FailedWithTheFunction(u32),
  Refused(String),
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  strategy: Strategy,
  parallelism: i32,
  called: Vec<u32>,
  decided: usize,
  asked: bool,
  upstream: Upstream,
  value: Value,
}

/// The failure of the function, or of its future, for one element.
#[derive(Debug)]
struct Failed(u32);

impl fmt::Display for Failed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "the function fails for {}", self.0)
  }
}

impl Error for Failed {}

fn failure<T>(element: u32) -> Result<T, StreamError> {
  Err(StreamError::from_error(Failed(element)))
}

#[derive(Default)]
struct Promised {
  end: Option<Result<(), StreamError>>,
  waker: Option<Waker>,
}

/// The future of one element, which the test ends.
#[derive(Clone, Default)]
struct Promise(Arc<Mutex<Promised>>);

impl Promise {
  fn end(&self, end: Result<(), StreamError>) {
    let waker = {
      let mut promised = self.0.lock().expect("promised");
      promised.end = Some(end);
      promised.waker.take()
    };
    waker.expect("the stage has polled the future").wake();
  }
}

impl Future for Promise {
  type Output = Result<(), StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut promised = self.0.lock().expect("promised");
    if let Some(end) = promised.end.take() {
      return Poll::Ready(end);
    }
    promised.waker = Some(cx.waker().clone());
    Poll::Pending
  }
}

/// The function that the user gives to the sink.
#[derive(Default)]
struct Function {
  called: Vec<u32>,
  /// What it does with the next element.
  answer: Option<Answer>,
  running: BTreeMap<u32, Promise>,
}

impl Function {
  fn call(&mut self, element: u32) -> Result<Promise, StreamError> {
    self.called.push(element);
    let promise = Promise::default();
    match self.answer.take().expect("the upstream gives one element at a time") {
      | Answer::Runs => drop(self.running.insert(element, promise.clone())),
      | Answer::Succeeds => promise.0.lock().expect("promised").end = Some(Ok(())),
      | Answer::Fails => promise.0.lock().expect("promised").end = Some(failure(element)),
      | Answer::Throws => return failure(element),
    }
    Ok(promise)
  }
}

struct Bench {
  system: RestingSystem,
  strategy: Strategy,
  parallelism: i32,
  function: Arc<Mutex<Function>>,
  decided: Arc<AtomicUsize>,
  upstream: PortUser,
  upstream_end: Option<Upstream>,
  cause: StreamError,
  /// The materialized value, or the error of a sink that could not be made.
  completion: Result<SinkCompletion, StreamError>,
}

impl Bench {
  fn start(system: RestingSystem, strategy: Strategy, parallelism: i32) -> Self {
    let (function, decided) = (Arc::new(Mutex::new(Function::default())), Arc::new(AtomicUsize::new(0)));
    let (called, asked) = (function.clone(), decided.clone());
    let decider = SupervisionDecider::new(move |_error| {
      asked.fetch_add(1, Ordering::SeqCst);
      strategy.directive()
    });
    let upstream = PortUser::default();
    let stage = upstream.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0));
    let sink = Sink::foreach_async(parallelism, move |element| called.lock().expect("function").call(element));
    let completion = sink.map(|sink| {
      let sink = sink.add_attributes(Attributes::supervision_strategy(decider));
      let source = Source::from_graph(GraphFragment::from_stage(stage));
      source.to_mat(sink, Keep::right).run(&system.materializer).expect("a running stream")
    });
    let cause = StreamError::from_message("the upstream broke");
    let mut bench =
      Self { system, strategy, parallelism, function, decided, upstream, upstream_end: None, cause, completion };
    bench.system.rest();
    bench
  }

  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Give" => {
        self.function.lock().expect("function").answer = Some(pick(step, "answer"));
        self.upstream.act(Act::Give(pick(step, "element")));
      },
      | "FutureSucceeds" => self.running(step).end(Ok(())),
      | "FutureFails" => self.running(step).end(failure(pick(step, "element"))),
      | "UpstreamCompletes" => {
        self.upstream_end = Some(Upstream::Completed);
        self.upstream.act(Act::Complete);
      },
      | "UpstreamBreaks" => {
        self.upstream_end = Some(Upstream::Broken);
        self.upstream.act(Act::Fail(self.cause.clone()));
      },
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  /// The future that the step ends.
  fn running(&self, step: &dyn StepView) -> Promise {
    let element: u32 = pick(step, "element");
    self.function.lock().expect("function").running.remove(&element).expect("a running future")
  }

  fn value(&self) -> Value {
    let completion = match &self.completion {
      | Ok(completion) => completion,
      | Err(error) => {
        assert!(error.downcast_ref::<IllegalArgumentError>().is_some(), "unexpected error: {error:?}");
        return Value::Refused(error.to_string());
      },
    };
    match completion.value() {
      | None => Value::Pending,
      | Some(Ok(())) => Value::Done,
      | Some(Err(error)) if error.same_instance(&self.cause) => Value::FailedWithTheUpstream,
      | Some(Err(error)) => {
        Value::FailedWithTheFunction(error.downcast_ref::<Failed>().expect("the spec has no other failure").0)
      },
    }
  }

  fn seen(&self) -> Seen {
    let sight = self.upstream.sight();
    let upstream = match (sight.output_end, self.upstream_end) {
      | _ if self.completion.is_err() => Upstream::Unused,
      | (Some("cancelled"), _) => Upstream::Cancelled,
      | (_, Some(end)) => end,
      | _ => Upstream::Running,
    };
    Seen {
      strategy: self.strategy,
      parallelism: self.parallelism,
      called: self.function.lock().expect("function").called.clone(),
      decided: self.decided.load(Ordering::SeqCst),
      asked: sight.asked && upstream == Upstream::Running,
      upstream,
      value: self.value(),
    }
  }
}

struct ForeachAsync {
  threads: bool,
  bench: Option<Bench>,
}

impl ForeachAsync {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for ForeachAsync {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Begin" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, pick(step, "strategy"), pick(step, "parallelism")));
    } else {
      self.bench.as_mut().expect("a run starts with `Begin`").play(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("a run starts with `Begin`").seen())
  }
}

impl Driver for ForeachAsync {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ForeachAsync> for Seen {
  fn from_driver(driver: &ForeachAsync) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for ForeachAsync {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = self.bench.take() {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn foreach_async_sink_replays_the_runs() {
  replay_mbt(SPEC, RUNS, ForeachAsync::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn foreach_async_sink_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, ForeachAsync::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn foreach_async_sink_follows_the_cached_runs() {
  replay_cached_runs("foreach_async_sink_contract", RUNS, ForeachAsync::on_this_thread);
}

/// The cached traces on the thread pools.
#[test]
fn foreach_async_sink_follows_the_cached_runs_on_threads() {
  replay_cached_runs("foreach_async_sink_contract", RUNS, ForeachAsync::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn foreach_async_sink_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, ForeachAsync::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn foreach_async_sink_rejects_the_mutants_on_threads() {
  assert_rejects_mutants(SPEC, MUTANTS, ForeachAsync::on_threads);
}
