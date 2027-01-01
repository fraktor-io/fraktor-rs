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

//! Replays `specs/interface/recover_with_future_contract.qnt` on `recoverWithRetries` between users
//! that do only what the spec says.

use std::{
  collections::VecDeque,
  error::Error,
  fmt,
  future::Future,
  iter,
  pin::Pin,
  sync::{Arc, Mutex, MutexGuard},
  task::{Context, Poll, Waker},
};

use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  operators::recover::{RecoverSource, RecoverWithStage},
  shape::{Inlet, Outlet},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/recover_with_future_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("resolvedFutureTest", 3),
  ("failedFuturesThenAResolvedOneTest", 3),
  ("failedFuturesUseUpTheLimitTest", 4),
  ("unresolvedFutureTest", 4),
  ("elementsWaitForTheDemandTest", 4),
  ("resolvedFutureWaitsForTheDemandTest", 3),
  ("unresolvedFutureCountsTest", 4),
  ("unresolvedFuturesFollowEachOtherTest", 5),
  ("noMatchForAFailedPromiseTest", 3),
  ("leavingLetsTheFutureGoTest", 4),
  ("noAttemptIsAllowedTest", 2),
  ("emptySourceTest", 2),
  ("failedFuturesThenTheEmptySourceTest", 3),
  ("theEmptySourceFollowsAFailedPromiseTest", 4),
  ("noAttemptIsLeftForTheEmptySourceTest", 3),
  ("brokenSourceTest", 3),
  ("aBrokenSourceIsNotRecoveredTest", 3),
  ("aBrokenSourceFollowsAFailedPromiseTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugTriesOnceMore",
    run: "failedFuturesUseUpTheLimitTest",
    edits: &[("s.attempts < s.limit", "s.attempts <= s.limit")],
    violates: ("theLimitHolds", "upstreamFails"),
    diverges: "failedFuturesUseUpTheLimitTest step 2 UpstreamFails.got: expected 1, got 0",
  },
  Mutant {
    name: "BugUnresolvedFutureIsFree",
    run: "unresolvedFutureCountsTest",
    edits: &[("...counted(s), seen", "...s, seen")],
    violates: ("anUnresolvedFutureCounts", "upstreamFails"),
    diverges: "unresolvedFutureCountsTest step 3 PromiseFails.got: expected 1, got 0",
  },
  Mutant {
    name: "BugCompletesWithoutDemand",
    run: "elementsWaitForTheDemandTest",
    edits: &[
      ("else { ...s, held: true }", "else { ...s, seen: { ...s.seen, phase: Completed } }"),
      // The stream is over then, and the receiver cannot ask any more.
      (
        ".expect(state.seen.got == 0 and state.seen.phase == Running and invariant)\n    .then(request)\n    .expect(state.seen.got == 1 and state.seen.phase == Completed and invariant)",
        "",
      ),
      // The same in the other run.
      (
        ".expect(state.held and state.seen.phase == Running and invariant)\n    .then(request)\n    .expect(state.seen.got == 1 and state.seen.phase == Completed and invariant)",
        "",
      ),
    ],
    violates: ("completesWithTheElement", "upstreamFails"),
    diverges: r#"elementsWaitForTheDemandTest step 2 PromiseSucceeds.phase: expected {"tag":"Completed"}, got {"tag":"Running"}"#,
  },
  Mutant {
    name: "BugKeepsTheFutureOfALeaver",
    run: "leavingLetsTheFutureGoTest",
    edits: &[("phase: Left, waiting: false", "phase: Left")],
    violates: ("waitsOnlyWhileRunning", "downstreamLeaves"),
    diverges: "leavingLetsTheFutureGoTest step 3 DownstreamLeaves.waiting: expected true, got false",
  },
  Mutant {
    name: "BugTheEmptySourceIsNoMatch",
    run: "emptySourceTest",
    edits: &[("| EmptySource => completedByTheEmptySource(asked)", "| EmptySource => failed(asked)")],
    violates: ("theEmptySourceCompletes", "upstreamFails"),
    diverges: r#"emptySourceTest step 1 UpstreamFails.phase: expected {"tag":"Failed"}, got {"tag":"Completed"}"#,
  },
  Mutant {
    name: "BugTheEmptySourceWaitsForTheDemand",
    run: "emptySourceTest",
    edits: &[(
      "| EmptySource => completedByTheEmptySource(asked)",
      "| EmptySource => if (asked.asked) completedByTheEmptySource(asked) else asked",
    )],
    violates: ("theEmptySourceCompletes", "upstreamFails"),
    diverges: r#"emptySourceTest step 1 UpstreamFails.phase: expected {"tag":"Running"}, got {"tag":"Completed"}"#,
  },
  Mutant {
    name: "BugABrokenSourceFailsWithTheOldError",
    run: "brokenSourceTest",
    edits: &[("| BrokenSource => failedToStart(asked)", "| BrokenSource => failed(counted(asked))")],
    violates: ("aBrokenSourceFailsWithItsError", "upstreamFails"),
    diverges: r#"brokenSourceTest step 2 UpstreamFails.phase: expected {"tag":"Failed"}, got {"tag":"FailedToStart"}"#,
  },
  Mutant {
    name: "BugABrokenSourceIsTheEmptyOne",
    run: "aBrokenSourceFollowsAFailedPromiseTest",
    edits: &[("| BrokenSource => failedToStart(asked)", "| BrokenSource => completedByTheEmptySource(asked)")],
    violates: ("aBrokenSourceFailsWithItsError", "upstreamFails"),
    diverges: r#"aBrokenSourceFollowsAFailedPromiseTest step 3 PromiseFails.phase: expected {"tag":"Completed"}, got {"tag":"FailedToStart"}"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Running,
  Completed,
  Failed,
  FailedToStart,
  Left,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  got: usize,
  handled: usize,
  phase: Phase,
  waiting: bool,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  Resolved,
  Unresolved,
  NoMatch,
  EmptySource,
  BrokenSource,
  /// A future that has failed already. The spec gives their number.
  #[serde(skip)]
  Failed,
}

fn error() -> StreamError {
  StreamError::from_message("a failure")
}

/// The error of a source whose materialization fails.
#[derive(Debug)]
struct NotStarted;

impl fmt::Display for NotStarted {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the source does not start")
  }
}

impl Error for NotStarted {}

/// The one future that has not completed yet.
#[derive(Default)]
struct Promise {
  alive: bool,
  result: Option<Result<u32, StreamError>>,
  waker: Option<Waker>,
}

/// What the partial function answers next, and what it and the promise have seen.
#[derive(Default)]
struct Script {
  answers: VecDeque<Answer>,
  handled: usize,
  promise: Promise,
}

type Shared = Arc<Mutex<Script>>;

fn lock(script: &Shared) -> MutexGuard<'_, Script> {
  script.lock().expect("script")
}

struct PromisedFuture(Shared);

impl PromisedFuture {
  fn new(script: Shared) -> Self {
    lock(&script).promise = Promise { alive: true, ..Promise::default() };
    Self(script)
  }
}

impl Future for PromisedFuture {
  type Output = Result<u32, StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let promise = &mut lock(&self.0).promise;
    promise.waker = Some(cx.waker().clone());
    promise.result.take().map_or(Poll::Pending, Poll::Ready)
  }
}

impl Drop for PromisedFuture {
  fn drop(&mut self) {
    lock(&self.0).promise.alive = false;
  }
}

fn answer(script: &Shared) -> Option<RecoverSource<u32>> {
  let answer = {
    let mut script = lock(script);
    script.handled += 1;
    script.answers.pop_front().expect("the spec has an answer")
  };
  match answer {
    | Answer::Resolved => Some(RecoverSource::future(|| async { Ok(1) })),
    | Answer::Failed => Some(RecoverSource::future(|| async { Err(error()) })),
    | Answer::Unresolved => {
      let script = script.clone();
      Some(RecoverSource::future(move || PromisedFuture::new(script.clone())))
    },
    | Answer::NoMatch => None,
    | Answer::EmptySource => Some(RecoverSource::empty()),
    | Answer::BrokenSource => Some(RecoverSource::failing_materialization(StreamError::from_error(NotStarted))),
  }
}

struct Bench {
  system: RestingSystem,
  sender: PortUser,
  receiver: PortUser,
  script: Shared,
}

impl Bench {
  fn start(system: RestingSystem, limit: i32) -> Self {
    let (sender, receiver, script) = (PortUser::default(), PortUser::default(), Shared::default());
    let source =
      Source::from_graph(GraphFragment::from_stage(sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0))));
    let sink =
      Sink::from_graph(GraphFragment::from_stage(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))));
    let answers = script.clone();
    let recover = RecoverWithStage::with_retries(limit, move |_| answer(&answers));
    source.via_stage(recover).to(sink).run(&system.materializer).expect("a running stream");
    let mut bench = Self { system, sender, receiver, script };
    bench.system.rest();
    bench
  }

  fn script(&self, step: &dyn StepView) {
    let failed = iter::repeat_n(Answer::Failed, pick(step, "failed"));
    lock(&self.script).answers = failed.chain([pick(step, "last")]).collect();
  }

  fn resolve(&self, result: Result<u32, StreamError>) {
    let waker = {
      let promise = &mut lock(&self.script).promise;
      promise.result = Some(result);
      promise.waker.take()
    };
    waker.expect("the stream has asked the future").wake();
  }

  fn apply(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Request" => self.receiver.act(Act::Ask),
      | "UpstreamFails" => {
        self.script(step);
        self.sender.act(Act::Fail(error()));
      },
      | "PromiseSucceeds" => self.resolve(Ok(1)),
      | "PromiseFails" => {
        self.script(step);
        self.resolve(Err(error()));
      },
      | "DownstreamLeaves" => self.receiver.act(Act::CancelWithoutCause),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn seen(&self) -> Seen {
    let (receiver, script) = (self.receiver.sight(), lock(&self.script));
    Seen {
      got: receiver.got,
      handled: script.handled,
      phase: match receiver.input_end {
        | None => Phase::Running,
        | Some("completed") => Phase::Completed,
        | Some("failed") => match &receiver.failure {
          | Some(failure) if failure.downcast_ref::<NotStarted>().is_some() => Phase::FailedToStart,
          | _ => Phase::Failed,
        },
        | Some(_) => Phase::Left,
      },
      waiting: script.promise.alive,
    }
  }
}

struct Recovering {
  threads: bool,
  bench: Option<Bench>,
}

impl Recovering {
  fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }

  fn bench(&self) -> &Bench {
    self.bench.as_ref().expect("a run starts with `Begin`")
  }
}

impl ReplayDriver for Recovering {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Begin" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, pick(step, "limit")));
    } else {
      self.bench.as_mut().expect("a run starts with `Begin`").apply(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench().seen())
  }
}

impl Driver for Recovering {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Recovering> for Seen {
  fn from_driver(driver: &Recovering) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Recovering {
  /// A run on threads says nothing about threads if they have done nothing. A stream that is gone holds
  /// neither the partial function nor a future: the inlet of the future and the stage do not keep each
  /// other alive.
  fn drop(&mut self) {
    if let Some(bench) = self.bench.take() {
      let script = bench.script.clone();
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
      drop(bench);
      assert_eq!(Arc::strong_count(&script), 1, "the stream has let go of the partial function");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn recover_with_future_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Recovering::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn recover_with_future_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Recovering::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn recover_with_future_follows_the_cached_runs() {
  replay_cached_runs("recover_with_future_contract", RUNS, Recovering::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn recover_with_future_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Recovering::on_this_thread);
}

/// The materializer shuts down while the future is pending, and the stream lets go of it as well.
#[test]
fn an_abrupt_end_lets_the_future_go() {
  let mut bench = Bench::start(RestingSystem::on_this_thread(), -1);
  let script = bench.script.clone();
  lock(&script).answers = [Answer::Unresolved].into();
  bench.sender.act(Act::Fail(error()));
  bench.system.rest();
  assert!(lock(&script).promise.alive, "the future is pending");
  drop(bench);
  assert!(!lock(&script).promise.alive, "the stream has let go of the future");
  assert_eq!(Arc::strong_count(&script), 1, "the stream has let go of the partial function");
}
