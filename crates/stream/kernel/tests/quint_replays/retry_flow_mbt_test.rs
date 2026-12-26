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

//! Replays `specs/interface/retry_flow_contract.qnt` on `RetryFlow` between users that do only what
//! the spec says.

use std::time::Duration;

use fraktor_stream_kernel::{
  async_time::RetryFlow,
  kernel::{
    dsl::{Flow, Sink, Source},
    error::StreamError,
    graph_ops::GraphFragment,
    shape::{FlowShape, Inlet, Outlet},
    traversal::NotUsed,
  },
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/retry_flow_contract.qnt";

/// One unit of time of the spec.
const UNIT: Duration = Duration::from_millis(100);
/// Each wait ends within a unit, so that a tick of the scheduler cannot move it into the next.
const EARLY: Duration = Duration::from_millis(20);
const MAX_RETRIES: i32 = 2;
/// An answer for which the coordinator tries again, and one that it passes on.
const AGAIN: u32 = 1;
const FINE: u32 = 0;

const RUNS: &[(&str, usize)] = &[
  ("elementsGoThroughTest", 6),
  ("retriesEndAtTheLimitTest", 8),
  ("completionWaitsForTheRetryTest", 6),
  ("failuresGoThroughAtOnceTest", 3),
  ("unexpectedAnswerFailsTest", 4),
  ("answerDuringTheWaitFailsTheRetryTest", 5),
  ("innerFailureFailsTest", 3),
  ("innerCompletionCompletesTest", 3),
  ("leavingInnerFlowStillAnswersTest", 5),
  ("retryForAnInnerFlowThatLeftFailsTest", 5),
  ("idleInnerFlowLeavesTest", 2),
  ("receiverLeavesTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugRetriesOnceMore",
    run: "retriesEndAtTheLimitTest",
    edits: &[("x.retryNo != MAX_RETRIES", "x.retryNo != MAX_RETRIES + 1")],
    violates: ("retriesHold", "innerAnswersForRetry"),
    diverges: "retriesEndAtTheLimitTest step 7 InnerAnswersForRetry.asked: expected false, got true",
  },
  Mutant {
    name: "BugCompletesDuringARetry",
    run: "completionWaitsForTheRetryTest",
    edits: &[
      (
        "sender: \"completed\", asked: false } }\n    if (not(x.inProgress)) stopped(y, \"completed\") else y",
        "sender: \"completed\", asked: false } }\n    stopped(y, \"completed\")",
      ),
      // The stage has stopped then, and the run cannot go on.
      (".expect(w.seen.receiver == \"receiving\")\n      .then(timePasses).then(innerAnswers)\n", "\n"),
    ],
    violates: ("completionWaitsForTheResult", "senderCompletes"),
    diverges: "completionWaitsForTheRetryTest step 3 SenderCompletes.input: expected \"completed\", got \"open\"",
  },
  Mutant {
    name: "BugWaitDoesNotGrow",
    run: "retriesEndAtTheLimitTest",
    edits: &[
      ("else if (retryNo == 1) 2 else MAX_WAIT", "else 1"),
      // The retry is not planned any more then, and no time passes.
      (".then(timePasses).expect(w.seen.pushed == 3)\n      .then(innerAnswersForRetry)\n", "\n"),
    ],
    violates: ("retriesWait", "timePasses"),
    diverges: "retriesEndAtTheLimitTest step 5 TimePasses.pushed: expected 3, got 2",
  },
  Mutant {
    name: "BugAsksDuringTheCycle",
    run: "elementsGoThroughTest",
    edits: &[(
      "inProgress: true, retryNo: 0,\n    seen: { ...x.seen, asked: false,",
      "inProgress: true, retryNo: 0,\n    seen: { ...x.seen, asked: true,",
    )],
    violates: ("oneAtATime", "senderGives"),
    diverges: "elementsGoThroughTest step 1 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugLosesAResult",
    run: "elementsGoThroughTest",
    edits: &[("results: x.seen.results + 1", "results: x.seen.results")],
    violates: ("oneResultForEachElement", "innerAnswers"),
    diverges: "elementsGoThroughTest step 2 InnerAnswers.results: expected 0, got 1",
  },
];

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  asked: bool,
  sender: String,
  pushed: usize,
  input: String,
  output: String,
  results: usize,
  receiver: String,
}

struct Bench {
  system: RestingSystem,
  sender: PortUser,
  inner: PortUser,
  receiver: PortUser,
  /// How the outputs of the sender and of the inner flow have ended by themselves.
  sender_end: Option<&'static str>,
  output_end: Option<&'static str>,
}

impl Bench {
  fn start(system: RestingSystem) -> Self {
    let [sender, inner, receiver] = [(); 3].map(|()| PortUser::default());
    let source =
      Source::from_graph(GraphFragment::from_stage(sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0))));
    let wrapped = inner.clone().stage((1, 1), |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)));
    let retry: Flow<u32, u32, NotUsed> = RetryFlow::with_backoff(
      UNIT - EARLY,
      (UNIT - EARLY) * 4,
      0.0,
      MAX_RETRIES,
      Flow::from_graph(GraphFragment::from_stage(wrapped)),
      |element, answer| (*answer == AGAIN).then_some(*element),
    );
    let sink =
      Sink::from_graph(GraphFragment::from_stage(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))));
    source.via(retry).to(sink).run(&system.materializer).expect("a running stream");
    let mut bench = Self { system, sender, inner, receiver, sender_end: None, output_end: None };
    bench.settle();
    bench
  }

  /// Waits until the stream rests. The receiver and the inner flow always ask for more.
  fn settle(&mut self) {
    self.system.rest();
    for user in [&self.inner, &self.receiver] {
      user.act(Act::AskAgain);
      self.system.rest();
    }
  }

  fn apply(&mut self, action: &str) {
    let error = StreamError::from_message;
    match action {
      | "SenderGives" => self.sender.act(Act::Give(FINE)),
      | "SenderCompletes" => {
        self.sender_end = Some("completed");
        self.sender.act(Act::Complete);
      },
      | "SenderFails" => {
        self.sender_end = Some("failed");
        self.sender.act(Act::Fail(error("the sender failed")));
      },
      | "InnerAnswers" => self.inner.act(Act::Give(FINE)),
      | "InnerAnswersForRetry" => self.inner.act(Act::Give(AGAIN)),
      | "InnerCompletes" => {
        self.output_end = Some("completed");
        self.inner.act(Act::Complete);
      },
      | "InnerFails" => {
        self.output_end = Some("failed");
        self.inner.act(Act::Fail(error("the inner flow failed")));
      },
      | "InnerLeaves" => self.inner.act(Act::CancelWithoutCause),
      | "ReceiverLeaves" => self.receiver.act(Act::CancelWithoutCause),
      | "TimePasses" => self.system.advance(UNIT),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.settle();
  }

  fn seen(&self) -> Seen {
    let (sender, inner, receiver) = (self.sender.sight(), self.inner.sight(), self.receiver.sight());
    Seen {
      asked: sender.asked && sender.output_end.is_none(),
      sender: self.sender_end.or(sender.output_end).unwrap_or("sending").into(),
      pushed: inner.got,
      input: inner.input_end.unwrap_or("open").into(),
      output: self.output_end.or(inner.output_end).unwrap_or("open").into(),
      results: receiver.got,
      receiver: receiver.input_end.unwrap_or("receiving").into(),
    }
  }
}

struct Retries {
  threads: bool,
  bench: Bench,
}

impl Retries {
  fn on_this_thread() -> Self {
    Self { threads: false, bench: Bench::start(RestingSystem::on_this_thread()) }
  }

  fn on_threads() -> Self {
    Self { threads: true, bench: Bench::start(RestingSystem::on_threads()) }
  }
}

impl ReplayDriver for Retries {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["w", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    // The bench is new for each run, so the first step finds it as `Begin` leaves it.
    if step.action_taken() != "Begin" {
      self.bench.apply(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.seen())
  }
}

impl Driver for Retries {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Retries> for Seen {
  fn from_driver(driver: &Retries) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Retries {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    assert_eq!(self.bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn retry_flow_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Retries::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn retry_flow_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Retries::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn retry_flow_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Retries::on_this_thread);
}
