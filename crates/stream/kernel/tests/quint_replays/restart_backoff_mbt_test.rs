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

//! Replays `specs/interface/restart_backoff_contract.qnt` on `RestartSource`, `RestartFlow` and
//! `RestartSink` between users that do only what the spec says (#2790).

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_stream_kernel::{
  async_time::restart::{CancellationDelayAttribute, RestartFlow, RestartSettings, RestartSink, RestartSource},
  kernel::{
    attributes::Attributes,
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
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/restart_backoff_contract.qnt";

/// One unit of time of the spec.
const UNIT: Duration = Duration::from_millis(100);
/// Each wait ends within a unit, so that a tick of the scheduler cannot move it into the next.
const EARLY: Duration = Duration::from_millis(20);
/// `RestartSettings.restartOn` refuses an error with this text.
const FOR_GOOD: &str = "for good";

const RUNS: &[(&str, usize)] = &[
  ("sourceGoesOnAfterCompletionTest", 9),
  ("waitsGrowUntilAQuietTimeTest", 16),
  ("receiverLeavesDuringTheWaitTest", 5),
  ("onlyFailuresRestartASourceTest", 7),
  ("limitEndsASourceTest", 8),
  ("quietTimeResetsTheLimitTest", 12),
  ("refusedFailureEndsASourceTest", 3),
  ("sinkGetsTheNextElementAfterTheWaitTest", 11),
  ("sinkKeepsAnElementUntilItIsAskedForTest", 7),
  ("senderCompletesDuringTheWaitTest", 3),
  ("limitCancelsTheSenderOfASinkTest", 5),
  ("refusedCancellationEndsASinkTest", 2),
  ("flowRestartsOnCancellationTest", 8),
  ("flowRestartsOnFailureTest", 8),
  ("leavingFlowLosesWhatItAskedForTest", 8),
  ("flowGoesOnAfterTheSenderCompletedTest", 5),
  ("flowPassesOnTheFailureOfTheSenderTest", 3),
  ("senderFailsDuringTheWaitTest", 3),
  ("flowGoesOnAfterTheReceiverLeftTest", 6),
  ("limitEndsOneSideOfAFlowTest", 9),
  ("restartedFlowWithoutASenderFailsTest", 7),
  ("onlyFailuresRestartAFlowTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugRestartsPastTheLimit",
    run: "limitEndsASourceTest",
    edits: &[("x.restarts == x.settings.limit", "x.restarts == x.settings.limit + 1")],
    violates: ("limitHolds", "wrappedFails"),
    diverges: "limitEndsASourceTest step 7 WrappedCompletes.receiver: expected \"receiving\", got \"completed\"",
  },
  Mutant {
    name: "BugRestartsAfterAnEnd",
    run: "flowPassesOnTheFailureOfTheSenderTest",
    edits: &[("not(finishing(x)) and not(forbidden)", "not(forbidden)")],
    violates: ("noStreamAfterTheEnd", "timePasses"),
    diverges:
      "flowPassesOnTheFailureOfTheSenderTest step 2 WrappedFails.receiver: expected \"receiving\", got \"failed\"",
  },
  Mutant {
    name: "BugCountsRestartsForever",
    run: "quietTimeResetsTheLimitTest",
    edits: &[
      ("if (x.age > WITHIN) { ...x, restarts: 0 } else x", "x"),
      // The stream is over then, and the run cannot go on.
      (
        ".expect(w.seen.receiver == \"receiving\")\n      .then(2.reps(_ => timePasses))\n      \
         .expect(w.seen.made == 3)\n      .then(wrappedFails)\n",
        "\n",
      ),
      // So that a random walk meets a quiet time.
      ("    timePasses, idle,\n", "    timePasses, timePasses, timePasses, timePasses,\n"),
    ],
    violates: ("givesUpOnlyWithinTheWindow", "wrappedFails"),
    diverges: "quietTimeResetsTheLimitTest step 8 WrappedFails.receiver: expected \"failed\", got \"receiving\"",
  },
  Mutant {
    name: "BugWaitDoesNotGrow",
    run: "waitsGrowUntilAQuietTimeTest",
    edits: &[("else if (restarts == 1) least(2 * MIN_WAIT, MAX_WAIT) else MAX_WAIT", "else MIN_WAIT")],
    violates: ("waitsLongEnough", "timePasses"),
    diverges: "waitsGrowUntilAQuietTimeTest step 6 TimePasses.made: expected 3, got 2",
  },
  Mutant {
    name: "BugOldStreamGoesOn",
    run: "senderFailsDuringTheWaitTest",
    edits: &[("input: if (x.seen.input == \"open\") \"completed\" else x.seen.input,", "input: x.seen.input,")],
    violates: ("oldStreamIsClosed", "wrappedCompletes"),
    diverges: "senderFailsDuringTheWaitTest step 1 WrappedFails.input: expected \"open\", got \"completed\"",
  },
  Mutant {
    name: "BugDropsAnUnaskedElement",
    run: "sinkKeepsAnElementUntilItIsAskedForTest",
    edits: &[("if (not(x.hungry)) { ...y, held: true }", "if (not(x.hungry)) { ...y, lost: y.lost + 1 }")],
    violates: ("losesNothingBeforeAnEnd", "senderGives"),
    diverges: "sinkKeepsAnElementUntilItIsAskedForTest step 6 WrappedAsks.asked: expected true, got false",
  },
  Mutant {
    name: "BugForgetsAnElement",
    run: "sinkKeepsAnElementUntilItIsAskedForTest",
    edits: &[("{ ...x, held: false, seen: { ...x.seen, taken: x.seen.taken + 1 } }", "{ ...x, held: false }")],
    violates: ("nothingIsForgotten", "wrappedAsks"),
    diverges: "sinkKeepsAnElementUntilItIsAskedForTest step 6 WrappedAsks.taken: expected 0, got 1",
  },
  Mutant {
    name: "BugCompletionCountsAsFailure",
    run: "onlyFailuresRestartASourceTest",
    edits: &[("if (failed) forGood else x.settings.onlyOnFailures", "failed and forGood")],
    violates: ("onlyFailuresRestart", "wrappedCompletes"),
    diverges:
      "onlyFailuresRestartASourceTest step 6 WrappedCompletes.receiver: expected \"receiving\", got \"completed\"",
  },
  Mutant {
    name: "BugCancellationIsNotDelayed",
    run: "onlyFailuresRestartAFlowTest",
    edits: &[(
      "if (x.settings.kind == \"flow\") { ...left, leaving: CANCEL_DELAY } else inputLeft(left)",
      "inputLeft(left)",
    )],
    violates: ("flowIsNotCancelledAtOnce", "wrappedCancelsForGood"),
    diverges: "onlyFailuresRestartAFlowTest step 1 WrappedCancels.sender: expected \"cancelled\", got \"sending\"",
  },
];

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  made: usize,
  sender: String,
  asked: bool,
  receiver: String,
  received: usize,
  input: String,
  taken: usize,
  output: String,
  wanted: bool,
}

struct Bench {
  system: RestingSystem,
  kind: String,
  sender: PortUser,
  /// How the sender has ended by itself.
  sender_end: Option<&'static str>,
  receiver: PortUser,
  wrapped: Arc<Mutex<Vec<PortUser>>>,
}

impl Bench {
  fn start(system: RestingSystem, kind: String, only_on_failures: bool, limit: i32) -> Self {
    let settings = RestartSettings::new(UNIT * 2 - EARLY, UNIT * 5 - EARLY, 0.0)
      .with_max_restarts(limit, UNIT * 4 - EARLY)
      .with_restart_on(|error| error.to_string() != FOR_GOOD);
    let bench = Self {
      system,
      kind,
      sender: PortUser::default(),
      sender_end: None,
      receiver: PortUser::default(),
      wrapped: Arc::default(),
    };
    let wrapped = bench.wrapped.clone();
    let next = move || {
      let user = PortUser::default();
      wrapped.lock().expect("wrapped").push(user.clone());
      user
    };
    let sender = Source::from_graph(GraphFragment::from_stage(
      bench.sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0)),
    ));
    let receiver =
      Sink::from_graph(GraphFragment::from_stage(bench.receiver.clone().stage((1, 0), |stage| Inlet::new(stage, 0))));
    let graph = match bench.kind.as_str() {
      | "source" => {
        let make = move || -> Source<u32> {
          Source::from_graph(GraphFragment::from_stage(next().stage((0, 1), |stage| Outlet::new(stage, 0))))
        };
        let source = if only_on_failures {
          RestartSource::on_failures_with_backoff(settings, make)
        } else {
          RestartSource::with_backoff(settings, make)
        };
        source.to(receiver)
      },
      | "sink" => {
        let sink = RestartSink::with_backoff(settings, move || -> Sink<u32, NotUsed> {
          Sink::from_graph(GraphFragment::from_stage(next().stage((1, 0), |stage| Inlet::new(stage, 0))))
        });
        sender.to(sink)
      },
      | "flow" => {
        let make = move || -> Flow<u32, u32, NotUsed> {
          let shape = |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0));
          Flow::from_graph(GraphFragment::from_stage(next().stage((1, 1), shape)))
        };
        let flow = if only_on_failures {
          RestartFlow::on_failures_with_backoff(settings, make)
        } else {
          RestartFlow::with_backoff(settings, make)
        };
        let delay = CancellationDelayAttribute::new(UNIT - EARLY);
        sender.via(flow.add_attributes(Attributes::from_attribute(delay))).to(receiver)
      },
      | other => panic!("the spec knows no kind `{other}`"),
    };
    graph.run(&bench.system.materializer).expect("a running stream");
    bench
  }

  fn newest(&self) -> PortUser {
    self.wrapped.lock().expect("wrapped").last().expect("a wrapped stream").clone()
  }

  fn apply(&mut self, action: &str) {
    let error = StreamError::from_message;
    match action {
      | "SenderGives" => self.sender.act(Act::Give(0)),
      | "SenderCompletes" => {
        self.sender_end = Some("completed");
        self.sender.act(Act::Complete);
      },
      | "SenderFails" => {
        self.sender_end = Some("failed");
        self.sender.act(Act::Fail(error("the sender failed")));
      },
      | "ReceiverAsks" => self.receiver.act(Act::Ask),
      | "ReceiverLeaves" => self.receiver.act(Act::CancelWithoutCause),
      | "WrappedAsks" => self.newest().act(Act::Ask),
      | "WrappedGives" => self.newest().act(Act::Give(0)),
      | "WrappedCompletes" => self.newest().act(Act::Complete),
      | "WrappedFails" => self.newest().act(Act::Fail(error("the wrapped stream failed"))),
      | "WrappedFailsForGood" => self.newest().act(Act::Fail(error(FOR_GOOD))),
      | "WrappedCancels" => self.newest().act(Act::CancelWithoutCause),
      | "WrappedCancelsForGood" => self.newest().act(Act::Cancel(error(FOR_GOOD))),
      | "TimePasses" => self.system.advance(UNIT),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn seen(&self) -> Seen {
    let side = |there: bool, state: &'static str| if there { state } else { "none" }.to_owned();
    let (has_sender, has_receiver) = (self.kind != "source", self.kind != "sink");
    let (newest, sender, receiver) = (self.newest(), self.sender.sight(), self.receiver.sight());
    let wrapped = newest.sight();
    let all = self.wrapped.lock().expect("wrapped");
    Seen {
      made: all.len(),
      sender: side(has_sender, self.sender_end.or(sender.output_end).unwrap_or("sending")),
      asked: sender.asked && sender.output_end.is_none(),
      receiver: side(has_receiver, receiver.input_end.unwrap_or("receiving")),
      received: receiver.got,
      input: side(has_sender, wrapped.input_end.unwrap_or("open")),
      taken: all[..all.len() - 1].iter().map(|user| user.sight().got).sum::<usize>() + wrapped.got,
      output: side(has_receiver, wrapped.output_end.unwrap_or("open")),
      wanted: wrapped.asked && wrapped.output_end.is_none(),
    }
  }
}

struct Restarts {
  threads: bool,
  bench: Option<Bench>,
}

impl Restarts {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Restarts {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["w", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Begin" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      let kind = pick(step, "kind");
      self.bench = Some(Bench::start(system, kind, pick(step, "onlyOnFailures"), pick(step, "limit")));
    }
    let bench = self.bench.as_mut().expect("a run begins with `Begin`");
    bench.apply(if step.action_taken() == "Begin" { "Idle" } else { step.action_taken() });
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("a run begins with `Begin`").seen())
  }
}

impl Driver for Restarts {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Restarts> for Seen {
  fn from_driver(driver: &Restarts) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Restarts {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_backoff_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Restarts::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_backoff_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Restarts::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_backoff_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Restarts::on_this_thread);
}
