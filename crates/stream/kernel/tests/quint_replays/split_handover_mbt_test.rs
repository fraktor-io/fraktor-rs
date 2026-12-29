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

//! Replays `specs/interface/split_handover_contract.qnt` on `SplitStage` in a running stream, whose
//! substreams run in streams of their own.

use fraktor_stream_kernel::kernel::{error::StreamError, substream::SplitStage, supervision::SupervisionDecider};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant},
  port_user::Act,
  resting_system::RestingSystem,
  split_bench::{End, SplitBench},
};

const SPEC: &str = "specs/interface/split_handover_contract.qnt";

/// The sender gives one number, `number * NUMBER + kind`.
const NUMBER: u32 = 10;

const RUNS: &[(&str, usize)] = &[
  ("firstElementThrowsUnderResumeTest", 4),
  ("laterElementThrowsUnderResumeTest", 7),
  ("firstElementOfTheEmptySubstreamThrowsTest", 7),
  ("laterElementThrowsUnderStopTest", 6),
  ("laterElementThrowsUnderRestartTest", 6),
  ("nextSubstreamOpensBehindASingleTest", 7),
  ("senderCompletesBehindASingleTest", 5),
  ("emptySubstreamCompletesTest", 5),
  ("senderFailsBehindASingleTest", 6),
  ("receiverLeavesBehindASingleTest", 5),
  ("splitWithoutDemandFailsTest", 7),
  ("plainElementWaitsForDemandTest", 9),
  ("splitAfterGoesOnBehindTheReceiverTest", 8),
  ("splitWithoutAReceiverEndsTheStageTest", 8),
  ("drainsWithoutAReceiverTest", 8),
  ("restartDrainsTest", 8),
  ("stopCancelsWithASubstreamTest", 5),
  ("unusedFirstElementKeepsTheStageTest", 7),
  ("lastFirstElementCompletesTheStageTest", 5),
  ("splitWhenMovesTheElementTest", 8),
];

const MUTANTS: &[Mutant<'_>] = &[
  // What `splitAfter` did before #3623: the strategy decided also without a substream.
  Mutant {
    name: "BugResumesWithoutASubstream",
    run: "firstElementThrowsUnderResumeTest",
    edits: &[
      (
        "else if (element == Throws) ended({ ...s, unguarded: true }, GotPredicateFailure, SawPredicateFailure)",
        "else if (element == Throws and s.strategy == Resume) pulled({ ...s, unguarded: true })\
         \n    else if (element == Throws) ended({ ...s, unguarded: true }, GotPredicateFailure, SawPredicateFailure)",
      ),
      ("\n    .then(idle).expect(invariant)", ""),
    ],
    violates: ("failureWithoutASubstreamEndsTheStage", "senderGives"),
    diverges: "firstElementThrowsUnderResumeTest step 2 SenderGives.asked: expected true, got false",
  },
  // What `splitAfter` did before #3623: the next substream waited for its first element.
  Mutant {
    name: "BugNextSubstreamWaitsForAnElement",
    run: "emptySubstreamCompletesTest",
    edits: &[("else handedOver(pushed(s, Single(s.given)), [])", "else pushed(s, Single(s.given))")],
    violates: ("aSingleHasASubstreamBehindIt", "senderGives"),
    diverges: "emptySubstreamCompletesTest step 3 ReceiverAsks.asked: expected true, got false",
  },
  Mutant {
    name: "BugHandsOverWithoutDemand",
    run: "emptySubstreamCompletesTest",
    edits: &[("val waits = not(s.outAsked)", "val waits = false"), (".then(receiverAsks).then(senderCompletes)", "")],
    violates: ("everySubstreamWasAskedFor", "senderGives"),
    diverges: "emptySubstreamCompletesTest step 2 SenderGives.substreams: expected [{\"consumer\":{\"tag\":\"Consuming\"},\"got\":[]},{\"consumer\":{\"tag\":\"Consuming\"},\"got\":[]}], got [{\"consumer\":{\"tag\":\"Consuming\"},\"got\":[]}]",
  },
  Mutant {
    name: "BugRestartDropsTheElement",
    run: "laterElementThrowsUnderRestartTest",
    edits: &[("| Throws => if (s.strategy == Resume) pulled(s)", "| Throws => if (s.strategy != Stop) pulled(s)")],
    violates: ("onlyResumeDropsAnElement", "senderGives"),
    diverges: "laterElementThrowsUnderRestartTest step 5 SenderGives.asked: expected true, got false",
  },
  // What a split did before #3623 once `out` was closed.
  Mutant {
    name: "BugCancelWithoutAReceiverEndsTheStage",
    run: "drainsWithoutAReceiverTest",
    edits: &[
      (
        "if (state.sender != Sending or state.strategy == Stop)",
        "if (state.sender != Sending or state.strategy == Stop or state.receiver == Left)",
      ),
      (
        "\n    .then(senderGives(Plain)).expect(state.asked and invariant)\
        \n    .then(senderGives(Splits)).expect(state.sender == Cancelled and invariant)",
        "",
      ),
    ],
    violates: ("aCancelledSubstreamIsDrained", "consumerCancels"),
    diverges: "drainsWithoutAReceiverTest step 5 ConsumerCancels.asked: expected false, got true",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Decision {
  SplitBefore,
  SplitAfter,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Strategy {
  Stop,
  Resume,
  Restart,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Element {
  Plain,
  Splits,
  Throws,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Sender {
  Sending,
  Completed,
  Failed,
  Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Receiver {
  Receiving,
  Left,
  GotCompletion,
  GotPredicateFailure,
  GotSenderFailure,
  GotPushFailure,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Consumer {
  Consuming,
  Gone,
  SawCompletion,
  SawPredicateFailure,
  SawSenderFailure,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Substream {
  got: Vec<u32>,
  consumer: Consumer,
}

/// What the neighbours of the stage see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  asked: bool,
  sender: Sender,
  receiver: Receiver,
  substreams: Vec<Substream>,
}

fn split_by(decision: Decision) -> SplitStage<u32> {
  let predicate = |number: &u32| match number % NUMBER {
    | 0 => Ok(false),
    | 1 => Ok(true),
    | _ => Err(StreamError::from_message("the predicate failed")),
  };
  match decision {
    | Decision::SplitBefore => SplitStage::when(predicate),
    | Decision::SplitAfter => SplitStage::after(predicate),
  }
}

fn decider_of(strategy: Strategy) -> SupervisionDecider {
  match strategy {
    | Strategy::Stop => SupervisionDecider::stopping(),
    | Strategy::Resume => SupervisionDecider::resuming(),
    | Strategy::Restart => SupervisionDecider::restarting(),
  }
}

struct Splitting {
  system: fn() -> RestingSystem,
  bench: Option<SplitBench>,
  given: u32,
  sender: Sender,
}

impl Splitting {
  fn on_this_thread() -> Self {
    Self { system: RestingSystem::on_this_thread, bench: None, given: 0, sender: Sender::Sending }
  }

  fn on_threads() -> Self {
    Self { system: RestingSystem::on_threads, ..Self::on_this_thread() }
  }

  fn seen(&self) -> Seen {
    let bench = self.bench.as_ref().expect("Start comes first");
    let substreams = bench.consumers().iter().map(|consumer| {
      let taken = consumer.taken();
      let end = match &taken.end {
        | None => Consumer::Consuming,
        | Some(End::Left) => Consumer::Gone,
        | Some(End::Completed) => Consumer::SawCompletion,
        | Some(End::Failed(error)) if error == "the predicate failed" => Consumer::SawPredicateFailure,
        | Some(End::Failed(error)) if error == "the sender failed" => Consumer::SawSenderFailure,
        | Some(End::Failed(error)) => panic!("the spec has no such end of a substream: {error}"),
      };
      Substream { got: taken.elements.iter().map(|number| number / NUMBER).collect(), consumer: end }
    });
    Seen {
      asked: bench.asked(),
      sender: if bench.sender_end() == Some("cancelled") { Sender::Cancelled } else { self.sender },
      receiver: match bench.receiver_end() {
        | None => Receiver::Receiving,
        | Some(End::Left) => Receiver::Left,
        | Some(End::Completed) => Receiver::GotCompletion,
        | Some(End::Failed(error)) if error == "the predicate failed" => Receiver::GotPredicateFailure,
        | Some(End::Failed(error)) if error == "the sender failed" => Receiver::GotSenderFailure,
        | Some(End::Failed(error)) if error.contains("CannotPush") => Receiver::GotPushFailure,
        | Some(End::Failed(error)) => panic!("the spec has no such end: {error}"),
      },
      substreams: substreams.collect(),
    }
  }
}

impl ReplayDriver for Splitting {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let (split, decider) = (split_by(pick(step, "decision")), decider_of(pick(step, "strategy")));
      self.bench = Some(SplitBench::start((self.system)(), split, decider));
      return Ok(());
    }
    let bench = self.bench.as_mut().expect("Start comes first");
    match step.action_taken() {
      | "ReceiverAsks" => bench.receiver(true),
      | "ReceiverCancels" => bench.receiver(false),
      | "SenderGives" => {
        self.given += 1;
        let kind = match pick(step, "element") {
          | Element::Plain => 0,
          | Element::Splits => 1,
          | Element::Throws => 2,
        };
        bench.sender(Act::Give(self.given * NUMBER + kind));
      },
      | "SenderCompletes" => {
        self.sender = Sender::Completed;
        bench.sender(Act::Complete);
      },
      | "SenderFails" => {
        self.sender = Sender::Failed;
        bench.sender(Act::Fail(StreamError::from_message("the sender failed")));
      },
      | "ConsumerAsks" => bench.consumer(pick(step, "index"), true),
      | "ConsumerCancels" => bench.consumer(pick(step, "index"), false),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen())
  }
}

impl Driver for Splitting {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Splitting> for Seen {
  fn from_driver(driver: &Splitting) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn split_handover_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Splitting::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn split_handover_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Splitting::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn split_handover_follows_the_cached_runs() {
  replay_cached_runs("split_handover_contract", RUNS, Splitting::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn split_handover_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Splitting::on_this_thread);
}

/// Each run of `Source.single` gives the element.
#[test]
fn the_single_source_of_a_split_runs_more_than_once() {
  let mut bench =
    SplitBench::start(RestingSystem::on_this_thread(), split_by(Decision::SplitAfter), decider_of(Strategy::Stop));
  bench.receiver(true);
  bench.sender(Act::Give(NUMBER + 1));
  bench.consumer(0, true);
  let again = bench.run_again(0);
  for consumer in [&bench.consumers()[0], &again] {
    let taken = consumer.taken();
    assert_eq!((taken.elements.as_slice(), &taken.end), ([NUMBER + 1].as_slice(), &Some(End::Completed)));
  }
}

#[test]
fn the_replay_on_threads_leaves_the_thread_of_the_test() {
  let bench =
    SplitBench::start(RestingSystem::on_threads(), split_by(Decision::SplitAfter), decider_of(Strategy::Stop));
  assert!(bench.pooled_runs() > 0);
}
