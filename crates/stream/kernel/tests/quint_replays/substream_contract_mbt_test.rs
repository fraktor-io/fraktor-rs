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

//! Replays `specs/interface/substream_groupby_split_contract.qnt` on `groupBy`, `splitWhen` and
//! `splitAfter` in a running stream, whose substreams run in streams of their own.

use std::num::NonZeroUsize;

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  substream::{GroupByStage, SplitStage},
  supervision::SupervisionDecider,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{de::IgnoredAny, Deserialize, Serialize};

use crate::{
  limited_bench::{failed_function, LimitedBench, Substreams},
  mbt_support_test::{assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant},
  port_user::Act,
  resting_system::RestingSystem,
  split_bench::End,
};

const SPEC: &str = "specs/interface/substream_groupby_split_contract.qnt";

/// `BUDGET` of the spec.
const BUDGET: usize = 2;
/// The sender gives one number, `number * NUMBER + kind`. The kind is a key of `groupBy`, or what the
/// predicate of a split says.
const NUMBER: u32 = 10;
const PLAIN: u32 = 0;
const SPLITS: u32 = 1;
const FAILS: u32 = 9;

const RUNS: &[(&str, usize)] = &[
  ("eachKeyHasItsSubstreamTest", 14),
  ("waitingElementBlocksTheOtherConsumerTest", 12),
  ("cancelledConsumerLeavesTheOthersTest", 9),
  ("cancellationDropsTheWaitingElementTest", 7),
  ("earlyCancellationEndsTheStreamTest", 2),
  ("emptyStreamCompletesTest", 3),
  ("senderFailureReachesTheConsumersTest", 5),
  ("keyFailureEndsTheStreamTest", 6),
  ("keyFailureDropsTheElementTest", 7),
  ("oneKeyTooManyEndsTheStreamTest", 9),
  ("oneKeyTooManyIsDroppedTest", 7),
  ("closedKeysCountAgainstTheBudgetTest", 9),
  ("closedKeyComesBackTest", 8),
  ("newSubstreamWaitsForTheReceiverTest", 10),
  ("twoConsumersAskTheSenderOnceTest", 11),
  ("lastConsumerEndsTheStreamBehindTheReceiverTest", 8),
  ("newKeyBehindTheReceiverWaitsForGoodTest", 8),
  ("firstElementOutlivesTheSenderTest", 8),
  ("firstElementEndsAnAbandonedStreamTest", 9),
  ("delayedSubstreamKeepsAnAbandonedStreamTest", 12),
  ("usedSubstreamHasNoLimitTest", 7),
  ("limitsAreIndependentTest", 11),
  ("lateConsumerGetsWhatWaitedTest", 10),
  ("lateConsumerCancelsTest", 7),
  ("demandForALateSubstreamFailsTest", 10),
  ("senderFailureReachesALateConsumerTest", 6),
  ("unusedSubstreamDoesNotKeepAFinishedStreamTest", 6),
  ("limitLeavesAnAbandonedStreamTest", 6),
  ("lateFirstElementDelaysTheCompletionTest", 9),
  ("oldLimitStrikesTheNextSubstreamTest", 8),
  ("newSubstreamRestartsTheLimitTest", 8),
  ("unusedSplitTimesOutTest", 8),
  ("senderFailureEndsATimedOutSplitTest", 6),
  ("splitWhenOpensTheNextSubstreamTest", 10),
  ("splitAfterKeepsTheElementTest", 13),
  ("cancelledSplitEndsTheStreamTest", 4),
];

/// Leaves out the ends that the neighbours bring about. Most samples stop there, before they reach a rare
/// state. A violation without them is one of the whole model too.
const NO_EARLY_END: (&str, &str) = (
  "      receiverCancels,\n      senderGives(element),\n      senderCompletes,\n      senderFails,",
  "      senderGives(element),",
);

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugUsedKeysAreFree",
    run: "closedKeysCountAgainstTheBudgetTest",
    edits: &[
      NO_EARLY_END,
      ("and countedPlaces(c) + c.usedUp >= BUDGET)", "and countedPlaces(c) >= BUDGET)"),
    ],
    violates: ("contractKept", "senderGives"),
    diverges: "closedKeysCountAgainstTheBudgetTest step 8 SenderGives.receiver: expected {\"tag\":\"Receiving\"}, got {\"tag\":\"GotTooMany\"}",
  },
  // The limit does what a cancellation does. The stage only stops counting on the substream.
  Mutant {
    name: "BugLimitDropsTheElement",
    run: "lateConsumerCancelsTest",
    edits: &[
      NO_EARLY_END,
      (
        "...placed(rest, place, { ...sub, late: true }),",
        "...senderAsked(placed(rest, place, { ...sub, late: true, backlog: false })),",
      ),
    ],
    violates: ("waitingElementsStay", "limitRunsOut"),
    diverges: "lateConsumerCancelsTest step 5 LimitRunsOut.stage: expected {\"asked\":true}, got {\"asked\":false}",
  },
  Mutant {
    name: "BugTimedOutSplitAsksTheSender",
    run: "unusedSplitTimesOutTest",
    edits: &[(
      "placed(rest, place, { ...sub, life: Expired })",
      "{ ...placed(rest, place, { ...sub, life: Expired }), asked: true }",
    )],
    violates: ("contractKept", "limitRunsOut"),
    diverges: "unusedSplitTimesOutTest step 3 LimitRunsOut.stage: expected {\"asked\":true}, got {\"asked\":false}",
  },
  Mutant {
    name: "BugHeldElementBlocksNobody",
    run: "waitingElementBlocksTheOtherConsumerTest",
    edits: &[
      NO_EARLY_END,
      ("if (c.senderOver or isOneHeld(c) or isOneWaiting(c)) c", "if (c.senderOver or isOneWaiting(c)) c"),
    ],
    violates: ("contractKept", "receiverAsks"),
    diverges: "waitingElementBlocksTheOtherConsumerTest step 9 ConsumerAsks.stage: expected {\"asked\":true}, got {\"asked\":false}",
  },
  // `groupBy` never fails the source of a late substream. Only a split does.
  Mutant {
    name: "BugLateSourceFails",
    run: "senderFailureReachesALateConsumerTest",
    edits: &[(
      "finished(sub, SawTimeout)\n          else sub",
      "finished(sub, SawTimeout)\n          else if (now.late) finished(sub, SawTimeout) else sub",
    )],
    violates: ("onlyASplitFailsALateSource", "limitRunsOut"),
    diverges: "senderFailureReachesALateConsumerTest step 4 ConsumerAsks.substreams: expected [{\"consumer\":{\"tag\":\"SawTimeout\"},\"got\":[]}], got [{\"consumer\":{\"tag\":\"Consuming\"},\"got\":[1]}]",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Operator {
  GroupBy,
  GroupByRecreating,
  SplitWhen,
  SplitAfter,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Strategy {
  Stop,
  Resume,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Index {
  index: usize,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Given {
  Opens(IgnoredAny),
  For(Index),
  Fails(IgnoredAny),
  Separates(IgnoredAny),
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Sender {
  Sending,
  Completing,
  Failing,
  Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Receiver {
  Receiving,
  Left,
  GotCompletion,
  GotKeyFailure,
  GotTooMany,
  GotSenderFailure,
  GotLateFailure,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Consumer {
  Unopened,
  Consuming,
  Gone,
  SawCompletion,
  SawKeyFailure,
  SawTooMany,
  SawSenderFailure,
  SawLateFailure,
  SawTimeout,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Substream {
  got: Vec<u32>,
  consumer: Consumer,
}

/// What the stage shows the sender while the stream runs.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Shown {
  asked: bool,
}

/// What the neighbours of the stage see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  stage: Shown,
  given: u32,
  sender: Sender,
  receiver: Receiver,
  substreams: Vec<Substream>,
}

fn key_of(number: u32) -> Result<u32, StreamError> {
  match number % NUMBER {
    | FAILS => Err(failed_function()),
    | key => Ok(key),
  }
}

fn splits(number: u32) -> Result<bool, StreamError> {
  Ok(key_of(number)? == SPLITS)
}

fn substreams_of(operator: Operator) -> Substreams {
  let grouped = GroupByStage::new(NonZeroUsize::new(BUDGET).expect("positive"), |number| key_of(*number));
  match operator {
    | Operator::GroupBy => Substreams::Grouped(grouped),
    | Operator::GroupByRecreating => Substreams::Grouped(grouped.with_allow_closed_substream_recreation(true)),
    | Operator::SplitWhen => Substreams::Split(SplitStage::when(|number| splits(*number))),
    | Operator::SplitAfter => Substreams::Split(SplitStage::after(|number| splits(*number))),
  }
}

fn decider_of(strategy: Strategy) -> SupervisionDecider {
  match strategy {
    | Strategy::Stop => SupervisionDecider::stopping(),
    | Strategy::Resume => SupervisionDecider::resuming(),
  }
}

fn receiver_of(end: Option<&End>) -> Receiver {
  match end {
    | None => Receiver::Receiving,
    | Some(End::Left) => Receiver::Left,
    | Some(End::Completed) => Receiver::GotCompletion,
    | Some(End::Failed(error)) if *error == failed_function().to_string() => Receiver::GotKeyFailure,
    | Some(End::Failed(error)) if error == "the sender failed" => Receiver::GotSenderFailure,
    | Some(End::Failed(error)) if error.contains("too many substreams open") => Receiver::GotTooMany,
    | Some(End::Failed(error)) if error.contains("held element timed out") => Receiver::GotLateFailure,
    | Some(End::Failed(error)) => panic!("the spec has no such end: {error}"),
  }
}

fn consumer_of(end: Option<&End>) -> Consumer {
  match end {
    | None => Consumer::Consuming,
    | Some(End::Left) => Consumer::Gone,
    | Some(End::Completed) => Consumer::SawCompletion,
    | Some(End::Failed(error)) if *error == failed_function().to_string() => Consumer::SawKeyFailure,
    | Some(End::Failed(error)) if error == "the sender failed" => Consumer::SawSenderFailure,
    | Some(End::Failed(error)) if error.contains("too many substreams open") => Consumer::SawTooMany,
    | Some(End::Failed(error)) if error.contains("held element timed out") => Consumer::SawLateFailure,
    | Some(End::Failed(error)) if error.contains("has not been materialized") => Consumer::SawTimeout,
    | Some(End::Failed(error)) => panic!("the spec has no such end of a substream: {error}"),
  }
}

/// The key of a substream that the receiver got.
struct Handed {
  key: u32,
  cancelled: bool,
}

struct Grouping {
  system: fn() -> RestingSystem,
  bench: Option<LimitedBench>,
  operator: Operator,
  given: u32,
  sender: Sender,
  handed: Vec<Handed>,
  /// The key of the last element that was to open a substream.
  opening: u32,
}

impl Grouping {
  fn on_this_thread() -> Self {
    Self {
      system: RestingSystem::on_this_thread,
      bench: None,
      operator: Operator::GroupBy,
      given: 0,
      sender: Sender::Sending,
      handed: Vec::new(),
      opening: PLAIN,
    }
  }

  fn on_threads() -> Self {
    Self { system: RestingSystem::on_threads, ..Self::on_this_thread() }
  }

  /// A key without a substream. With recreation a cancelled substream gives its key back.
  fn new_key(&self) -> u32 {
    let is_free = |key: &u32| match self.operator {
      | Operator::GroupByRecreating => self.handed.iter().all(|one| one.key != *key || one.cancelled),
      | _ => self.given == 1 || *key > self.opening,
    };
    (0..FAILS).find(is_free).expect("a free key")
  }

  fn kind_of(&mut self, given: Given) -> u32 {
    let is_split = matches!(self.operator, Operator::SplitWhen | Operator::SplitAfter);
    match given {
      | Given::Opens(_) | Given::For(_) if is_split => PLAIN,
      | Given::Opens(_) => {
        self.opening = self.new_key();
        self.opening
      },
      | Given::For(substream) => self.handed[substream.index].key,
      | Given::Fails(_) => FAILS,
      | Given::Separates(_) => SPLITS,
    }
  }

  fn bench(&mut self) -> &mut LimitedBench {
    self.bench.as_mut().expect("Start comes first")
  }

  fn seen(&self) -> Seen {
    let bench = self.bench.as_ref().expect("Start comes first");
    let substreams = bench.consumers(|taken| match taken {
      | None => Substream { got: Vec::new(), consumer: Consumer::Unopened },
      | Some(taken) => Substream {
        got: taken.elements.iter().map(|number| number / NUMBER).collect(),
        consumer: consumer_of(taken.end.as_ref()),
      },
    });
    Seen {
      stage: Shown { asked: bench.asked() },
      given: self.given,
      sender: if bench.is_cancelled() { Sender::Cancelled } else { self.sender },
      receiver: receiver_of(bench.receiver_end().as_ref()),
      substreams,
    }
  }

  fn act(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Start" => {
        self.operator = pick(step, "operator");
        let (substreams, decider) = (substreams_of(self.operator), decider_of(pick(step, "strategy")));
        self.bench = Some(LimitedBench::start((self.system)(), substreams, decider));
      },
      | "ReceiverAsks" => self.bench().receiver(true),
      | "ReceiverCancels" => self.bench().receiver(false),
      | "SenderGives" => {
        self.given += 1;
        let kind = self.kind_of(pick(step, "element"));
        let number = self.given * NUMBER + kind;
        self.bench().sender(Act::Give(number));
      },
      | "SenderCompletes" => {
        self.sender = Sender::Completing;
        self.bench().sender(Act::Complete);
      },
      | "SenderFails" => {
        self.sender = Sender::Failing;
        self.bench().sender(Act::Fail(StreamError::from_message("the sender failed")));
      },
      | "ConsumerAsks" => self.bench().consumer(pick(step, "index"), true),
      | "ConsumerCancels" => {
        let index: usize = pick(step, "index");
        self.handed[index].cancelled = true;
        self.bench().consumer(index, false);
      },
      | "LimitRunsOut" => self.bench().time_out(pick(step, "index")),
      | "TimePasses" => self.bench().wait_long(),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }
}

impl ReplayDriver for Grouping {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.act(step);
    let got = self.bench().handed_over();
    let key = self.opening;
    self.handed.resize_with(got, || Handed { key, cancelled: false });
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen())
  }
}

impl Driver for Grouping {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Grouping> for Seen {
  fn from_driver(driver: &Grouping) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn substream_contract_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Grouping::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn substream_contract_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Grouping::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn substream_contract_follows_the_cached_runs() {
  replay_cached_runs("substream_groupby_split_contract", RUNS, Grouping::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn substream_contract_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Grouping::on_this_thread);
}

#[test]
fn the_replay_on_threads_leaves_the_thread_of_the_test() {
  let bench =
    LimitedBench::start(RestingSystem::on_threads(), substreams_of(Operator::GroupBy), decider_of(Strategy::Stop));
  assert!(bench.pooled_runs() > 0);
}
