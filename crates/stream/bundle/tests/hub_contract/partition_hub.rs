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

//! Replays `partition_hub_contract.qnt` against a PartitionHub.

use std::{
  collections::{BTreeMap, BTreeSet},
  sync::{
    mpsc::{self, Receiver, Sender},
    Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  hub::partition::{ConsumerInfo, PartitionHub, PartitionHubSource},
  stage::StageContext,
};
use quint_connect::{runner::run_test, Config, Driver, Result as Replayed, Step};
use serde::Deserialize;

use super::{
  audience::{run_hub, Audience, Call, Seen, Shown},
  island::{HandDriven, Host, Island, Peer},
  replay::{
    assert_each_is_caught, is_cache_mode, live_outcome, observed, replay_cached_walks, Broken, Compared, Observation,
    Outcome, Picks, Replay, SharedLog, Stage, Walks, AT_REST,
  },
};
use crate::support::TestTime;

/// What the thread of the hub is told to do.
enum Order {
  Act(Box<dyn FnOnce(&mut StageContext<'_>) + Send>),
  HandleMessages,
  Stop,
}

pub(crate) enum Answer {
  Choose(u64),
  Drop,
  Fail,
}

/// Runs a PartitionHub whose partitioner waits until the walk says what it answers.
pub(crate) trait PartitionHost: Host {
  type Hub: AskingIsland;

  /// Starts a hub, and returns its source.
  fn start_hub(&self, start_after: usize, buffer: usize) -> (Self::Hub, PartitionHubSource<i64>);
}

pub(crate) trait AskingIsland: Island {
  /// The partitioner waits for the answer to this.
  fn question(&mut self) -> &mut Option<Call>;

  /// Answers a question that the walk has taken.
  fn answer(&mut self, answer: Answer);
}

enum Report {
  /// The partitioner has been called and waits for its answer.
  Called(Call),
  /// The order is carried out. So many messages were handled.
  Done(usize),
}

/// A hub on a thread of its own. Its partitioner waits there until the walk says what it answers.
pub(crate) struct Operator {
  orders: Sender<Order>,
  answers: Sender<Answer>,
  reports: Receiver<Report>,
  producer: Peer,
  /// The partitioner waits for the answer to this.
  question: Option<Call>,
}

fn operator(start_after: usize, buffer: usize) -> (Operator, PartitionHubSource<i64>) {
  let (orders, received) = mpsc::channel();
  let (answers, answered) = mpsc::channel();
  let (report, reports) = mpsc::channel();
  let (start, started) = mpsc::channel();
  thread::spawn(move || {
    let of_partitioner = report.clone();
    let hub = asking_hub(start_after, buffer, move |call| {
      // Nobody listens or answers after the end of a walk.
      drop(of_partitioner.send(Report::Called(call)));
      answered.recv().unwrap_or(Answer::Drop)
    });
    let (mut island, source) = run_hub(&HandDriven, &hub);
    start.send((island.peer().clone(), source)).expect("the walk waits for the hub");
    for order in received {
      let mut handled = 0;
      match order {
        | Order::Act(action) => island.act(action),
        | Order::HandleMessages => handled = island.handle_messages(),
        | Order::Stop => island.stop(),
      }
      // Nobody listens after the end of a walk.
      drop(report.send(Report::Done(handled)));
    }
  });
  let (producer, source) = started.recv().expect("the hub starts");
  (Operator { orders, answers, reports, producer, question: None }, source)
}

/// A hub whose partitioner answers what `ask` returns.
pub(crate) fn asking_hub(
  start_after: usize,
  buffer: usize,
  ask: impl Fn(Call) -> Answer + Send + 'static,
) -> PartitionHub<i64> {
  let ask = Mutex::new(Some(ask));
  let partitioner = move || {
    let ask = ask.lock().expect("the question").take().expect("one hub is started");
    move |consumers: &ConsumerInfo<'_>, element: &i64| ask_the_walk(consumers, *element, &ask)
  };
  PartitionHub::stateful(partitioner, start_after, buffer).expect("a valid buffer size")
}

fn ask_the_walk(
  consumers: &ConsumerInfo<'_>,
  element: i64,
  ask: &impl Fn(Call) -> Answer,
) -> Result<Option<u64>, StreamError> {
  let ids: Vec<u64> = consumers.consumer_ids().collect();
  let shown = ids.iter().map(|&id| Ok(Shown { id, queue_size: consumers.queue_size(id)? }));
  let call = Call {
    element,
    consumers: shown.collect::<Result<_, StreamError>>()?,
    ascending: ids.windows(2).all(|pair| pair[0] < pair[1]),
  };
  match ask(call) {
    | Answer::Choose(id) => Ok(Some(id)),
    | Answer::Fail => Err(StreamError::from_message("the replay lets the partitioner fail")),
    | Answer::Drop => Ok(None),
  }
}

impl Operator {
  /// The thread hears nothing while the partitioner waits for its answer.
  fn tell(&mut self, order: Order) -> usize {
    if self.question.is_some() {
      return 0;
    }
    self.orders.send(order).expect("the thread runs until the end of the walk");
    self.wait()
  }

  /// Waits until the order is carried out or the partitioner is called.
  fn wait(&mut self) -> usize {
    let limit = TestTime::dilated(Duration::from_secs(20));
    match self.reports.recv_timeout(limit).expect("the thread reports") {
      | Report::Called(call) => {
        self.question = Some(call);
        0
      },
      | Report::Done(handled) => handled,
    }
  }
}

impl AskingIsland for Operator {
  fn question(&mut self) -> &mut Option<Call> {
    &mut self.question
  }

  fn answer(&mut self, answer: Answer) {
    self.answers.send(answer).expect("the partitioner waits for its answer");
    self.wait();
  }
}

impl PartitionHost for HandDriven {
  type Hub = Operator;

  fn start_hub(&self, start_after: usize, buffer: usize) -> (Operator, PartitionHubSource<i64>) {
    operator(start_after, buffer)
  }
}

impl Island for Operator {
  fn peer(&self) -> &Peer {
    &self.producer
  }

  fn act(&mut self, action: impl FnOnce(&mut StageContext<'_>) + Send + 'static) {
    self.tell(Order::Act(Box::new(action)));
  }

  fn handle_messages(&mut self) -> usize {
    self.tell(Order::HandleMessages)
  }

  fn stop(&mut self) {
    self.tell(Order::Stop);
  }
}

/// An element and the consumer that gets it.
#[derive(Deserialize)]
struct Choice {
  who: usize,
}

type PartitionAudience<T> = Audience<T, <T as PartitionHost>::Hub, PartitionHubSource<i64>>;

/// The type `Demand` of the spec.
#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Demand {
  #[serde(rename = "MustNotAsk")]
  Forbidden,
  #[serde(rename = "MayAsk")]
  Allowed,
  #[serde(rename = "MustAsk")]
  Required,
}

/// The part of the type `Contract` of the spec that says what the hub may do.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Contract {
  observed: Seen,
  buffer: i64,
  given: i64,
  partitioned: i64,
  attached: BTreeSet<i64>,
  size: BTreeMap<i64, i64>,
  demand: Demand,
}

impl Contract {
  /// `hasRoom` of the spec.
  fn has_room(&self) -> bool {
    let queued: i64 = self.attached.iter().map(|who| self.size[who]).sum();
    queued + self.given - self.partitioned < self.buffer
  }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(from = "Contract")]
pub(crate) struct PartitionSeen {
  seen: Seen,
  /// The hub may ask the producer, but need not (`bufferLimitsTheProducer` with `MayAsk`). Only the
  /// spec says so.
  may_ask: bool,
}

impl From<Contract> for PartitionSeen {
  fn from(contract: Contract) -> Self {
    Self { may_ask: contract.demand == Demand::Allowed && contract.has_room(), seen: contract.observed }
  }
}

impl Observation for PartitionSeen {
  fn differences(&self, other: &Self) -> Vec<&'static str> {
    self.seen.differences(&other.seen)
  }
}

/// When the hub looks for room after an element, relative to the consumer that it has woken for it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Look {
  /// Before the consumer takes the element, as the one actor of the spec does.
  BeforeTheConsumer,
  /// The consumer runs at the same time, so the hub may already see the room that it makes.
  AtTheSameTime,
}

/// A PartitionHub whose islands run on `T`.
pub(crate) struct Partition<T: PartitionHost> {
  host: T,
  look: Look,
  audience: Option<PartitionAudience<T>>,
}

impl<T: PartitionHost + Clone> Partition<T> {
  pub(crate) fn on(host: T, look: Look) -> Self {
    Self { host, look, audience: None }
  }

  /// Starts a hub, with a first consumer unless `more` is negative.
  pub(crate) fn open(&mut self, start_after: usize, buffer: usize, more: i64) {
    let (hub, source) = self.host.start_hub(start_after, buffer);
    self.audience = Some(Audience::new(self.host.clone(), hub, source, more));
  }

  pub(crate) fn audience(&mut self) -> &mut PartitionAudience<T> {
    self.audience.as_mut().expect("the walk has started")
  }

  /// Shows what the partitioner is asked, if it is asked anything, and answers.
  pub(crate) fn answer(&mut self, answer: Answer) {
    let audience = self.audience();
    if let Some(call) = audience.hub.question().take() {
      audience.seen.call = call;
      audience.hub.answer(answer);
      audience.run();
    }
  }
}

impl<T: PartitionHost + Clone> Stage for Partition<T> {
  type Observation = PartitionSeen;

  const STATE: &'static [&'static str] = &["s"];

  const HUB_ACTIONS: &'static [&'static str] = &[
    "hubAttaches",
    "hubRemoves",
    "hubAsks",
    "hubDelivers",
    "hubConcludes",
    "hubCancels",
    "partitionerChooses",
    "partitionerDrops",
    "partitionerNamesStranger",
    "partitionerThrows",
  ];

  fn start(&mut self, picks: Picks<'_>) {
    self.open(picks.get("startAfter"), picks.get("buffer"), picks.get("more"));
  }

  /// Pekko's hub wakes the consumer of an element before it looks for room (Hub.scala:1339-1346).
  /// If the consumer is quick, the hub asks where the one actor of the spec does not. The contract
  /// lets it, so this is shown only when the spec asks as well.
  fn settle(&mut self, expected: &PartitionSeen) {
    let look = self.look;
    let audience = self.audience();
    audience.settle();
    audience.seen.called_at_rest = audience.hub.question().is_some();
    if look == Look::AtTheSameTime && expected.may_ask && !expected.seen.shows_demand() {
      audience.seen.hide_demand();
    }
  }

  /// The number of a consumer in the spec is its identifier.
  fn perform(&mut self, action: &str, picks: Picks<'_>) {
    match action {
      | "partitionerChooses" | "partitionerNamesStranger" => self.answer(Answer::Choose(picks.get("who"))),
      | "partitionerDrops" => self.answer(Answer::Drop),
      | "partitionerThrows" => self.answer(Answer::Fail),
      | "hubDelivers" => {
        self.audience().show_element(picks.get::<Choice>("w").who);
      },
      | other => self.audience().perform(other, picks),
    }
  }

  fn observation(&self) -> PartitionSeen {
    let seen = self.audience.as_ref().expect("the walk has started").seen.clone();
    PartitionSeen { seen, may_ask: false }
  }
}

impl Driver for Replay<Partition<HandDriven>> {
  type State = Compared<PartitionSeen>;

  fn config() -> Config {
    observed::<Partition<HandDriven>>()
  }

  fn step(&mut self, step: &Step) -> Replayed {
    self.play(step);
    Ok(())
  }
}

pub(crate) const WALKS: Walks = Walks {
  path: "../kernel/specs/interface/partition_hub_contract.qnt",
  spec: "partition_hub_contract",
  broken: None,
  count: 1_000,
  steps: 20,
};

fn replay(walks: Walks) -> Outcome<PartitionSeen> {
  if is_cache_mode() {
    return replay_cached_walks(walks, || Partition::on(HandDriven, Look::BeforeTheConsumer));
  }
  let log = SharedLog::default();
  let replayed = walks.runs().try_for_each(|run| {
    if walks.broken.is_some() && log.has_divergence() {
      return Ok(());
    }
    run_test(Replay::new(Partition::on(HandDriven, Look::BeforeTheConsumer), walks, &log), run)
  });
  live_outcome(walks, replayed, &log)
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_partition_hub_keeps_the_contract() {
  replay(WALKS).assert_agreement(&[
    "init",
    "hubAttaches",
    "hubRemoves",
    "hubAsks",
    "hubDelivers",
    "hubConcludes",
    "hubCancels",
    "partitionerChooses",
    "partitionerDrops",
    "partitionerNamesStranger",
    "partitionerThrows",
    "producerGives",
    "producerCompletes",
    "producerFails",
    "hubIsStopped",
    "consumerJoins",
    "cancelledConsumerJoins",
    "consumerAsks",
    "consumerCancels",
    "consumerFails",
    "nobodyActs",
  ]);
}

/// All broken versions of the spec but `completeBugKeepsWhatWaits`. It attaches a newcomer that is
/// completed at once, and no user sees more.
const BROKEN: [Broken; 29] = [
  Broken::new("callBugTooEarly", &["partitionerDrops"], &[("callBugTooEarly", &["call"])]),
  Broken::new("callBugForgetsElement", &[], &[(AT_REST, &["call"])]),
  Broken::new("callBugSkipsOne", &["partitionerDrops"], &[("callBugSkipsOne", &["call"])]),
  Broken::new("callBugReversesTheOrder", &["partitionerDrops"], &[("callBugReversesTheOrder", &["call"])]),
  Broken::new("callBugShowsNoSizes", &["partitionerDrops"], &[("callBugShowsNoSizes", &["call"])]),
  Broken::new("callBugHidesTheCancelled", &["partitionerDrops"], &[("callBugHidesTheCancelled", &["call"])]),
  Broken {
    action: "routeBugToAnother",
    call: "{ nondet who = s.attached.oneOf() nondet other = s.attached.oneOf() routeBugToAnother(who, other) }",
    really: &["partitionerChooses"],
    caught: &[
      (AT_REST, &["received"]),
      (AT_REST, &["producer", "received"]),
      (AT_REST, &["received", "completed"]),
      ("hubDelivers", &["received"]),
      ("routeBugToAnother", &["call"]),
      ("partitionerChooses", &["call"]),
      ("partitionerDrops", &["call"]),
      ("partitionerNamesStranger", &["call"]),
      ("partitionerThrows", &["call"]),
    ],
  },
  Broken::new(
    "routeBugIgnoresStranger",
    &["partitionerNamesStranger"],
    &[(AT_REST, &["producer"]), (AT_REST, &["producer", "completed"])],
  ),
  Broken::new("deliverBugOvertakes", &["hubDelivers"], &[("deliverBugOvertakes", &["received"])]),
  Broken::new(
    "deliverBugKeepsIt",
    &["hubDelivers"],
    &[
      ("deliverBugKeepsIt", &["received"]),
      ("hubDelivers", &["received"]),
      (AT_REST, &["producer"]),
      ("partitionerChooses", &["call"]),
      ("partitionerDrops", &["call"]),
      ("partitionerNamesStranger", &["call"]),
      ("partitionerThrows", &["call"]),
    ],
  ),
  Broken::new("deliverBugUnasked", &["hubDelivers"], &[("deliverBugUnasked", &["received"])]),
  Broken::new(
    "deliverBugForgetsConsumer",
    &[],
    &[(AT_REST, &["received"]), (AT_REST, &["producer", "received"]), (AT_REST, &["received", "completed"])],
  ),
  Broken::new("askBugBeforeTheStart", &["hubAsks"], &[("askBugBeforeTheStart", &["producer"])]),
  Broken::new("askBugWhileFull", &["hubAsks"], &[("askBugWhileFull", &["producer"])]),
  Broken::new("askBugAfterTheLastLeft", &["hubAsks"], &[("askBugAfterTheLastLeft", &["producer"])]),
  Broken::new("askBugForgetsProducer", &[], &[(AT_REST, &["producer"])]),
  Broken::new(
    "attachBugForgetsNewcomer",
    &[],
    &[
      (AT_REST, &["call"]),
      (AT_REST, &["producer"]),
      ("hubAsks", &["producer"]),
      ("hubConcludes", &["completed"]),
      (AT_REST, &["completed"]),
      (AT_REST, &["failed"]),
      (AT_REST, &["stopped"]),
      ("partitionerChooses", &["call"]),
      ("partitionerDrops", &["call"]),
      ("partitionerNamesStranger", &["call"]),
      ("partitionerThrows", &["call"]),
    ],
  ),
  Broken::new(
    "attachBugPassesOver",
    &["hubAttaches"],
    &[
      (AT_REST, &["call"]),
      (AT_REST, &["producer"]),
      ("hubAsks", &["producer"]),
      ("hubConcludes", &["completed"]),
      ("partitionerChooses", &["call"]),
      ("partitionerDrops", &["call"]),
      ("partitionerNamesStranger", &["call"]),
      ("partitionerThrows", &["call"]),
    ],
  ),
  Broken::new(
    "removeBugCancelled",
    &["hubRemoves"],
    &[
      (AT_REST, &["call"]),
      (AT_REST, &["producer"]),
      ("hubAsks", &["producer"]),
      ("hubConcludes", &["completed"]),
      ("partitionerChooses", &["call"]),
      ("partitionerDrops", &["call"]),
      ("partitionerNamesStranger", &["call"]),
      ("partitionerThrows", &["call"]),
    ],
  ),
  Broken::new(
    "removeBugKeepsPlace",
    &[],
    &[
      (AT_REST, &["producer"]),
      (AT_REST, &["completed"]),
      ("hubAsks", &["producer"]),
      ("partitionerChooses", &["call"]),
      ("partitionerDrops", &["call"]),
      ("partitionerNamesStranger", &["call"]),
      ("partitionerThrows", &["call"]),
    ],
  ),
  Broken {
    action: "removeBugHandsOver",
    call: "{ nondet who = canRemove.oneOf() nondet other = s.attached.oneOf() removeBugHandsOver(who, other) }",
    really: &["hubRemoves"],
    caught: &[
      ("hubDelivers", &["received"]),
      ("partitionerChooses", &["call"]),
      ("partitionerDrops", &["call"]),
      ("partitionerNamesStranger", &["call"]),
      ("partitionerThrows", &["call"]),
    ],
  },
  Broken::new("completeBugEndsNewcomer", &["hubConcludes"], &[("completeBugEndsNewcomer", &["completed"])]),
  Broken::new(
    "completeBugDropsTheRest",
    &["hubConcludes"],
    &[(AT_REST, &["received"]), ("completeBugDropsTheRest", &["completed"])],
  ),
  Broken::new(
    "concludeBugForgetsConsumer",
    &[],
    &[(AT_REST, &["completed"]), (AT_REST, &["failed"]), (AT_REST, &["stopped"])],
  ),
  Broken {
    action: "concludeBugMixesUpTheEnds",
    call: "concludeBugMixesUpTheEnds(Completed)",
    really: &["hubConcludes"],
    caught: &[
      ("concludeBugMixesUpTheEnds", &["completed", "failed"]),
      ("concludeBugMixesUpTheEnds", &["completed", "stopped"]),
    ],
  },
  Broken {
    action: "concludeBugMixesUpTheEnds",
    call: "concludeBugMixesUpTheEnds(Failed)",
    really: &["hubConcludes"],
    caught: &[
      ("concludeBugMixesUpTheEnds", &["completed", "failed"]),
      ("concludeBugMixesUpTheEnds", &["failed", "stopped"]),
    ],
  },
  Broken {
    action: "concludeBugMixesUpTheEnds",
    call: "concludeBugMixesUpTheEnds(Stopped)",
    really: &["hubConcludes"],
    caught: &[
      ("concludeBugMixesUpTheEnds", &["completed", "stopped"]),
      ("concludeBugMixesUpTheEnds", &["failed", "stopped"]),
    ],
  },
  Broken::new("cancelBugForgetsProducer", &[], &[(AT_REST, &["producer"])]),
  Broken::new(
    "cancelBugWithTheLastConsumer",
    &["hubRemoves", "hubCancels"],
    &[("cancelBugWithTheLastConsumer", &["producer"])],
  ),
];

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_partition_hub_differs_from_each_broken_contract() {
  assert_each_is_caught(WALKS, &BROKEN, replay);
}
