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
  panic,
  sync::mpsc::{self, Receiver, Sender},
  thread,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  hub::{HubPeerStatus, HubPoll, PartitionHub, PartitionHubConsumer, PartitionHubSource},
};
use quint_connect::{runner::run_test, Config, Driver, Result, Step};
use serde::Deserialize;

use super::{
  polled_audience::{Audience, Call, Hub, Reader, Seen, Shown},
  replay::{
    assert_each_is_caught, observed, Broken, Compared, Defect, Outcome, Picks, Replay, SharedLog, Stage, Walks, AT_REST,
  },
};
use crate::support::TestTime;

impl Reader for PartitionHubConsumer<i64> {
  fn status(&self) -> HubPeerStatus {
    self.status()
  }

  fn poll(&self) -> HubPoll<i64> {
    self.poll()
  }

  fn cancel(&self) {
    self.cancel();
  }
}

/// What the operator of the hub is told to do.
enum Order {
  ProcessRegistrations,
  Offer(i64),
  Complete,
  Fail(StreamError),
  Stop,
}

/// What the partitioner is asked.
struct Question {
  element: i64,
  ids: Vec<usize>,
}

enum Answer {
  Choose(usize),
  Drop,
  Panic,
}

enum Report {
  Asked(Question),
  Done { taken: bool, has_ended: bool },
}

/// The operator of a hub, on a thread of its own. The partitioner waits there until the walk says what
/// it answers.
struct Operator {
  orders: Sender<Order>,
  answers: Sender<Answer>,
  reports: Receiver<Report>,
  source: PartitionHubSource<i64>,
  /// The identifiers of the consumers in the order in which they joined.
  ids: Vec<usize>,
  /// The partitioner waits for the answer to this.
  question: Option<Question>,
  has_ended: bool,
}

impl Operator {
  fn new(start_after: usize, buffer: usize) -> Self {
    let (orders, received) = mpsc::channel();
    let (answers, answered) = mpsc::channel();
    let (report, reports) = mpsc::channel();
    let asks = report.clone();
    let hub = PartitionHub::new(start_after, buffer, move |ids: &[usize], element: &i64| {
      // Nobody listens or answers after the end of a walk.
      asks.send(Report::Asked(Question { element: *element, ids: ids.to_vec() })).ok();
      match answered.recv() {
        | Ok(Answer::Choose(id)) => Some(id),
        | Ok(Answer::Panic) => panic::resume_unwind(Box::new("the replay lets the partitioner panic")),
        | Ok(Answer::Drop) | Err(_) => None,
      }
    });
    let source = hub.source();
    thread::spawn(move || operate(hub, &received, &report));
    Self { orders, answers, reports, source, ids: Vec::new(), question: None, has_ended: false }
  }

  /// The identifier of the consumer `who`, or one that no consumer has.
  fn id_of(&self, who: usize) -> usize {
    self.ids.get(who).copied().unwrap_or(usize::MAX)
  }

  /// Returns whether the hub has taken the element, if the order was to offer one. The operator hears
  /// nothing while its partitioner waits for an answer.
  fn tell(&mut self, order: Order) -> bool {
    if self.question.is_some() {
      return false;
    }
    self.orders.send(order).expect("the operator runs until the hub is stopped");
    self.wait()
  }

  fn answer(&mut self, answer: Answer) {
    self.answers.send(answer).expect("the partitioner waits for its answer");
    self.wait();
  }

  /// Waits until the hub has done what it was told, or asks its partitioner.
  fn wait(&mut self) -> bool {
    let limit = TestTime::dilated(Duration::from_secs(20));
    match self.reports.recv_timeout(limit).expect("the operator reports") {
      | Report::Asked(question) => {
        self.question = Some(question);
        true
      },
      | Report::Done { taken, has_ended } => {
        self.has_ended = has_ended;
        taken
      },
    }
  }
}

fn operate(mut hub: PartitionHub<i64>, orders: &Receiver<Order>, reports: &Sender<Report>) {
  for order in orders {
    let mut taken = true;
    match order {
      | Order::ProcessRegistrations => hub.process_registrations(),
      | Order::Offer(element) => taken = hub.offer(element).is_ok(),
      | Order::Complete => hub.complete(),
      | Order::Fail(error) => hub.fail(error),
      | Order::Stop => {
        drop(hub);
        reports.send(Report::Done { taken, has_ended: true }).ok();
        return;
      },
    }
    reports.send(Report::Done { taken, has_ended: hub.is_stopped() }).ok();
  }
}

impl Hub for Operator {
  type Reader = PartitionHubConsumer<i64>;

  fn register(&mut self) -> Self::Reader {
    let consumer = self.source.register();
    self.ids.push(consumer.id());
    consumer
  }

  fn process_registrations(&mut self) {
    self.tell(Order::ProcessRegistrations);
  }

  fn offer(&mut self, element: i64) -> bool {
    self.tell(Order::Offer(element))
  }

  fn complete(&mut self) {
    self.tell(Order::Complete);
  }

  fn fail(&mut self, error: StreamError) {
    self.tell(Order::Fail(error));
  }

  fn stop(&mut self) {
    self.tell(Order::Stop);
  }

  fn has_ended(&self) -> bool {
    self.has_ended
  }
}

/// An element and the consumer that gets it.
#[derive(Deserialize)]
struct Choice {
  who: usize,
}

#[derive(Default)]
struct Partition(Option<Audience<Operator>>);

impl Partition {
  fn audience(&self) -> &Audience<Operator> {
    self.0.as_ref().expect("the walk has started")
  }

  fn audience_mut(&mut self) -> &mut Audience<Operator> {
    self.0.as_mut().expect("the walk has started")
  }

  /// Notes what the partitioner is asked. Returns whether it is asked anything.
  ///
  /// fraktor does not show it the queue sizes (#2557), so they are read from the consumers while it
  /// waits.
  fn see_question(&mut self) -> bool {
    let audience = self.audience_mut();
    let Some(Question { element, ids }) = audience.hub.question.take() else { return false };
    let shown = ids.iter().filter_map(|id| {
      let who = audience.hub.ids.iter().position(|known| known == id)?;
      Some(Shown { id: who, queue_size: audience.handle(who).map_or(0, PartitionHubConsumer::queued) })
    });
    let call = Call { element, consumers: shown.collect(), ascending: ids.windows(2).all(|pair| pair[0] < pair[1]) };
    audience.seen.call = call;
    true
  }

  fn answer(&mut self, answer: Answer) {
    if self.see_question() {
      self.audience_mut().hub.answer(answer);
    }
  }
}

impl Stage for Partition {
  type Observation = Seen;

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
    let start_after = picks.get("startAfter");
    let hub = Operator::new(start_after, picks.get("buffer"));
    self.0 = Some(Audience::new(hub, start_after, picks));
  }

  fn settle(&mut self, expected: &Seen) {
    let mut is_called = self.see_question();
    if !is_called {
      self.audience_mut().settle(expected);
      // A hub that takes an element without having asked for it differs already.
      is_called = self.audience().seen.producer == expected.producer && self.see_question();
    }
    self.audience_mut().seen.called_at_rest = is_called;
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) {
    let id = || self.audience().hub.id_of(picks.get("who"));
    match action {
      | "partitionerChooses" | "partitionerNamesStranger" => self.answer(Answer::Choose(id())),
      | "partitionerDrops" => self.answer(Answer::Drop),
      | "partitionerThrows" => self.answer(Answer::Panic),
      | "hubDelivers" => self.audience_mut().read(picks.get::<Choice>("w").who),
      | other => self.audience_mut().perform(other, picks),
    }
  }

  fn observation(&self) -> Seen {
    self.audience().seen.clone()
  }
}

impl Driver for Replay<Partition> {
  type State = Compared<Seen>;

  fn config() -> Config {
    observed()
  }

  fn step(&mut self, step: &Step) -> Result {
    self.play(step);
    Ok(())
  }
}

const WALKS: Walks = Walks {
  spec: "partition_hub_contract",
  known: &[COMPLETES_NEWCOMERS, FORGETS_THE_CANCELLED, ASKS_AT_ONCE, ASKS_WITHOUT_CONSUMERS],
  goes_into: None,
  stopped: 200,
  broken: None,
  count: 1_000,
  steps: 20,
};

fn replay(walks: Walks) -> Outcome<Seen> {
  let log = SharedLog::default();
  let replayed = walks.runs().try_for_each(|run| run_test(Replay::new(Partition::default(), walks, &log), run));
  Outcome::new(walks, replayed, &log)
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

/// The hub completes a consumer that joins while others still take the rest (#2474).
const COMPLETES_NEWCOMERS: Defect =
  Defect { met: "(canAttach and s.producerEnd == Completed)", shown: &[(AT_REST, &["completed"])] };

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn known_defect_2474_a_partition_hub_completes_a_consumer_that_joins_during_the_drain() {
  replay(Walks { goes_into: Some(COMPLETES_NEWCOMERS), ..WALKS }).assert_divergence(COMPLETES_NEWCOMERS.shown);
}

/// The hub never attaches a consumer that is cancelled before its answer. Pekko does so with the next
/// newcomer, and the partitioner can choose it from then on (Hub.scala:1403-1409 and 1552-1555). What
/// it chose for that consumer keeps its place in the buffer, so Pekko also asks later.
const FORGETS_THE_CANCELLED: Defect = Defect {
  met: "(canAttach and pending.exists(k => k.in(s.left)))",
  shown: &[
    (AT_REST, &["producer"]),
    ("partitionerChooses", &["call"]),
    ("partitionerDrops", &["call"]),
    ("partitionerNamesStranger", &["call"]),
    ("partitionerThrows", &["call"]),
  ],
};

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn known_defect_a_partition_hub_forgets_a_consumer_that_is_cancelled_before_its_answer() {
  replay(Walks { goes_into: Some(FORGETS_THE_CANCELLED), ..WALKS }).assert_divergence(FORGETS_THE_CANCELLED.shown);
}

/// The hub asks as soon as one place is free, and not only at half the buffer (#2556).
const ASKS_AT_ONCE: Defect = Defect {
  met: "(quiet and s.over == Open and s.producerEnd == Open and s.begun and s.attached != Set() and \
        s.observed.producer == NotAsked and hasRoom(s))",
  shown: &[(AT_REST, &["producer"])],
};

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn known_defect_2556_a_partition_hub_asks_before_half_the_buffer_is_taken() {
  replay(Walks { goes_into: Some(ASKS_AT_ONCE), ..WALKS }).assert_divergence(ASKS_AT_ONCE.shown);
}

/// The hub asks at once when the last consumer has left a full buffer. Pekko waits for the next one
/// (Hub.scala:1422-1429).
const ASKS_WITHOUT_CONSUMERS: Defect = Defect {
  met: "(quiet and s.over == Open and s.producerEnd == Open and s.begun and s.attached == Set() and \
        s.observed.producer == NotAsked and hasRoom(s))",
  shown: &[(AT_REST, &["producer"])],
};

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn known_defect_a_partition_hub_asks_after_its_last_consumer_left_a_full_buffer() {
  replay(Walks { goes_into: Some(ASKS_WITHOUT_CONSUMERS), ..WALKS }).assert_divergence(ASKS_WITHOUT_CONSUMERS.shown);
}

/// These broken versions are left out, because fraktor's hub does not differ from them:
/// - `completeBugEndsNewcomer` is how the hub behaves (`COMPLETES_NEWCOMERS`).
/// - `attachBugPassesOver`, `callBugHidesTheCancelled` and `removeBugCancelled` are how the hub behaves,
///   or are behind it (`FORGETS_THE_CANCELLED`).
/// - `askBugAfterTheLastLeft` is how the hub behaves (`ASKS_WITHOUT_CONSUMERS`).
/// - `completeBugKeepsWhatWaits` attaches a newcomer that is completed at once. No user sees more.
/// - `callBugShowsNoSizes`: the replay reads the queue sizes itself, because the hub does not show them
///   (#2557).
/// - `deliverBugUnasked` cannot happen: a consumer of fraktor's hub polls.
const BROKEN: [Broken; 22] = [
  Broken::new("callBugTooEarly", &["partitionerDrops"], &[("callBugTooEarly", &["call"])]),
  Broken::new("callBugForgetsElement", &[], &[(AT_REST, &["call"])]),
  Broken::new("callBugSkipsOne", &["partitionerDrops"], &[("callBugSkipsOne", &["call"])]),
  Broken::new("callBugReversesTheOrder", &["partitionerDrops"], &[("callBugReversesTheOrder", &["call"])]),
  Broken {
    action: "routeBugToAnother",
    call: "{ nondet who = s.attached.oneOf() nondet other = s.attached.oneOf() routeBugToAnother(who, other) }",
    really: &["partitionerChooses"],
    caught: &[
      (AT_REST, &["received"]),
      (AT_REST, &["producer", "received"]),
      ("hubDelivers", &["received"]),
      ("hubDelivers", &["received", "completed"]),
      ("routeBugToAnother", &["call"]),
      ("partitionerChooses", &["call"]),
      ("partitionerDrops", &["call"]),
      ("partitionerNamesStranger", &["call"]),
      ("partitionerThrows", &["call"]),
    ],
  },
  Broken::new("routeBugIgnoresStranger", &["partitionerNamesStranger"], &[(AT_REST, &["producer", "completed"])]),
  Broken::new("deliverBugOvertakes", &["hubDelivers"], &[("deliverBugOvertakes", &["received"])]),
  Broken::new(
    "deliverBugKeepsIt",
    &["hubDelivers"],
    &[
      ("deliverBugKeepsIt", &["received"]),
      ("hubDelivers", &["received"]),
      ("hubDelivers", &["received", "completed"]),
      ("partitionerChooses", &["call"]),
      ("partitionerDrops", &["call"]),
      ("partitionerNamesStranger", &["call"]),
      ("partitionerThrows", &["call"]),
    ],
  ),
  Broken::new("deliverBugForgetsConsumer", &[], &[(AT_REST, &["received"]), (AT_REST, &["producer", "received"])]),
  Broken::new("askBugBeforeTheStart", &["hubAsks"], &[("producerGives", &["producer"])]),
  Broken::new("askBugWhileFull", &["hubAsks"], &[("producerGives", &["producer"])]),
  Broken::new("askBugForgetsProducer", &[], &[(AT_REST, &["producer"])]),
  Broken::new(
    "attachBugForgetsNewcomer",
    &[],
    &[
      (AT_REST, &["call"]),
      (AT_REST, &["producer"]),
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
    "removeBugKeepsPlace",
    &[],
    &[
      (AT_REST, &["producer"]),
      ("producerGives", &["producer"]),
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
      ("hubDelivers", &["received", "completed"]),
      ("partitionerChooses", &["call"]),
      ("partitionerDrops", &["call"]),
      ("partitionerNamesStranger", &["call"]),
      ("partitionerThrows", &["call"]),
    ],
  },
  Broken::new("completeBugDropsTheRest", &["hubConcludes"], &[("completeBugDropsTheRest", &["received", "completed"])]),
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
