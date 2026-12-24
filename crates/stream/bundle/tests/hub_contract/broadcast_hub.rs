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

//! Replays `broadcast_hub_contract.qnt` against a BroadcastHub.

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  hub::{BroadcastHub, BroadcastHubConsumer, HubPeerStatus, HubPoll},
};
use quint_connect::{runner::run_test, Config, Driver, Result, Step};

use super::{
  audience::{Audience, Hub, Reader, Seen},
  replay::{
    assert_each_is_caught, observed, Broken, Compared, Defect, Outcome, Picks, Replay, SharedLog, Stage, Walks, AT_REST,
  },
};

impl Reader for BroadcastHubConsumer<i64> {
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

impl Hub for BroadcastHub<i64> {
  type Reader = BroadcastHubConsumer<i64>;

  fn register(&mut self) -> Self::Reader {
    BroadcastHub::register(self)
  }

  fn process_registrations(&mut self) {
    BroadcastHub::process_registrations(self, |_, _| {});
  }

  fn offer(&mut self, element: i64) -> bool {
    BroadcastHub::offer(self, element).is_ok()
  }

  fn complete(&mut self) {
    BroadcastHub::complete(self);
  }

  fn fail(&mut self, error: StreamError) {
    BroadcastHub::fail(self, error);
  }

  fn stop(&mut self) {
    BroadcastHub::stop(self);
  }

  fn has_ended(&self) -> bool {
    self.is_closed()
  }
}

#[derive(Default)]
struct Broadcast(Option<Audience<BroadcastHub<i64>>>);

impl Broadcast {
  fn audience(&self) -> &Audience<BroadcastHub<i64>> {
    self.0.as_ref().expect("the walk has started")
  }

  fn audience_mut(&mut self) -> &mut Audience<BroadcastHub<i64>> {
    self.0.as_mut().expect("the walk has started")
  }
}

impl Stage for Broadcast {
  type Observation = Seen;

  const HUB_ACTIONS: &'static [&'static str] = &["hubAttaches", "hubRemoves", "hubAsks", "hubDelivers", "hubConcludes"];

  fn start(&mut self, picks: Picks<'_>) {
    let hub = BroadcastHub::new(picks.get("buffer"));
    self.0 = Some(Audience::new(hub, picks.get("startAfter"), picks));
  }

  fn settle(&mut self, expected: &Seen) {
    self.audience_mut().settle(expected);
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) {
    self.audience_mut().perform(action, picks);
  }

  fn observation(&self) -> Seen {
    self.audience().seen.clone()
  }
}

impl Driver for Replay<Broadcast> {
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
  spec: "broadcast_hub_contract",
  known: &[STARTS_ALONE, STAYS_OPEN, HEARS_AT_ONCE, STARTS_TOO_LATE, ENDS_WHILE_FULL],
  goes_into: None,
  stopped: 550,
  broken: None,
  count: 1_000,
  steps: 20,
};

fn replay(walks: Walks) -> Outcome<Seen> {
  let log = SharedLog::default();
  let replayed = run_test(Replay::new(Broadcast::default(), walks, &log), walks.config());
  Outcome::new(walks, replayed, &log)
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_broadcast_hub_keeps_the_contract() {
  replay(WALKS).assert_agreement(&[
    "init",
    "hubAttaches",
    "hubRemoves",
    "hubAsks",
    "hubDelivers",
    "hubConcludes",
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

/// The hub cannot be told how many consumers to wait for (#2558).
const STARTS_ALONE: Defect = Defect { met: "not(s.begun)", shown: &[(AT_REST, &["producer"])] };

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn known_defect_2558_a_broadcast_hub_asks_before_enough_consumers_are_attached() {
  replay(Walks { goes_into: Some(STARTS_ALONE), ..WALKS }).assert_divergence(STARTS_ALONE.shown);
}

/// The hub does not end when its producer has completed and nobody is attached (#2512).
const STAYS_OPEN: Defect =
  Defect { met: "(s.over == Completed and canConclude != Set())", shown: &[("hubConcludes", &["completed"])] };

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn known_defect_2512_a_broadcast_hub_stays_open_after_its_last_consumer() {
  replay(Walks { goes_into: Some(STAYS_OPEN), ..WALKS }).assert_divergence(STAYS_OPEN.shown);
}

/// The hub knows at once what a consumer has taken, so it asks earlier (#2556).
const HEARS_AT_ONCE: Defect = Defect {
  met: "(isFull(s) and s.attached != Set() and s.attached.forall(k => s.given - position(s, k) < s.buffer))",
  shown: &[(AT_REST, &["producer"])],
};

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn known_defect_2556_a_broadcast_hub_asks_before_it_hears_of_half_a_buffer() {
  replay(Walks { goes_into: Some(HEARS_AT_ONCE), ..WALKS }).assert_divergence(HEARS_AT_ONCE.shown);
}

/// A newcomer starts where the slowest consumer is. Pekko starts it at the last place that the hub has
/// heard of, so there it also gets what the slowest one has taken since (Hub.scala:655-657). The cause
/// is that of #2556.
const STARTS_TOO_LATE: Defect = Defect {
  met: "(pending != Set() and s.attached != Set() and s.attached.forall(k => position(s, k) > oldest(s)))",
  shown: &[(AT_REST, &["producer"]), ("hubDelivers", &["received"]), ("hubDelivers", &["received", "completed"])],
};

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn known_defect_2556_a_newcomer_to_a_broadcast_hub_misses_elements() {
  replay(Walks { goes_into: Some(STARTS_TOO_LATE), ..WALKS }).assert_divergence(STARTS_TOO_LATE.shown);
}

/// A consumer that has everything completes although the buffer is exactly full, as Pekko's document
/// says and its code does not (Hub.scala:478-479 and 620-621).
const ENDS_WHILE_FULL: Defect = Defect {
  met: "(s.producerEnd == Completed and isFull(s) and \
        s.attached.exists(k => not(isGone(s, k)) and waits(s, k) and position(s, k) == s.given))",
  shown: &[(AT_REST, &["completed"])],
};

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn known_defect_a_broadcast_hub_completes_a_consumer_while_the_buffer_is_full() {
  replay(Walks { goes_into: Some(ENDS_WHILE_FULL), ..WALKS }).assert_divergence(ENDS_WHILE_FULL.shown);
}

/// These broken versions are left out, because fraktor's hub does not differ from them:
/// - `askBugBeforeTheStart` is how the hub behaves (`STARTS_ALONE`).
/// - `completeBugKeepsWhatWaits` is behind `STAYS_OPEN`, and `completeBugWhileFull` is how the hub
///   behaves (`ENDS_WHILE_FULL`).
/// - `attachBugPassesOver` shows nothing: the hub removes a cancelled newcomer at once.
/// - `deliverBugUnasked` cannot happen: a consumer of fraktor's hub polls.
const BROKEN: [Broken; 15] = [
  Broken::new("deliverBugSkipsOne", &["hubDelivers"], &[("deliverBugSkipsOne", &["received"])]),
  Broken::new("deliverBugRepeats", &["hubDelivers"], &[("deliverBugRepeats", &["received"])]),
  Broken::new("deliverBugForgetsConsumer", &[], &[(AT_REST, &["received"]), (AT_REST, &["producer", "received"])]),
  Broken::new(
    "attachBugAtTheNewest",
    &["hubAttaches"],
    &[
      (AT_REST, &["received"]),
      ("hubDelivers", &["received"]),
      ("hubConcludes", &["received", "completed"]),
      ("producerGives", &["producer"]),
    ],
  ),
  Broken::new(
    "attachBugAtTheFirst",
    &["hubAttaches"],
    &[(AT_REST, &["producer"]), ("hubDelivers", &["received"]), ("hubDelivers", &["received", "completed"])],
  ),
  Broken::new(
    "attachBugForgetsNewcomer",
    &[],
    &[
      (AT_REST, &["producer"]),
      (AT_REST, &["received"]),
      (AT_REST, &["producer", "received"]),
      (AT_REST, &["completed"]),
      (AT_REST, &["failed"]),
      (AT_REST, &["stopped"]),
    ],
  ),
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
  Broken::new("askBugIgnoresTheSlowest", &["hubAsks"], &[("producerGives", &["producer"])]),
  Broken::new("askBugForgetsProducer", &[], &[(AT_REST, &["producer"]), (AT_REST, &["producer", "received"])]),
  Broken::new("leaveBugCancelsProducer", &["hubRemoves", "hubCancels"], &[("leaveBugCancelsProducer", &["producer"])]),
  Broken::new("leaveBugKeepsPlace", &[], &[(AT_REST, &["producer"]), ("hubDelivers", &["received"])]),
];

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_broadcast_hub_differs_from_each_broken_contract() {
  assert_each_is_caught(WALKS, &BROKEN, replay);
}
