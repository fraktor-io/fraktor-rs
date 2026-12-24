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

//! Replays `merge_hub_contract.qnt` against a MergeHub.

use std::collections::{BTreeMap, BTreeSet};

use fraktor_stream_kernel::kernel::hub::{HubPeerStatus, HubPoll, MergeHub, MergeHubProducer};
use quint_connect::{runner::run_test, Config, Driver, Result, Step};
use serde::Deserialize;

use super::replay::{
  assert_each_is_caught, observed, Broken, Compared, Defect, Observation, Outcome, Picks, Replay, SharedLog, Stage,
  Walks, AT_REST,
};

/// The `nth` element of the producer `from`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Element {
  from: String,
  nth: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum End {
  #[default]
  Open,
  Completed,
  Failed,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
struct Seen {
  /// Producers that are asked for their next element, and those that the hub has cancelled.
  asking: BTreeSet<String>,
  cancelled: BTreeSet<String>,
  received: Vec<Element>,
  end: End,
}

impl Observation for Seen {
  fn differences(&self, other: &Self) -> Vec<&'static str> {
    let parts = [
      ("asking", self.asking != other.asking),
      ("cancelled", self.cancelled != other.cancelled),
      ("received", self.received != other.received),
      ("end", self.end != other.end),
    ];
    parts.into_iter().filter(|(_, differs)| *differs).map(|(name, _)| name).collect()
  }
}

struct Producer {
  /// Dropped when the producer fails.
  handle: Option<MergeHubProducer<Element>>,
  given: i64,
  finished: bool,
}

struct Merge {
  /// Dropped when somebody stops the hub.
  hub: Option<MergeHub<Element>>,
  takes_producers_on: bool,
  producers: BTreeMap<String, Producer>,
  wanted: usize,
  consumer_is_there: bool,
  seen: Seen,
}

impl Merge {
  fn new(per_producer: usize, total: usize, takes_producers_on: bool) -> Self {
    Self {
      hub: Some(MergeHub::new(per_producer, total)),
      takes_producers_on,
      producers: BTreeMap::new(),
      wanted: 0,
      consumer_is_there: true,
      seen: Seen::default(),
    }
  }

  fn join(&mut self, name: String) {
    // Without the hub there is nothing left to join.
    let handle = self.hub.as_ref().map(MergeHub::producer);
    self.producers.insert(name, Producer { handle, given: 0, finished: false });
  }

  /// Lets the operator of the hub look for new producers, and this one for the answer.
  fn decide(&mut self, name: &str) {
    self.process_registrations();
    self.look_at_hub(name);
    if self.status_of(name).is_some_and(|status| matches!(status, HubPeerStatus::Active)) {
      self.seen.asking.insert(name.to_owned());
    }
  }

  fn process_registrations(&self) {
    while self.takes_producers_on && self.hub.as_ref().is_some_and(MergeHub::process_registration) {}
  }

  fn status_of(&self, name: &str) -> Option<HubPeerStatus> {
    self.producers[name].handle.as_ref().map(MergeHubProducer::status)
  }

  /// A producer that has not finished sees whether the hub has cancelled it.
  fn look_at_hub(&mut self, name: &str) {
    if self.producers[name].finished {
      return;
    }
    if self.status_of(name).is_none_or(|status| matches!(status, HubPeerStatus::Completed | HubPeerStatus::Failed(_))) {
      self.seen.asking.remove(name);
      self.seen.cancelled.insert(name.to_owned());
    }
  }

  /// Returns whether the hub has taken the next element of this producer.
  fn push(&mut self, name: &str) -> bool {
    let producer = self.producers.get_mut(name).expect("the producer has joined");
    let element = Element { from: name.to_owned(), nth: producer.given };
    let taken = producer.handle.as_ref().is_some_and(|handle| handle.push(element).is_ok());
    producer.given += i64::from(taken);
    taken
  }

  fn pull(&mut self) {
    let Some(hub) = &self.hub else { return };
    if !self.consumer_is_there || self.wanted == 0 {
      return;
    }
    match hub.pull() {
      | HubPoll::Element(element) => {
        self.wanted -= 1;
        self.seen.received.push(element);
      },
      | HubPoll::Empty => {},
      | HubPoll::Completed => self.end(End::Completed),
      | HubPoll::Failed(_) => self.end(End::Failed),
    }
  }

  /// A consumer that is gone gets nothing any more.
  fn look_after_leaving(&mut self) {
    let Some(hub) = self.hub.as_ref().filter(|_| !self.consumer_is_there) else { return };
    if let HubPoll::Element(element) = hub.pull() {
      self.seen.received.push(element);
    }
  }

  fn look_for_the_end(&mut self) {
    if self.consumer_is_there && self.hub.as_ref().is_some_and(MergeHub::is_stopped) {
      self.end(End::Completed);
    }
  }

  fn end(&mut self, end: End) {
    self.consumer_is_there = false;
    self.seen.end = end;
  }

  fn finish(&mut self, name: &str) -> &mut Producer {
    self.seen.asking.remove(name);
    let producer = self.producers.get_mut(name).expect("the producer has joined");
    producer.finished = true;
    producer
  }
}

struct MergeStage {
  /// Whether somebody calls `process_registration`.
  takes_producers_on: bool,
  merge: Option<Merge>,
}

impl MergeStage {
  fn merge(&mut self) -> &mut Merge {
    self.merge.as_mut().expect("the walk has started")
  }
}

impl Stage for MergeStage {
  type Observation = Seen;

  const HUB_ACTIONS: &'static [&'static str] =
    &["hubTakesOn", "hubRefuses", "hubAsks", "hubDelivers", "drainBegins", "hubCompletes", "hubCloses", "hubCancels"];

  fn start(&mut self, picks: Picks<'_>) {
    let mut merge = Merge::new(picks.get("perProducer"), picks.get("total"), self.takes_producers_on);
    for name in picks.find::<BTreeSet<String>>("here").unwrap_or_default() {
      merge.join(name.clone());
      merge.decide(&name);
    }
    merge.wanted = picks.find("more").unwrap_or_default();
    self.merge = Some(merge);
  }

  fn settle(&mut self, expected: &Seen) {
    let merge = self.merge();
    merge.process_registrations();
    merge.pull();
    merge.look_for_the_end();
    merge.look_after_leaving();
    let names: Vec<String> = merge.producers.keys().cloned().collect();
    for name in names {
      merge.look_at_hub(&name);
      let is_there = !merge.producers[&name].finished && !merge.seen.cancelled.contains(&name);
      if is_there && !expected.asking.contains(&name) && merge.push(&name) {
        merge.seen.asking.insert(name);
      }
    }
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) {
    let merge = self.merge();
    let name = || picks.get::<String>("p");
    match action {
      | "hubTakesOn" | "hubRefuses" => merge.decide(&name()),
      // The next element shows whether this is true.
      | "hubAsks" => {
        merge.seen.asking.insert(name());
      },
      | "hubDelivers" => merge.pull(),
      // The call has done it, or the consumer by leaving.
      | "drainBegins" | "hubCloses" => {},
      | "hubCompletes" => {
        merge.pull();
        merge.look_for_the_end();
      },
      | "hubCancels" => merge.look_at_hub(&name()),
      | "producerJoins" => merge.join(name()),
      | "producerGives" => {
        // A hub that does not take the element has not asked for it.
        if merge.push(&name()) {
          merge.seen.asking.remove(&name());
        }
      },
      | "producerCompletes" => {
        if let Some(handle) = &merge.finish(&name()).handle {
          handle.finish();
        }
      },
      | "producerFails" => merge.finish(&name()).handle = None,
      | "consumerAsks" => merge.wanted += picks.get::<usize>("more"),
      | "consumerCancels" | "consumerFails" => {
        merge.consumer_is_there = false;
        merge.hub.as_ref().expect("nobody has stopped the hub").cancel();
      },
      | "hubIsStopped" => {
        merge.consumer_is_there = false;
        merge.hub = None;
      },
      | "drainIsCalled" => {
        if let Some(hub) = &merge.hub {
          hub.drain_and_complete();
        }
      },
      | other => panic!("no user performs `{other}`"),
    }
  }

  fn observation(&self) -> Seen {
    self.merge.as_ref().expect("the walk has started").seen.clone()
  }
}

impl Driver for Replay<MergeStage> {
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
  spec: "merge_hub_contract",
  known: &[WAITS_FOR_A_PULL],
  goes_into: None,
  stopped: 50,
  broken: None,
  count: 1_000,
  steps: 20,
};

fn replay_on(stage: fn() -> MergeStage, walks: Walks) -> Outcome<Seen> {
  let log = SharedLog::default();
  let replayed = walks.runs().try_for_each(|run| run_test(Replay::new(stage(), walks, &log), run));
  Outcome::new(walks, replayed, &log)
}

fn replay(walks: Walks) -> Outcome<Seen> {
  replay_on(|| MergeStage { takes_producers_on: true, merge: None }, walks)
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_merge_hub_keeps_the_contract() {
  replay(WALKS).assert_agreement(&[
    "init",
    "hubTakesOn",
    "hubRefuses",
    "hubAsks",
    "hubDelivers",
    "drainBegins",
    "hubCompletes",
    "hubCloses",
    "hubCancels",
    "producerJoins",
    "producerGives",
    "producerCompletes",
    "producerFails",
    "consumerAsks",
    "consumerCancels",
    "consumerFails",
    "hubIsStopped",
    "drainIsCalled",
    "nobodyActs",
  ]);
}

/// The hub takes no producer on until somebody calls `process_registration` (#2545). Pekko has no such
/// call, so here nobody makes it.
#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn known_defect_2545_a_merge_hub_does_not_take_producers_on_by_itself() {
  replay_on(|| MergeStage { takes_producers_on: false, merge: None }, WALKS)
    .assert_divergence(&[("init", &["asking"]), ("hubTakesOn", &["asking"])]);
}

/// The drain ends a hub that nobody ever used only when the consumer pulls. Pekko ends it at once
/// (Hub.scala:245-261).
const WAITS_FOR_A_PULL: Defect =
  Defect { met: "(s.draining and s.takenOn == Set() and not(consumerWaits(s)))", shown: &[("hubCompletes", &["end"])] };

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn known_defect_a_merge_hub_that_nobody_used_ends_only_with_a_pull() {
  replay(Walks { goes_into: Some(WAITS_FOR_A_PULL), ..WALKS }).assert_divergence(WAITS_FOR_A_PULL.shown);
}

/// `deliverBugUnasked` is left out: the consumer of fraktor's hub pulls, so nothing comes unasked.
const BROKEN: [Broken; 22] = [
  Broken::new("deliverBugNewestFirst", &["hubDelivers"], &[("deliverBugNewestFirst", &["received"])]),
  Broken::new(
    "deliverBugTwice",
    &["hubDelivers"],
    &[
      ("deliverBugTwice", &["received"]),
      ("deliverBugTwice", &["received", "end"]),
      ("hubDelivers", &["received"]),
      ("hubDelivers", &["received", "end"]),
    ],
  ),
  Broken::new("askBugWithoutRoom", &["hubAsks"], &[("producerGives", &["asking"])]),
  Broken::new("askBugForgetsProducer", &[], &[(AT_REST, &["asking"]), (AT_REST, &["cancelled"]), (AT_REST, &["end"])]),
  Broken::new(
    "failBugDropsWhatWaits",
    &["producerFails"],
    &[(AT_REST, &["received"]), ("hubDelivers", &["received"]), ("hubCompletes", &["received", "end"])],
  ),
  Broken::new("failBugIsNotNoticed", &["producerFails"], &[(AT_REST, &["end"])]),
  Broken::new(
    "failBugReachesConsumer",
    &["producerFails", "hubCompletes"],
    &[("failBugReachesConsumer", &["end"]), ("failBugReachesConsumer", &["received", "end"])],
  ),
  Broken::new(
    "joinBugRefusedWithoutReason",
    &["hubRefuses"],
    &[("joinBugRefusedWithoutReason", &["asking", "cancelled"])],
  ),
  Broken::new("joinBugTakenOnTooLate", &["hubTakesOn"], &[("joinBugTakenOnTooLate", &["asking", "cancelled"])]),
  Broken::new("joinBugIgnoresTotal", &["hubTakesOn"], &[("joinBugIgnoresTotal", &["asking", "cancelled"])]),
  Broken::new("joinBugIsNotNoticed", &[], &[(AT_REST, &["asking"]), (AT_REST, &["cancelled"])]),
  Broken::new(
    "totalBugCancelsConnected",
    &["hubCancels"],
    &[("totalBugCancelsConnected", &["cancelled"]), ("totalBugCancelsConnected", &["asking", "cancelled"])],
  ),
  Broken::new("completeBugWithoutDrain", &["hubCompletes"], &[("completeBugWithoutDrain", &["end"])]),
  Broken::new("drainBugIsNotNoticed", &[], &[("hubTakesOn", &["asking", "cancelled"]), (AT_REST, &["end"])]),
  Broken::new("drainBugIgnoresConnected", &["hubCompletes"], &[("drainBugIgnoresConnected", &["end"])]),
  Broken::new(
    "drainBugDropsWhatWaits",
    &["hubCompletes"],
    &[("drainBugDropsWhatWaits", &["end"]), ("drainBugDropsWhatWaits", &["received", "end"])],
  ),
  Broken::new("drainBugCompletesUnasked", &["hubCompletes"], &[("drainBugCompletesUnasked", &["end"])]),
  Broken::new("drainBugOverlooksNewcomer", &["hubCompletes"], &[("drainBugOverlooksNewcomer", &["received", "end"])]),
  Broken::new("completeBugIsNotTold", &[], &[(AT_REST, &["end"])]),
  Broken::new(
    "closeBugWithoutReason",
    &[],
    &[
      ("hubCompletes", &["end"]),
      ("hubCompletes", &["received", "end"]),
      ("hubCancels", &["cancelled"]),
      ("hubCancels", &["asking", "cancelled"]),
      ("hubRefuses", &["asking", "cancelled"]),
    ],
  ),
  Broken::new(
    "closeBugIsNotNoticed",
    &[],
    &[(AT_REST, &["cancelled"]), (AT_REST, &["asking", "cancelled"]), ("hubTakesOn", &["asking", "cancelled"])],
  ),
  Broken::new("endBugForgetsProducer", &[], &[(AT_REST, &["cancelled"]), (AT_REST, &["asking", "cancelled"])]),
];

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_merge_hub_differs_from_each_broken_contract() {
  assert_each_is_caught(WALKS, &BROKEN, replay);
}
