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

//! The users of a hub with one producer and many consumers that all call the hub, as a PartitionHub has
//! them.

use std::collections::BTreeSet;

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  hub::{HubPeerStatus, HubPoll},
};
use serde::Deserialize;

use super::replay::{Observation, Picks};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
pub(crate) enum Signal {
  NotAsked,
  Asked,
  Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Delivery {
  who: usize,
  place: usize,
  element: i64,
}

/// A consumer as the partitioner of a PartitionHub sees it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Shown {
  pub(crate) id: usize,
  pub(crate) queue_size: usize,
}

/// The last call of the partitioner.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub(crate) struct Call {
  pub(crate) element: i64,
  pub(crate) consumers: BTreeSet<Shown>,
  pub(crate) ascending: bool,
}

impl Default for Call {
  fn default() -> Self {
    Self { element: -1, consumers: BTreeSet::new(), ascending: true }
  }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub(crate) struct Seen {
  pub(crate) producer: Signal,
  /// Only a PartitionHub calls anybody.
  #[serde(default)]
  pub(crate) call: Call,
  /// The partitioner is called although the spec is at rest. So the spec never shows this.
  #[serde(skip)]
  pub(crate) called_at_rest: bool,
  received: BTreeSet<Delivery>,
  completed: BTreeSet<usize>,
  failed: BTreeSet<usize>,
  stopped: BTreeSet<usize>,
}

impl Observation for Seen {
  fn differences(&self, other: &Self) -> Vec<&'static str> {
    let parts = [
      ("producer", self.producer != other.producer),
      ("call", self.call != other.call || self.called_at_rest != other.called_at_rest),
      ("received", self.received != other.received),
      ("completed", self.completed != other.completed),
      ("failed", self.failed != other.failed),
      ("stopped", self.stopped != other.stopped),
    ];
    parts.into_iter().filter(|(_, differs)| *differs).map(|(name, _)| name).collect()
  }
}

/// The handle of one consumer.
pub(crate) trait Reader {
  fn status(&self) -> HubPeerStatus;
  fn poll(&self) -> HubPoll<i64>;
  fn cancel(&self);
}

/// What an operator does with a hub.
pub(crate) trait Hub {
  type Reader: Reader;

  fn register(&mut self) -> Self::Reader;
  fn process_registrations(&mut self);
  /// Returns whether the hub has taken the element.
  fn offer(&mut self, element: i64) -> bool;
  fn complete(&mut self);
  fn fail(&mut self, error: StreamError);
  fn stop(&mut self);
  /// Whether the hub has ended, so that its operator cancels the producer.
  fn has_ended(&self) -> bool;
}

struct Consumer<R> {
  /// Dropped when the consumer fails.
  reader: Option<R>,
  /// How many elements it has asked for and not got, and how many it has got.
  wanted: usize,
  taken: usize,
  /// It has left, or it has seen its end.
  gone: bool,
}

pub(crate) struct Audience<H: Hub> {
  pub(crate) hub: H,
  consumers: Vec<Consumer<H::Reader>>,
  given: i64,
  producer_is_there: bool,
  hub_was_stopped: bool,
  pub(crate) seen: Seen,
}

impl<H: Hub> Audience<H> {
  /// `init` may pick a first consumer, which is attached and has asked for `more` elements.
  pub(crate) fn new(hub: H, start_after: usize, picks: Picks<'_>) -> Self {
    let seen = Seen {
      producer: Signal::NotAsked,
      call: Call::default(),
      called_at_rest: false,
      received: BTreeSet::new(),
      completed: BTreeSet::new(),
      failed: BTreeSet::new(),
      stopped: BTreeSet::new(),
    };
    let mut audience =
      Self { hub, consumers: Vec::new(), given: 0, producer_is_there: true, hub_was_stopped: false, seen };
    let Some(more) = picks.find::<i64>("more") else { return audience };
    if let Ok(more) = usize::try_from(more) {
      audience.join();
      audience.hub.process_registrations();
      audience.consumers[0].wanted = more;
    }
    if audience.consumers.len() >= start_after {
      audience.seen.producer = Signal::Asked;
    }
    audience
  }

  pub(crate) fn settle(&mut self, expected: &Seen) {
    if (0..self.consumers.len()).any(|who| self.waits_for_an_answer(who)) {
      self.hub.process_registrations();
    }
    for who in 0..self.consumers.len() {
      self.read(who);
      self.look_for_the_end(who);
      self.look_after_leaving(who);
    }
    self.look_at_hub();
    let is_asked = self.producer_is_there && self.seen.producer != Signal::Cancelled;
    if is_asked && expected.producer == Signal::NotAsked && self.hub.offer(self.given) {
      self.seen.producer = Signal::Asked;
    }
  }

  /// The operator of a hub that has ended cancels the producer.
  fn look_at_hub(&mut self) {
    if self.producer_is_there && self.hub.has_ended() {
      self.seen.producer = Signal::Cancelled;
    }
  }

  fn waits_for_an_answer(&self, who: usize) -> bool {
    !self.consumers[who].gone && matches!(self.reader(who).status(), HubPeerStatus::Pending)
  }

  pub(crate) fn perform(&mut self, action: &str, picks: Picks<'_>) {
    let who = || picks.get::<usize>("who");
    match action {
      | "hubAttaches" => self.hub.process_registrations(),
      // The consumer has done it, by `cancel` or by reading its end.
      | "hubRemoves" => {},
      // The next element shows whether this is true.
      | "hubAsks" => self.seen.producer = Signal::Asked,
      | "hubCancels" => self.look_at_hub(),
      | "hubDelivers" => self.read(who()),
      | "hubConcludes" => {
        self.read(who());
        self.look_for_the_end(who());
      },
      | "producerGives" => {
        // A hub that does not take the element has not asked for it.
        if self.hub.offer(self.given) {
          self.given += 1;
          self.seen.producer = Signal::NotAsked;
        }
      },
      | "producerCompletes" => {
        self.hub.complete();
        self.end_producer();
      },
      | "producerFails" => {
        self.hub.fail(StreamError::from_message("the replay lets the producer fail"));
        self.end_producer();
      },
      | "hubIsStopped" => {
        self.hub.stop();
        self.hub_was_stopped = true;
        self.end_producer();
      },
      | "consumerJoins" => self.join(),
      | "cancelledConsumerJoins" => {
        self.join();
        self.leave(self.consumers.len() - 1);
      },
      | "consumerAsks" => self.consumers[who()].wanted += picks.get::<usize>("more"),
      | "consumerCancels" => self.leave(who()),
      | "consumerFails" => {
        self.consumers[who()].gone = true;
        self.consumers[who()].reader = None;
      },
      | other => panic!("no user performs `{other}`"),
    }
  }

  fn join(&mut self) {
    let reader = self.hub.register();
    self.consumers.push(Consumer { reader: Some(reader), wanted: 0, taken: 0, gone: false });
  }

  fn leave(&mut self, who: usize) {
    self.consumers[who].gone = true;
    self.reader(who).cancel();
  }

  fn end_producer(&mut self) {
    self.producer_is_there = false;
    self.seen.producer = Signal::NotAsked;
  }

  /// The handle of a consumer. One that has failed has none any more.
  pub(crate) fn handle(&self, who: usize) -> Option<&H::Reader> {
    self.consumers[who].reader.as_ref()
  }

  fn reader(&self, who: usize) -> &H::Reader {
    self.handle(who).expect("only a consumer that has failed has no handle")
  }

  /// Reads once for a consumer that has asked for more.
  pub(crate) fn read(&mut self, who: usize) {
    if self.consumers[who].gone || self.consumers[who].wanted == 0 {
      return;
    }
    match self.reader(who).poll() {
      | HubPoll::Element(element) => {
        let consumer = &mut self.consumers[who];
        self.seen.received.insert(Delivery { who, place: consumer.taken, element });
        consumer.taken += 1;
        consumer.wanted -= 1;
      },
      | HubPoll::Empty => {},
      | HubPoll::Completed => self.end(who, false),
      | HubPoll::Failed(_) => self.end(who, true),
    }
  }

  /// A hub tells its consumers of its end also when they have not asked for anything.
  fn look_for_the_end(&mut self, who: usize) {
    if self.consumers[who].gone {
      return;
    }
    match self.reader(who).status() {
      | HubPeerStatus::Completed => self.end(who, false),
      | HubPeerStatus::Failed(_) => self.end(who, true),
      | HubPeerStatus::Pending | HubPeerStatus::Active | HubPeerStatus::Detached => {},
    }
  }

  /// A consumer that is gone gets nothing any more.
  fn look_after_leaving(&mut self, who: usize) {
    let Consumer { gone: true, reader: Some(reader), taken, .. } = &self.consumers[who] else { return };
    if let HubPoll::Element(element) = reader.poll() {
      self.seen.received.insert(Delivery { who, place: *taken, element });
    }
  }

  fn end(&mut self, who: usize, failed: bool) {
    self.consumers[who].gone = true;
    let ended = match (self.hub_was_stopped, failed) {
      | (true, _) => &mut self.seen.stopped,
      | (false, true) => &mut self.seen.failed,
      | (false, false) => &mut self.seen.completed,
    };
    ended.insert(who);
  }
}
