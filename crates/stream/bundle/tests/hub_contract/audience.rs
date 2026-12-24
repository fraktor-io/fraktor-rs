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

//! The users of a hub with one producer and many consumers, as a BroadcastHub has them.
//!
//! The hub and each consumer run on an interpreter of their own. After an action of a user, every
//! message between them is handled. Then a step of the hub in the spec shows one thing that the hub
//! has really done, and at rest everything is shown that is left.

use std::collections::BTreeSet;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{SinkStage, SourceStage},
  stage::{CreateContext, MaterializationEnv, StageContext, StageLogic},
};
use serde::Deserialize;

use super::{
  island::{Island, Peer, IN, OUT},
  replay::{Observation, Picks},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Signal {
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
  pub(crate) id: u64,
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
  producer: Signal,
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

/// `CancelsAtTheStart` is `Sink.cancelled`.
#[derive(PartialEq, Eq)]
enum Downstream {
  Stays,
  CancelsAtTheStart,
}

struct Consumer {
  island: Island,
  /// How many elements the observation shows, and whether it shows the end.
  shown: usize,
  shows_end: bool,
}

/// The island on which a hub runs with its producer.
pub(crate) trait HubIsland {
  /// What the producer has seen.
  fn producer(&self) -> &Peer;
  fn act(&mut self, action: impl FnOnce(&mut StageContext<'_>) + Send + 'static);
  /// Handles the messages that wait, and returns how many there were.
  fn handle_messages(&mut self) -> usize;
  fn stop(&mut self);
}

impl HubIsland for Island {
  fn producer(&self) -> &Peer {
    &self.peer
  }

  fn act(&mut self, action: impl FnOnce(&mut StageContext<'_>) + Send + 'static) {
    self.act(action);
  }

  fn handle_messages(&mut self) -> usize {
    self.handle_messages()
  }

  fn stop(&mut self) {
    self.stop();
  }
}

/// Runs a hub behind a producer, and returns its source.
pub(crate) fn run_hub<S>(hub: &impl SinkStage<Mat = S>) -> (Island, S) {
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
  let (logic, source) =
    hub.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a hub");
  let peer = Peer::default();
  let mut producer = StageLogic::new(vec![], vec![0]);
  producer.set_out_handler(0, Box::new(peer.clone()));
  (Island::start(vec![producer, logic], 0, peer), source)
}

/// A hub on the island `H`, whose materialized value is the source `S`, with its producer and its
/// consumers.
pub(crate) struct Audience<H, S> {
  pub(crate) hub: H,
  source: S,
  consumers: Vec<Consumer>,
  given: i64,
  hub_was_stopped: bool,
  pub(crate) seen: Seen,
}

impl<H: HubIsland, S: SourceStage> Audience<H, S> {
  /// `init` may pick a first consumer, which is attached and has asked for `more` elements.
  pub(crate) fn new(hub: H, source: S, picks: Picks<'_>) -> Self {
    let seen = Seen {
      producer: Signal::NotAsked,
      call: Call::default(),
      called_at_rest: false,
      received: BTreeSet::new(),
      completed: BTreeSet::new(),
      failed: BTreeSet::new(),
      stopped: BTreeSet::new(),
    };
    let mut audience = Self { hub, source, consumers: Vec::new(), given: 0, hub_was_stopped: false, seen };
    if let Ok(more) = usize::try_from(picks.get::<i64>("more")) {
      audience.join(Downstream::Stays);
      audience.run();
      audience.ask(0, more);
      audience.run();
    }
    audience.show_producer();
    audience
  }

  /// Handles messages until none is left.
  pub(crate) fn run(&mut self) {
    loop {
      let handled: usize = self.consumers.iter_mut().map(|consumer| consumer.island.handle_messages()).sum();
      if handled + self.hub.handle_messages() == 0 {
        return;
      }
    }
  }

  pub(crate) fn settle(&mut self) {
    for who in 0..self.consumers.len() {
      while self.show_element(who) {}
      self.show_end(who);
    }
    self.show_producer();
  }

  pub(crate) fn perform(&mut self, action: &str, picks: Picks<'_>) {
    let who = || picks.get::<usize>("who");
    match action {
      // Nobody sees these.
      | "hubAttaches" | "hubRemoves" => {},
      | "hubAsks" | "hubCancels" => self.show_producer(),
      | "hubDelivers" => {
        self.show_element(who());
      },
      | "hubConcludes" => self.show_end(who()),
      | "producerGives" => self.give(),
      | "producerCompletes" => self.end_producer(|cx| cx.complete(OUT)),
      | "producerFails" => {
        self.end_producer(|cx| cx.fail(OUT, StreamError::from_message("the replay lets the producer fail")));
      },
      | "hubIsStopped" => {
        self.hub.stop();
        self.hub_was_stopped = true;
        self.forget_demand();
      },
      | "consumerJoins" => self.join(Downstream::Stays),
      // The hub hears of it only after the consumer has left.
      | "cancelledConsumerJoins" => self.join(Downstream::CancelsAtTheStart),
      | "consumerAsks" => self.ask(who(), picks.get("more")),
      | "consumerCancels" => self.consumers[who()].island.act(|cx| cx.cancel(IN, None)),
      | "consumerFails" => self.consumers[who()].island.stop(),
      | other => panic!("no user performs `{other}`"),
    }
    self.run();
  }

  fn join(&mut self, user: Downstream) {
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let (logic, _) =
      self.source.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a consumer");
    let peer = Peer::default();
    let mut downstream = StageLogic::new(vec![0], vec![]);
    downstream.set_in_handler(0, Box::new(peer.clone()));
    if user == Downstream::CancelsAtTheStart {
      downstream.set_pre_start(|cx| {
        cx.cancel(IN, None);
        Ok(())
      });
    }
    let island = Island::start(vec![logic, downstream], 1, peer);
    self.consumers.push(Consumer { island, shown: 0, shows_end: false });
  }

  fn ask(&mut self, who: usize, more: usize) {
    let island = &mut self.consumers[who].island;
    island.peer.events().wanted += more;
    if more > 0 {
      island.act(|cx| {
        if !cx.has_been_pulled(IN) {
          cx.pull(IN).expect("an open stream");
        }
      });
    }
  }

  /// A producer gives nothing that it has not been asked for.
  fn give(&mut self) {
    if self.hub.producer().events().asked {
      self.forget_demand();
      let element = self.given;
      self.given += 1;
      self.hub.act(move |cx| cx.push(OUT, element).expect("the hub has asked"));
    }
  }

  fn end_producer(&mut self, end: impl FnOnce(&mut StageContext<'_>) + Send + 'static) {
    self.hub.act(end);
    self.forget_demand();
  }

  fn forget_demand(&mut self) {
    self.hub.producer().events().asked = false;
    self.seen.producer = Signal::NotAsked;
  }

  fn show_producer(&mut self) {
    let events = self.hub.producer().events();
    if events.cancelled {
      self.seen.producer = Signal::Cancelled;
    } else if events.asked {
      self.seen.producer = Signal::Asked;
    }
  }

  /// Shows the next element that the consumer has got, if there is one.
  pub(crate) fn show_element(&mut self, who: usize) -> bool {
    let consumer = &mut self.consumers[who];
    let Some(&element) = consumer.island.peer.events().got.get(consumer.shown) else {
      return false;
    };
    self.seen.received.insert(Delivery { who, place: consumer.shown, element });
    consumer.shown += 1;
    true
  }

  fn show_end(&mut self, who: usize) {
    let consumer = &mut self.consumers[who];
    let Some(failed) = consumer.island.peer.events().end.filter(|_| !consumer.shows_end) else {
      return;
    };
    consumer.shows_end = true;
    let ended = match (self.hub_was_stopped, failed) {
      | (true, _) => &mut self.seen.stopped,
      | (false, true) => &mut self.seen.failed,
      | (false, false) => &mut self.seen.completed,
    };
    ended.insert(who);
  }
}
