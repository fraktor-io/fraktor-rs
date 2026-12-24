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

use std::{
  collections::BTreeSet,
  sync::{Arc, Mutex, MutexGuard},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use serde::Deserialize;

use super::replay::{Observation, Picks};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const EVENTS: usize = 1_000;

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

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub(crate) struct Seen {
  pub(crate) producer: Signal,
  received: BTreeSet<Delivery>,
  completed: BTreeSet<usize>,
  failed: BTreeSet<usize>,
  stopped: BTreeSet<usize>,
}

impl Observation for Seen {
  fn differences(&self, other: &Self) -> Vec<&'static str> {
    let parts = [
      ("producer", self.producer != other.producer),
      ("received", self.received != other.received),
      ("completed", self.completed != other.completed),
      ("failed", self.failed != other.failed),
      ("stopped", self.stopped != other.stopped),
    ];
    parts.into_iter().filter(|(_, differs)| *differs).map(|(name, _)| name).collect()
  }
}

/// What the producer or the downstream of a consumer has really seen.
#[derive(Default)]
struct Received {
  asked: bool,
  cancelled: bool,
  wanted: usize,
  got: Vec<i64>,
  /// Whether the stream failed, once it has ended.
  end: Option<bool>,
}

#[derive(Clone, Default)]
struct Peer(Arc<Mutex<Received>>);

impl Peer {
  fn events(&self) -> MutexGuard<'_, Received> {
    self.0.lock().expect("events")
  }
}

impl OutHandler for Peer {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.events().asked = true;
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.events().cancelled = true;
    Ok(())
  }
}

impl InHandler for Peer {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN)?;
    let mut events = self.events();
    events.got.push(element);
    if events.wanted > events.got.len() {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.events().end = Some(false);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.events().end = Some(true);
    Ok(())
  }
}

/// The stage of a hub or of a consumer, and the stage of its user.
struct Island {
  interpreter: GraphInterpreter,
  user: usize,
  peer: Peer,
}

impl Island {
  fn start(stages: Vec<StageLogic>, user: usize, peer: Peer) -> Self {
    let mut interpreter = GraphInterpreter::new(stages, vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    interpreter.init();
    interpreter.execute(EVENTS);
    Self { interpreter, user, peer }
  }

  fn act(&mut self, action: impl FnOnce(&mut StageContext<'_>)) {
    self.interpreter.with_stage_context(self.user, action).expect("the user of the stage is there");
    self.interpreter.execute(EVENTS);
  }

  fn stop(&mut self) {
    self.interpreter.try_abort(StreamError::from_message("the replay stops the stream"));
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

/// A hub whose materialized value is the source `S`, with its producer and its consumers.
pub(crate) struct Audience<S> {
  hub: Island,
  source: S,
  consumers: Vec<Consumer>,
  given: i64,
  hub_was_stopped: bool,
  pub(crate) seen: Seen,
}

impl<S: SourceStage> Audience<S> {
  /// `init` may pick a first consumer, which is attached and has asked for `more` elements.
  pub(crate) fn new(hub: &impl SinkStage<Mat = S>, picks: Picks<'_>) -> Self {
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let (logic, source) =
      hub.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a hub");
    let peer = Peer::default();
    let mut producer = StageLogic::new(vec![], vec![0]);
    producer.set_out_handler(0, Box::new(peer.clone()));
    let seen = Seen {
      producer: Signal::NotAsked,
      received: BTreeSet::new(),
      completed: BTreeSet::new(),
      failed: BTreeSet::new(),
      stopped: BTreeSet::new(),
    };
    let mut audience = Self {
      hub: Island::start(vec![producer, logic], 0, peer),
      source,
      consumers: Vec::new(),
      given: 0,
      hub_was_stopped: false,
      seen,
    };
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
  fn run(&mut self) {
    loop {
      let islands = self.consumers.iter_mut().map(|consumer| &mut consumer.island).chain([&mut self.hub]);
      let handled: usize = islands.map(|island| island.interpreter.run_async_inputs(EVENTS, EVENTS)).sum();
      if handled == 0 {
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
    if self.hub.peer.events().asked {
      self.forget_demand();
      let element = self.given;
      self.given += 1;
      self.hub.act(|cx| cx.push(OUT, element).expect("the hub has asked"));
    }
  }

  fn end_producer(&mut self, end: impl FnOnce(&mut StageContext<'_>)) {
    self.hub.act(end);
    self.forget_demand();
  }

  fn forget_demand(&mut self) {
    self.hub.peer.events().asked = false;
    self.seen.producer = Signal::NotAsked;
  }

  fn show_producer(&mut self) {
    let events = self.hub.peer.events();
    if events.cancelled {
      self.seen.producer = Signal::Cancelled;
    } else if events.asked {
      self.seen.producer = Signal::Asked;
    }
  }

  /// Shows the next element that the consumer has got, if there is one.
  fn show_element(&mut self, who: usize) -> bool {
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
