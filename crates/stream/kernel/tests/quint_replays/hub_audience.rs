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

//! The stages of a hub with one producer and many consumers, one message at a time.
//!
//! The hub and each consumer have an interpreter of their own.

use std::sync::{Arc, Mutex, MutexGuard};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const EVENTS: usize = 1_000;

/// What the stage on the other side of a hub or of a consumer has seen.
#[derive(Default)]
pub(crate) struct Seen {
  pub(crate) asked: bool,
  pub(crate) cancelled: bool,
  wanted: usize,
  got: Vec<usize>,
  end: &'static str,
}

#[derive(Clone, Default)]
struct Peer(Arc<Mutex<Seen>>);

impl Peer {
  fn seen(&self) -> MutexGuard<'_, Seen> {
    self.0.lock().expect("seen")
  }
}

impl OutHandler for Peer {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.seen().asked = true;
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    let mut seen = self.seen();
    (seen.asked, seen.cancelled) = (false, true);
    Ok(())
  }
}

impl InHandler for Peer {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN)?;
    let mut seen = self.seen();
    seen.got.push(element);
    if seen.wanted > seen.got.len() {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.seen().end = "completed";
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.seen().end = "failed";
    Ok(())
  }
}

/// A stage of the hub and its peer: the producer, stage 0, or the downstream of a consumer, stage 1.
struct Island {
  interpreter: GraphInterpreter,
  peer: Peer,
  side: usize,
}

impl Island {
  fn new(stages: Vec<StageLogic>, peer: Peer, side: usize) -> Self {
    let interpreter = GraphInterpreter::new(stages, vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    Self { interpreter, peer, side }
  }

  fn start(&mut self) {
    self.interpreter.init();
    self.interpreter.execute(EVENTS);
  }

  /// Lets the stage handle the message that has waited longest.
  fn handle_one(&mut self) -> Result<(), String> {
    match self.interpreter.run_async_inputs(1, EVENTS) {
      | 1 => Ok(()),
      | count => Err(format!("{count} messages were handled")),
    }
  }

  fn act(&mut self, action: impl FnOnce(&mut StageContext<'_>)) -> Result<(), String> {
    self.interpreter.with_stage_context(self.side, action).ok_or("the peer has stopped")?;
    self.interpreter.execute(EVENTS);
    Ok(())
  }

  fn waiting(&self) -> usize {
    self.interpreter.async_inputs().len()
  }
}

/// The producer of a hub, the hub, and the consumers of its source `S`.
pub(crate) struct Audience<S> {
  hub: Island,
  source: S,
  consumers: Vec<Island>,
}

impl<S: SourceStage> Audience<S> {
  pub(crate) fn new(stage: &impl SinkStage<Mat = S>) -> Self {
    let env = MaterializationEnv::empty();
    let attributes = Attributes::none();
    let (logic, source) =
      stage.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a hub");
    let peer = Peer::default();
    let mut producer = StageLogic::new(vec![], vec![0]);
    producer.set_out_handler(0, Box::new(peer.clone()));
    Self { hub: Island::new(vec![producer, logic], peer, 0), source, consumers: Vec::new() }
  }

  fn consumer(&mut self, who: usize) -> Result<&mut Island, String> {
    self.consumers.get_mut(who).ok_or_else(|| format!("consumer {who} has not joined"))
  }

  fn joins(&mut self) {
    let env = MaterializationEnv::empty();
    let attributes = Attributes::none();
    let (logic, _) =
      self.source.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a consumer");
    let peer = Peer::default();
    let mut downstream = StageLogic::new(vec![0], vec![]);
    downstream.set_in_handler(0, Box::new(peer.clone()));
    let mut island = Island::new(vec![logic, downstream], peer, 1);
    island.start();
    self.consumers.push(island);
  }

  fn gives(&mut self, element: usize) -> Result<(), String> {
    self.hub.peer.seen().asked = false;
    let mut pushed = Ok(());
    self.hub.act(|cx| pushed = cx.push(OUT, element))?;
    pushed.map_err(|error| format!("the hub has not asked: {error:?}"))
  }

  fn asks(&mut self, who: usize, count: usize) -> Result<(), String> {
    let consumer = self.consumer(who)?;
    consumer.peer.seen().wanted += count;
    let mut pulled = Ok(());
    consumer.act(|cx| {
      if !cx.has_been_pulled(IN) {
        pulled = cx.pull(IN);
      }
    })?;
    pulled.map_err(|error| format!("consumer {who} cannot ask: {error:?}"))
  }

  /// Performs any action of the spec but `opened`.
  pub(crate) fn apply(&mut self, action: &str, who: usize, count: usize) -> Result<(), String> {
    match action {
      | "hubStarts" => self.hub.start(),
      | "hubHandles" => self.hub.handle_one()?,
      | "consumerHandles" => self.consumer(who)?.handle_one()?,
      | "producerGives" => self.gives(count)?,
      | "producerCompletes" => self.hub.act(|cx| cx.complete(OUT))?,
      | "producerFails" => self.hub.act(|cx| cx.fail(OUT, StreamError::from_message("failed")))?,
      | "hubIsStopped" => self.hub.interpreter.finish(),
      | "consumerJoins" => self.joins(),
      | "asksFor" => self.asks(who, count)?,
      | "leaves" => self.consumer(who)?.act(|cx| cx.cancel(IN, None))?,
      | _ => return Err(format!("unsupported action: {action}")),
    }
    // An ended producer is not asked any more.
    if matches!(action, "producerCompletes" | "producerFails" | "hubIsStopped") {
      self.hub.peer.seen().asked = false;
    }
    Ok(())
  }

  pub(crate) fn producer(&self) -> MutexGuard<'_, Seen> {
    self.hub.peer.seen()
  }

  /// How many messages wait for the hub.
  pub(crate) fn for_hub(&self) -> usize {
    self.hub.waiting()
  }

  /// How many messages wait for a consumer.
  pub(crate) fn waiting(&self, who: usize) -> usize {
    self.consumers.get(who).map_or(0, Island::waiting)
  }

  pub(crate) fn got(&self, who: usize) -> Vec<usize> {
    self.consumers.get(who).map_or_else(Vec::new, |consumer| consumer.peer.seen().got.clone())
  }

  pub(crate) fn end(&self, who: usize) -> String {
    self.consumers.get(who).map_or_else(String::new, |consumer| consumer.peer.seen().end.into())
  }
}
