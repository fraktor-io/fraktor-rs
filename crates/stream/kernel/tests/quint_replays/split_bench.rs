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

//! A running `splitWhen` or `splitAfter` between a sender, the receiver of the substreams, and one
//! consumer for each substream. Each of them does only what a test tells it.

use std::sync::{Arc, Mutex, MutexGuard};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::{GraphFragment, GraphStage},
  operators::SourceStage,
  shape::{Inlet, InletId, Outlet},
  stage::{callback::AsyncCallback, CreateContext, InHandler, StageContext, StageLogic},
  substream::{source::SubSource, SplitStage},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};

use crate::{
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const IN: InletId = InletId::new(0);

/// How a [`Taker`] saw its input end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum End {
  Completed,
  Failed(String),
  /// The taker cancelled.
  Left,
}

pub(crate) struct Taken<T> {
  pub(crate) elements: Vec<T>,
  pub(crate) end: Option<End>,
  asks: Option<AsyncCallback<bool>>,
}

/// A sink that asks for one element, or cancels, when a test says so.
pub(crate) struct Taker<T>(Arc<Mutex<Taken<T>>>);

impl<T> Clone for Taker<T> {
  fn clone(&self) -> Self {
    Self(self.0.clone())
  }
}

impl<T: Send + 'static> Taker<T> {
  pub(crate) fn new() -> Self {
    Self(Arc::new(Mutex::new(Taken { elements: Vec::new(), end: None, asks: None })))
  }

  pub(crate) fn taken(&self) -> MutexGuard<'_, Taken<T>> {
    self.0.lock().expect("taken")
  }

  /// Asks for an element, or cancels.
  pub(crate) fn tell(&self, asks: bool) {
    let callback = self.taken().asks.clone();
    callback.expect("the taker was materialized").invoke(asks);
  }

  pub(crate) fn sink(&self) -> Sink<T, NotUsed> {
    Sink::from_graph(GraphFragment::from_stage(self.clone()))
  }
}

impl<T: Send + 'static> InHandler for Taker<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    self.taken().elements.push(element);
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.taken().end = Some(End::Completed);
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.taken().end = Some(End::Failed(error.to_string()));
    cx.fail_stage(error);
    Ok(())
  }
}

impl<T: Send + 'static> GraphStage for Taker<T> {
  type Mat = NotUsed;
  type Shape = Inlet<T>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Inlet<T> {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    _outlets: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inlets, vec![]);
    logic.set_in_handler(0, Box::new(self.clone()));
    let taker = self.clone();
    let asks = logic.async_callback(move |cx, asks: bool| {
      if asks {
        return cx.pull(IN).map_err(StreamError::from_protocol);
      }
      taker.taken().end = Some(End::Left);
      cx.cancel(IN, None);
      Ok(())
    });
    self.taken().asks = Some(asks);
    Ok((logic, NotUsed))
  }
}

/// The source of one substream as a stage of a graph.
struct Substream(SubSource<u32>);

impl GraphStage for Substream {
  type Mat = NotUsed;
  type Shape = Outlet<u32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Outlet<u32> {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _inlets: Vec<usize>,
    outlets: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    self.0.create_logic_and_materialized_value(outlets[0], cx)
  }
}

/// Runs one substream, whose consumer does not ask yet.
pub(crate) fn consume(substream: &SubSource<u32>, system: &RestingSystem) -> Taker<u32> {
  let consumer = Taker::new();
  let source = Source::from_graph(GraphFragment::from_stage(Substream(substream.clone())));
  source.to(consumer.sink()).run(&system.materializer).expect("a running substream");
  consumer
}

pub(crate) struct SplitBench {
  system: RestingSystem,
  sender: PortUser,
  receiver: Taker<SubSource<u32>>,
  consumers: Vec<Taker<u32>>,
}

impl SplitBench {
  /// Starts the stream. No side asks for anything yet.
  pub(crate) fn start(system: RestingSystem, split: SplitStage<u32>, decider: SupervisionDecider) -> Self {
    let (sender, receiver) = (PortUser::default(), Taker::new());
    let source =
      Source::from_graph(GraphFragment::from_stage(sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0))));
    let substreams = source.via_stage(split).add_attributes(Attributes::supervision_strategy(decider));
    substreams.to(receiver.sink()).run(&system.materializer).expect("a running stream");
    let mut bench = Self { system, sender, receiver, consumers: Vec::new() };
    bench.rest();
    bench
  }

  /// Waits until nothing is left to do. A consumer runs each new substream meanwhile.
  fn rest(&mut self) {
    self.system.rest();
    let next = self.receiver.taken().elements.get(self.consumers.len()).cloned();
    if let Some(substream) = next {
      let consumer = consume(&substream, &self.system);
      self.consumers.push(consumer);
      self.rest();
    }
  }

  /// Runs the substream `index` another time and asks it for an element.
  pub(crate) fn run_again(&mut self, index: usize) -> Taker<u32> {
    let substream = self.receiver.taken().elements[index].clone();
    let consumer = consume(&substream, &self.system);
    self.rest();
    consumer.tell(true);
    self.rest();
    consumer
  }

  pub(crate) fn sender(&mut self, act: Act) {
    self.sender.act(act);
    self.rest();
  }

  /// The receiver asks for a substream, or cancels.
  pub(crate) fn receiver(&mut self, asks: bool) {
    self.receiver.tell(asks);
    self.rest();
  }

  /// The consumer of the substream `index` asks for an element, or cancels.
  pub(crate) fn consumer(&mut self, index: usize, asks: bool) {
    self.consumers[index].tell(asks);
    self.rest();
  }

  /// Whether the sender may give an element.
  pub(crate) fn asked(&self) -> bool {
    let sender = self.sender.sight();
    sender.asked && sender.output_end.is_none()
  }

  /// How the output of the sender ended: "cancelled" or, by itself, "ended".
  pub(crate) fn sender_end(&self) -> Option<&'static str> {
    self.sender.sight().output_end
  }

  pub(crate) fn receiver_end(&self) -> Option<End> {
    self.receiver.taken().end.clone()
  }

  pub(crate) fn consumers(&self) -> &[Taker<u32>] {
    &self.consumers
  }

  /// The number of runs of the actors on threads.
  pub(crate) fn pooled_runs(&self) -> usize {
    self.system.pooled_runs()
  }
}
