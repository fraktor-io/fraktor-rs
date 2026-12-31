// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Running streams whose stages hold values of a user until a neighbour or the materializer makes
//! them let go.

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, RunnableGraph, Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  graph_ops::{GraphDsl, GraphFragment, GraphStage},
  shape::{Inlet, Outlet, UniformFanOutShape},
  supervision::SupervisionDecider,
  traversal::{Keep, NotUsed},
};
use serde::{Deserialize, Serialize};

use super::{
  brittle_value::{Brittle, Journal, DESTRUCTOR},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

/// The failure of the sender or of a function of the user.
const FAILURE: &str = "the user failed";

/// The signal that a neighbour of the stage gets when the stage lets go of its values.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Signal {
  /// Nobody waits for one.
  #[default]
  Unheard,
  Failure,
  AbruptEnd,
  Cancellation,
  Demand,
  Element,
  /// The panic of a destructor, in place of the signal.
  Panic,
}

impl Signal {
  /// What `error` says to the one that got it.
  pub(crate) fn of(error: &StreamError) -> Self {
    let text = error.to_string();
    if text.contains(DESTRUCTOR) {
      Self::Panic
    } else if error.downcast_ref::<AbruptStageTerminationError>().is_some() {
      Self::AbruptEnd
    } else if text.contains(FAILURE) {
      Self::Failure
    } else {
      panic!("nobody expects the error {text}")
    }
  }
}

pub(crate) fn failure() -> StreamError {
  StreamError::from_message(FAILURE)
}

/// A stream between a sender and two receivers that a test moves. The sender gives numbers, which
/// become the values of the journal in front of the stage.
pub(crate) struct Stream {
  pub(crate) system: RestingSystem,
  pub(crate) sender: PortUser,
  pub(crate) receivers: [PortUser; 2],
  pub(crate) journal: Journal,
}

impl Stream {
  pub(crate) fn new(journal: Journal) -> Self {
    let system = RestingSystem::on_this_thread();
    Self { system, sender: PortUser::default(), receivers: [PortUser::default(), PortUser::default()], journal }
  }

  pub(crate) fn source(&self) -> Source<Brittle, NotUsed> {
    let journal = self.journal.clone();
    let sender = self.sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0));
    let numbers = Source::from_graph(GraphFragment::from_stage(sender));
    numbers.via(Flow::from_function(move |number| journal.numbered(number)))
  }

  pub(crate) fn sink<T: Send + 'static>(&self, receiver: usize) -> Sink<T, NotUsed> {
    let receiver = self.receivers[receiver].clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0));
    Sink::from_graph(GraphFragment::from_stage(receiver)).contramap(|_: T| 0)
  }

  pub(crate) fn run<M: Send + 'static>(&mut self, graph: &RunnableGraph<M>) -> M {
    let value = graph.run(&self.system.materializer).expect("a running stream");
    self.system.rest();
    value
  }

  /// Runs `flow` between the sender and the first receiver.
  pub(crate) fn run_through<M: Send + 'static, T: Send + 'static>(&mut self, flow: Flow<Brittle, T, M>) -> M {
    let graph = self.source().via_mat(flow, Keep::right).to(self.sink(0));
    self.run(&graph)
  }

  /// Runs `stage` between the sender and both receivers.
  pub(crate) fn run_fan_out(&mut self, stage: impl GraphStage<Shape = UniformFanOutShape<Brittle>>) {
    let mut builder = GraphDsl::new();
    let (outlet, _) = self.source().graph().add_to(&mut builder).expect("the sender");
    let shape = builder.add(stage);
    builder.connect(outlet, shape.inlet()).expect("connect the sender");
    for index in 0..self.receivers.len() {
      let (inlet, _) = self.sink::<Brittle>(index).graph().add_to(&mut builder).expect("a receiver");
      builder.connect(shape.out(index), inlet).expect("connect a receiver");
    }
    self.run(&RunnableGraph::from_graph(builder.build_closed().expect("a closed graph")));
  }

  pub(crate) fn send(&mut self, act: Act) {
    self.sender.act(act);
    self.system.rest();
  }

  pub(crate) fn receive(&mut self, receiver: usize, act: Act) {
    self.receivers[receiver].act(act);
    self.system.rest();
  }

  /// What the receiver heard, or the sender if the receiver heard nothing.
  pub(crate) fn signal(&self, receiver: usize) -> Signal {
    if let Some(error) = &self.receivers[receiver].sight().failure {
      return Signal::of(error);
    }
    let sender = self.sender.sight();
    match (&sender.cancel_cause, sender.output_end) {
      | (Some(cause), _) => Signal::of(cause),
      | (None, Some("cancelled")) => Signal::Cancellation,
      | (None, None) if sender.asked => Signal::Demand,
      | _ => Signal::Unheard,
    }
  }
}

/// Every stage that this file starts can also run with other attributes.
pub(crate) fn supervised(decider: SupervisionDecider) -> Attributes {
  Attributes::supervision_strategy(decider)
}
