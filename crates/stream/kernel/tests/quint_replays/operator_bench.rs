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

//! One operator of `Flow` in a running stream, for the specs that state what its two neighbours see.

use std::{
  error::Error,
  fmt,
  sync::{Arc, Mutex},
  thread,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  shape::{Inlet, Outlet},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::StepView;
use serde::{Deserialize, Serialize};

use crate::{
  log_records::{LogRecords, Record},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SENDER_FAILURE: &str = "the sender failed";

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub(crate) enum Strategy {
  Stop,
  Resume,
  Restart,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Sender {
  Sending,
  Completed,
  Failed,
  Cancelled,
}

/// How the stream ended for the receiver.
#[derive(Debug)]
pub(crate) enum Ending {
  Completed,
  SenderFailed,
  /// Any other failure, which comes from the operator.
  Failed(StreamError),
  /// The receiver cancelled.
  Left,
}

/// How the callback of an operator fails.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Callback {
  Panics,
  ReturnsErr,
}

/// The failure of a callback.
#[derive(Debug)]
pub(crate) struct CallbackFailed;

impl fmt::Display for CallbackFailed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the callback failed")
  }
}

impl Error for CallbackFailed {}

impl CallbackFailed {
  /// Asserts that `error` is this failure, thrown by a panic or returned.
  pub(crate) fn assert_is(error: &StreamError) {
    assert!(error.to_string().contains("the callback failed"), "the spec has no such failure: {error}");
  }
}

/// A running stream of one operator, between a sender and a receiver that a spec moves.
pub(crate) struct OperatorBench {
  system: RestingSystem,
  threads: bool,
  logs: LogRecords,
  sender: PortUser,
  receiver: PortUser,
  sender_end: Option<Sender>,
  asks: usize,
  got: Arc<Mutex<Vec<u32>>>,
}

impl OperatorBench {
  /// Starts a stream whose operator is `operator`, under `strategy`.
  pub(crate) fn start(threads: bool, strategy: Strategy, operator: Flow<u32, u32, NotUsed>) -> Self {
    Self::try_start(threads, strategy, operator).expect("a running stream")
  }

  /// Like [`start`](Self::start) for an operator that may refuse to start.
  pub(crate) fn try_start(
    threads: bool,
    strategy: Strategy,
    operator: Flow<u32, u32, NotUsed>,
  ) -> Result<Self, StreamError> {
    let mut system = if threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
    let logs = system.log_records();
    let (sender, receiver) = (PortUser::default(), PortUser::default());
    let decider = match strategy {
      | Strategy::Stop => SupervisionDecider::stopping(),
      | Strategy::Resume => SupervisionDecider::resuming(),
      | Strategy::Restart => SupervisionDecider::restarting(),
    };
    let got = Arc::new(Mutex::new(Vec::new()));
    let elements = got.clone();
    let recorded = Flow::from_function(move |element: u32| {
      elements.lock().expect("elements").push(element);
      element
    });
    let source =
      Source::from_graph(GraphFragment::from_stage(sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0))));
    let sink =
      Sink::from_graph(GraphFragment::from_stage(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))));
    source
      .via(operator.add_attributes(Attributes::supervision_strategy(decider)))
      .via(recorded)
      .to(sink)
      .run(&system.materializer)?;
    let mut bench = Self { system, threads, logs, sender, receiver, sender_end: None, asks: 0, got };
    bench.system.rest();
    Ok(bench)
  }

  /// Lets the time `by` pass for the stream.
  pub(crate) fn advance(&mut self, by: Duration) {
    self.system.advance(by);
  }

  /// Plays one step of the spec behind `Start`; `element` is what `SenderGives` gives.
  pub(crate) fn play(&mut self, step: &dyn StepView, element: impl FnOnce() -> u32) {
    match step.action_taken() {
      | "ReceiverAsks" => {
        self.asks += 1;
        self.receiver.act(Act::Ask);
      },
      | "ReceiverLeaves" => self.receiver.act(Act::CancelWithoutCause),
      | "SenderGives" => self.sender.act(Act::Give(element())),
      | "SenderCompletes" => {
        self.sender_end = Some(Sender::Completed);
        self.sender.act(Act::Complete);
      },
      | "SenderFails" => {
        self.sender_end = Some(Sender::Failed);
        self.sender.act(Act::Fail(StreamError::from_message(SENDER_FAILURE)));
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  /// Whether the demand of the operator has reached the sender.
  pub(crate) fn asked(&self) -> bool {
    let sender = self.sender.sight();
    sender.asked && sender.output_end.is_none()
  }

  /// Whether the receiver waits for an element.
  pub(crate) fn wanted(&self) -> bool {
    self.receiver.sight().input_end.is_none() && self.asks > self.got().len()
  }

  pub(crate) fn got(&self) -> Vec<u32> {
    self.got.lock().expect("elements").clone()
  }

  pub(crate) fn sender(&self) -> Sender {
    let cancelled = self.sender.sight().output_end.is_some();
    self.sender_end.unwrap_or(if cancelled { Sender::Cancelled } else { Sender::Sending })
  }

  /// The error with which the sender was cancelled.
  pub(crate) fn cancel_cause(&self) -> Option<StreamError> {
    self.sender.sight().cancel_cause.clone()
  }

  /// What was logged since the stream was started.
  pub(crate) fn logs(&self) -> Vec<Record> {
    self.logs.all()
  }

  /// How the stream ended for the receiver, unless it goes on.
  pub(crate) fn ending(&self) -> Option<Ending> {
    let receiver = self.receiver.sight();
    receiver.input_end.map(|end| match (end, &receiver.failure) {
      | ("completed", _) => Ending::Completed,
      | ("left", _) => Ending::Left,
      | ("failed", Some(error)) if error.to_string() == SENDER_FAILURE => Ending::SenderFailed,
      | ("failed", Some(error)) => Ending::Failed(error.clone()),
      | end => panic!("the receiver knows no such end: {end:?}"),
    })
  }
}

impl Drop for OperatorBench {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if !thread::panicking() {
      assert_eq!(self.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}
