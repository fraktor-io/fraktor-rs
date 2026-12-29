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

//! A running `groupBy`, `splitWhen` or `splitAfter` whose substreams may wait too long for their
//! consumers. A consumer runs its substream when it first asks or cancels.

use std::time::Duration;

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
  dsl::Source,
  error::StreamError,
  graph_ops::GraphFragment,
  shape::Outlet,
  substream::{source::SubSource, GroupByStage, SplitStage},
  supervision::SupervisionDecider,
};

use crate::{
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
  split_bench::{consume, End, Taken, Taker},
};

const TIMEOUT: Duration = Duration::from_secs(5);
/// The time between two acts, so that no two limits end together. A run is much shorter than
/// `TIMEOUT` unless it says that time passes.
const PAUSE: Duration = Duration::from_millis(100);

/// The operator between the sender and the receiver.
pub(crate) enum Substreams {
  Grouped(GroupByStage<u32, u32>),
  Split(SplitStage<u32>),
}

pub(crate) struct LimitedBench {
  system: RestingSystem,
  now: Duration,
  sender: PortUser,
  receiver: Taker<SubSource<u32>>,
  /// When the receiver got each substream.
  handed_over: Vec<Duration>,
  consumers: Vec<Option<Taker<u32>>>,
}

impl LimitedBench {
  /// Starts the stream. No side asks for anything yet.
  pub(crate) fn start(system: RestingSystem, substreams: Substreams, decider: SupervisionDecider) -> Self {
    let (sender, receiver) = (PortUser::default(), Taker::new());
    let source =
      Source::from_graph(GraphFragment::from_stage(sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0))));
    let timeout = u64::try_from(TIMEOUT.as_millis()).expect("millis");
    let attributes = Attributes::supervision_strategy(decider)
      .and_attribute(SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Cancel, timeout));
    let operated = match substreams {
      | Substreams::Grouped(stage) => source.via_stage(stage),
      | Substreams::Split(stage) => source.via_stage(stage),
    };
    operated.add_attributes(attributes).to(receiver.sink()).run(&system.materializer).expect("a running stream");
    let mut bench =
      Self { system, now: Duration::ZERO, sender, receiver, handed_over: Vec::new(), consumers: Vec::new() };
    bench.pass(Duration::ZERO);
    bench
  }

  /// Lets the time pass and waits until nothing is left to do.
  fn pass(&mut self, time: Duration) {
    self.now += time;
    self.system.advance(time);
    let got = self.receiver.taken().elements.len();
    self.handed_over.resize(got, self.now);
    self.consumers.resize_with(got, || None);
  }

  pub(crate) fn sender(&mut self, act: Act) {
    self.pass(PAUSE);
    self.sender.act(act);
    self.pass(Duration::ZERO);
  }

  /// The receiver asks for a substream, or cancels.
  pub(crate) fn receiver(&mut self, asks: bool) {
    self.pass(PAUSE);
    self.receiver.tell(asks);
    self.pass(Duration::ZERO);
  }

  /// The consumer of the substream `index` asks for an element, or cancels.
  pub(crate) fn consumer(&mut self, index: usize, asks: bool) {
    self.pass(PAUSE);
    if self.consumers[index].is_none() {
      let source = self.receiver.taken().elements[index].clone();
      self.consumers[index] = Some(consume(&source, &self.system));
      self.pass(Duration::ZERO);
    }
    let consumer = self.consumers[index].clone().expect("a running substream");
    if consumer.taken().end.is_none() {
      consumer.tell(asks);
      self.pass(Duration::ZERO);
    }
  }

  /// Moves the clock just behind the subscription timeout of the substream `index`.
  pub(crate) fn time_out(&mut self, index: usize) {
    let limit = self.handed_over[index] + TIMEOUT + PAUSE / 2;
    self.pass(limit.checked_sub(self.now).expect("the limit is still ahead"));
  }

  pub(crate) fn wait_long(&mut self) {
    self.pass(TIMEOUT * 2);
  }

  /// Whether the sender may give an element.
  pub(crate) fn asked(&self) -> bool {
    let sender = self.sender.sight();
    sender.asked && sender.output_end.is_none()
  }

  /// Whether the output of the sender was cancelled.
  pub(crate) fn is_cancelled(&self) -> bool {
    self.sender.sight().output_end == Some("cancelled")
  }

  pub(crate) fn receiver_end(&self) -> Option<End> {
    self.receiver.taken().end.clone()
  }

  /// How many substreams the receiver got.
  pub(crate) const fn handed_over(&self) -> usize {
    self.handed_over.len()
  }

  /// What the consumer of each substream sees, or `None` when it has not run the substream.
  pub(crate) fn consumers<T>(&self, look: impl Fn(Option<&Taken<u32>>) -> T) -> Vec<T> {
    let seen = |consumer: &Option<Taker<u32>>| consumer.as_ref().map_or_else(|| look(None), |c| look(Some(&c.taken())));
    self.consumers.iter().map(seen).collect()
  }

  /// The number of runs of the actors on threads.
  pub(crate) fn pooled_runs(&self) -> usize {
    self.system.pooled_runs()
  }
}

/// The failure that a user's function returns.
pub(crate) fn failed_function() -> StreamError {
  StreamError::from_message("the function failed")
}
