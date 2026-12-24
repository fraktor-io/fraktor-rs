// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A hub with one producer and many consumers, for the cases of `HubSpec.scala`.
//!
//! The hub and each consumer run in an interpreter of their own, as they do in Pekko, and exchange
//! only messages. The tests run the interpreters in turns, so where Pekko sleeps until the consumers
//! have probably attached, these tests know that they have.

use std::{collections::VecDeque, fmt::Debug};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{SinkStage, SourceStage},
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, ProbeSignal, UpstreamSignal};

const UNBOUNDED: u64 = u64::MAX / 2;

pub(crate) trait Value: Clone + Debug + PartialEq + Send + 'static {}

impl<T: Clone + Debug + PartialEq + Send + 'static> Value for T {}

/// A hub behind a producer that gives an element for each request, once it may.
pub(crate) struct Hub<S, T = i32> {
  pub(crate) upstream: LinearStreamProbe<T, T>,
  pub(crate) source: S,
  pub(crate) items: VecDeque<T>,
  pub(crate) completes: bool,
  pub(crate) open: bool,
  pub(crate) requests: usize,
}

impl<S: SourceStage, T: Value> Hub<S, T> {
  /// `TestPublisher.probe().runWith(hub)`: the test sends the elements itself.
  pub(crate) fn manual(hub: &impl SinkStage<Mat = S>) -> Self {
    let (upstream, source) = LinearStreamProbe::manual_to_sink(vec![], hub, &Attributes::none());
    Self { upstream, source, items: VecDeque::new(), completes: false, open: true, requests: 0 }
  }

  /// `Source(items).runWith(hub)`.
  pub(crate) fn fed(items: impl IntoIterator<Item = T>, hub: &impl SinkStage<Mat = S>) -> Self {
    Self { items: items.into_iter().collect(), completes: true, ..Self::manual(hub) }
  }

  /// `Source.maybe.concat(items).runWith(hub)`: nothing comes before the test opens the source.
  pub(crate) fn held_back(items: impl IntoIterator<Item = T>, hub: &impl SinkStage<Mat = S>) -> Self {
    Self { open: false, ..Self::fed(items, hub) }
  }

  pub(crate) fn attach(&self) -> Consumer<T> {
    let (probe, _) = LinearStreamProbe::from_source_stage(&self.source, vec![], &Attributes::none());
    Consumer { probe, received: Vec::new(), take: usize::MAX, end: None }
  }

  /// Runs what waits for the hub, and lets the producer answer. Returns whether anything happened.
  pub(crate) fn turn(&mut self) -> bool {
    let mut busy = self.upstream.run_async_inputs() > 0;
    while let Some(signal) = self.upstream.poll_upstream_signal() {
      busy = true;
      assert!(matches!(signal, UpstreamSignal::Request), "the hub cancelled its producer");
      self.requests += 1;
    }
    if self.open && self.requests > 0 {
      if let Some(item) = self.items.pop_front() {
        self.requests -= 1;
        self.upstream.send_next(item);
        busy = true;
      }
    }
    if self.open && self.completes && self.items.is_empty() {
      self.completes = false;
      self.upstream.send_complete();
      busy = true;
    }
    busy
  }
}

/// A consumer and what it has got.
pub(crate) struct Consumer<T = i32> {
  pub(crate) probe: LinearStreamProbe<(), T>,
  pub(crate) received: Vec<T>,
  take: usize,
  pub(crate) end: Option<Result<(), StreamError>>,
}

impl<T: Value> Consumer<T> {
  /// `runWith(Sink.seq)`.
  pub(crate) fn seq(mut self) -> Self {
    self.probe.request(UNBOUNDED);
    self
  }

  /// `take(count).runWith(Sink.seq)`.
  pub(crate) fn take(mut self, count: usize) -> Self {
    self.take = count;
    self.probe.request(count as u64);
    self
  }

  pub(crate) fn turn(&mut self) -> bool {
    let mut busy = self.probe.run_async_inputs() > 0;
    while let Some(signal) = self.probe.poll_signal() {
      busy = true;
      match signal {
        | ProbeSignal::Next(element) => self.received.push(element),
        | ProbeSignal::Complete => self.end = Some(Ok(())),
        | ProbeSignal::Error(error) => self.end = Some(Err(error)),
      }
    }
    if self.end.is_none() && self.received.len() == self.take {
      self.probe.cancel(None);
      self.end = Some(Ok(()));
    }
    busy
  }

  pub(crate) fn failure(&self) -> String {
    match &self.end {
      | Some(Err(error)) => error.to_string(),
      | other => panic!("expected a failure, got {other:?}"),
    }
  }
}

/// Runs the hub and `consumers` until none of them has anything left to do.
pub(crate) fn settle<S: SourceStage, T: Value>(hub: &mut Hub<S, T>, consumers: &mut [&mut Consumer<T>]) {
  loop {
    let mut busy = hub.turn();
    for consumer in consumers.iter_mut() {
      busy |= consumer.turn();
    }
    if !busy {
      return;
    }
  }
}

/// Runs everything and expects each consumer to have completed with its elements.
pub(crate) fn expect_all<S: SourceStage, T: Value>(hub: &mut Hub<S, T>, expected: &mut [(&mut Consumer<T>, Vec<T>)]) {
  settle(hub, &mut expected.iter_mut().map(|(consumer, _)| &mut **consumer).collect::<Vec<_>>());
  for (index, (consumer, elements)) in expected.iter().enumerate() {
    assert_eq!(&consumer.received, elements, "consumer {index}");
    assert!(matches!(consumer.end, Some(Ok(()))), "consumer {index} did not complete: {:?}", consumer.end);
  }
}
