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

//! Ports of the `stream-tests/.../scaladsl` specs of `splitWhen` and `splitAfter` (Pekko v2.0.0), and what
//! they share.
//!
//! fraktor has the stages of a split but not `SubFlow`, so [`lift`] wires the graph that `splitWhen` and
//! `splitAfter` build together with `concatSubstreams` (`Flow.scala:2760-2787`, `SubFlow.scala:72`).

mod flow_split_after_spec;
mod flow_split_when_spec;
mod split_after_first_element_test;

use std::{sync::Arc, thread::sleep, time::Duration};

use fraktor_stream_kernel::kernel::{
  async_map::map_async::MapAsyncStage,
  attributes::{Attributes, StreamAttributes, SubscriptionTimeoutMode},
  boundary::{Publisher, Subscription},
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  materializer::StreamMaterializer,
  operators::{basic_sources_sinks::SinkValue, windowing::GroupedWeightedStage, FlowStage},
  shape::{FlowShape, Inlet, Outlet},
  substream::{prefix_and_tail::PrefixAndTailStage, source::SubSource, SplitStage},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{PublisherEvent, TestPublisher, TestSubscriber};

use super::{
  fusing_spec::{flat_map_merge, source_of},
  restart_streams::Te,
  stage_blueprint::StageBlueprint,
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

/// `expectNoMessage(100.millis)`.
const QUIET: Duration = Duration::from_millis(100);

/// The settings of both specs (`FlowSplitAfterSpec.scala:40-45`, `FlowSplitWhenSpec.scala:33-38`).
fn start_system() -> StreamSystem {
  let timeout = dilated(Duration::from_secs(1)).as_millis();
  let attributes = StreamAttributes::defaults()
    .with_input_buffer(2, 2)
    .expect("a valid buffer")
    .with_subscription_timeout_mode(SubscriptionTimeoutMode::Cancel)
    .with_subscription_timeout_millis(u64::try_from(timeout).expect("milliseconds"));
  StreamSystem::with_stream_attributes(attributes)
}

/// `prefixAndTail(0)` (`Flow.scala:2638-2639`).
fn prefix_and_tail_of_none() -> Flow<i32, (Vec<i32>, SubSource<i32>), NotUsed> {
  Flow::from_graph(GraphFragment::from_stage(StageBlueprint::new(
    (1, 1),
    |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
    |ins, outs, cx| {
      let timers = cx.env().timers().expect("a stage on an actor has timers");
      let stage = cx.stage_id().expect("a stage of a graph has an id");
      let logic =
        PrefixAndTailStage::<i32>::new(0).build_stage_logic(stage, ins[0], outs[0], timers, cx.inherited())?;
      Ok((logic, NotUsed))
    },
  )))
}

/// `source.splitWhen(...).lift` or `source.splitAfter(...).lift` (`FlowSplitAfterSpec.scala:34-36`).
fn lift(source: Source<i32>, split: SplitStage<i32>) -> Source<Source<i32>> {
  source.via_stage(split).via(flat_map_merge(1, |substream: SubSource<i32>| {
    source_of(substream).via(prefix_and_tail_of_none()).via(Flow::from_function(|(_, tail)| source_of(tail)))
  }))
}

/// `Source(1 to end)`.
fn one_to(end: i32) -> Source<i32> {
  Source::from_vec((1..=end).collect())
}

/// `grouped(n)`, which is `GroupedWeighted` with the cost 1 (`Flow.scala:1839-1840`).
fn grouped<T: Send + 'static>(n: u64) -> Flow<T, Vec<T>, NotUsed> {
  Flow::from_graph(GraphFragment::from_stage(StageBlueprint::new(
    (1, 1),
    |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
    move |ins, outs, cx| {
      GroupedWeightedStage::<T>::new(n, |_| 1).create_logic_and_materialized_value(ins[0], outs[0], cx)
    },
  )))
}

/// `mapAsync(1)(_.runWith(sink))`.
fn run_each_async<T: Clone + Send + 'static>(
  materializer: &StreamMaterializer,
  sink: Sink<i32, SinkValue<T>>,
) -> MapAsyncStage<Source<i32>, T> {
  let materializer = materializer.clone();
  MapAsyncStage::new(1, move |substream: Source<i32>| substream.run_with(&sink, &materializer)).expect("mapAsync(1)")
}

fn supervised(decider: SupervisionDecider) -> Attributes {
  Attributes::supervision_strategy(decider)
}

/// `elem => if (elem == 3) throw exc else elem % 3 == 0`.
fn throw_at_three(element: i32) -> Result<bool, StreamError> {
  if element == 3 {
    Err(StreamError::from_error(Te("test")))
  } else {
    Ok(element % 3 == 0)
  }
}

/// `expectError(TE("test"))`.
fn expect_te<T: Send + 'static>(probe: &TestSubscriber<T>) {
  let error = probe.expect_error();
  assert_eq!(error.downcast_ref::<Te>(), Some(&Te("test")), "{error}");
}

/// `expectNoMessage(100.millis)`. `TestSubscriber::expect_no_message` looks only at what has already arrived.
fn expect_quiet<T: Send + 'static>(probe: &TestSubscriber<T>) {
  sleep(dilated(QUIET));
  probe.expect_no_message();
}

/// `expectCancellation()`, which passes over other signals (`StreamTestKit.scala:1121-1124`).
fn expect_cancellation(probe: &TestPublisher<i32>) {
  while probe.expect_event() != PublisherEvent::CancelSubscription {}
}

/// `subscriber.expectNext()` for a substream.
fn expect_substream(subscriber: &TestSubscriber<Source<i32>>) -> Source<i32> {
  subscriber.expect_next_pf(|substream| Some(substream.clone()))
}

/// `StreamPuppet(source.runWith(Sink.asPublisher(false)))` (`FlowSplitAfterSpec.scala:48-59`).
struct StreamPuppet {
  probe: Arc<TestSubscriber<i32>>,
  subscription: Arc<dyn Subscription>,
}

impl StreamPuppet {
  fn run(source: &Source<i32>, materializer: &StreamMaterializer) -> Self {
    let (probe, subscription) = published(source, materializer);
    Self { probe, subscription }
  }

  fn request(&self, demand: i64) {
    self.subscription.request(demand).expect("request");
  }

  fn cancel(&self) {
    self.subscription.cancel().expect("cancel");
  }

  fn expect_next(&self, element: i32) {
    self.probe.expect_next(element);
  }

  fn expect_complete(&self) {
    self.probe.expect_complete();
  }
}

/// Runs `source` into `Sink.asPublisher(false)`, to which a manual probe subscribes.
fn published<T: Send + 'static>(
  source: &Source<T>,
  materializer: &StreamMaterializer,
) -> (Arc<TestSubscriber<T>>, Arc<dyn Subscription>) {
  let publisher = source.run_with(&Sink::as_publisher(false), materializer).expect("the stream runs");
  let probe = TestSubscriber::manual_probe();
  publisher.subscribe(probe.clone()).expect("subscribe");
  let subscription = probe.expect_subscription();
  (probe, subscription)
}

/// `SubstreamsSupport` (`FlowSplitAfterSpec.scala:61-86`, `FlowSplitWhenSpec.scala:54-79`).
struct SubstreamsSupport {
  system: StreamSystem,
  master_subscriber: Arc<TestSubscriber<Source<i32>>>,
  master_subscription: Arc<dyn Subscription>,
}

impl SubstreamsSupport {
  fn new(split: SplitStage<i32>, element_count: i32) -> Self {
    Self::with_decider(split, element_count, SupervisionDecider::resuming())
  }

  fn with_decider(split: SplitStage<i32>, element_count: i32, decider: SupervisionDecider) -> Self {
    let system = start_system();
    let group_stream = lift(one_to(element_count), split).with_attributes(supervised(decider));
    let (master_subscriber, master_subscription) = published(&group_stream, &system);
    Self { system, master_subscriber, master_subscription }
  }

  fn request_master(&self) {
    self.master_subscription.request(1).expect("request");
  }

  /// `StreamPuppet(expectSubFlow().runWith(Sink.asPublisher(false)))`.
  fn next_puppet(&self) -> StreamPuppet {
    self.request_master();
    StreamPuppet::run(&expect_substream(&self.master_subscriber), &self.system)
  }

  /// `masterSubscription.request(1)`, then `masterSubscriber.expectComplete()`.
  fn expect_master_complete(&self) {
    self.request_master();
    self.master_subscriber.expect_complete();
  }
}

/// The stream of the two cases in which the function throws, with its probes.
struct ThrowingSplit {
  system: StreamSystem,
  upstream: Arc<TestPublisher<i32>>,
  subscriber: Arc<TestSubscriber<Source<i32>>>,
}

impl ThrowingSplit {
  fn start(split: SplitStage<i32>, attributes: Attributes) -> Self {
    let system = start_system();
    let upstream = TestPublisher::manual_probe();
    let source = lift(Source::from_publisher(upstream.clone()), split).with_attributes(attributes);
    let (subscriber, subscription) = published(&source, &system);
    upstream.expect_subscription();
    subscription.request(100).expect("request");
    Self { system, upstream, subscriber }
  }

  /// `StreamPuppet(subscriber.expectNext().runWith(Sink.asPublisher(false)))`, then `request(10)`.
  fn next_puppet(&self) -> StreamPuppet {
    let puppet = StreamPuppet::run(&expect_substream(&self.subscriber), &self.system);
    puppet.request(10);
    puppet
  }
}
