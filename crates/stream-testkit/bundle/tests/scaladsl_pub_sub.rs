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

//! Ports of the specs that connect streams to publishers, subscribers, procedures, timers,
//! and other streams
//! (`stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/`), and what they share.

mod flow_fold_while_spec;
mod flow_foreach_spec;
mod flow_publisher_sink_spec;
mod publisher_sink_spec;
mod source_from_publisher_spec;
mod source_sink_spec;
mod subscriber_sink_spec;
mod subscriber_source_spec;
mod tick_source_interval_test;
mod tick_source_spec;

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc,
};

use fraktor_stream_kernel::kernel::{
  boundary::VirtualPublisher,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  materializer::StreamMaterializer,
  operators::{basic_sources_sinks::SinkValue, AccumulateStage, MapStage},
  traversal::Keep,
};

use super::{
  stage_blueprint::{await_seq, head},
  stream_system::StreamSystem,
};

/// `Sink.fold(0)(_ + _)`, put together from the same two stages as Pekko (`Sink.scala:437-438`).
pub(crate) fn sum() -> Sink<i32, SinkValue<i32>> {
  Flow::from_function(|element: i32| element)
    .via_stage(AccumulateStage::fold(0, |sum, element: i32| *sum += element))
    .to_mat(head(), Keep::right)
    .named("foldSink")
}

/// `Source.fromPublisher(publisher).runFold(0)(_ + _)`.
fn run_sum(
  publisher: Arc<VirtualPublisher<i32>>,
  materializer: &StreamMaterializer,
) -> Result<SinkValue<i32>, StreamError> {
  Source::from_publisher(publisher).run_with(&sum(), materializer)
}

/// `Source(1 to 3).runWith(Sink.asPublisher(false).mapMaterializedValue(...))`, where the function runs the
/// publisher into a sum while the outer stream materializes.
fn run_sum_in_materialized_value(system: &StreamSystem) -> SinkValue<i32> {
  let materializer: StreamMaterializer = (**system).clone();
  let sink = Sink::as_publisher(false).map_materialized_value(move |publisher| run_sum(publisher, &materializer));
  Source::from_vec(vec![1, 2, 3])
    .run_with(&sink, system)
    .expect("the outer stream runs")
    .expect("the stream of the publisher runs")
}

/// `limit(max)` for one materialization: the stream fails at the element behind `max`.
fn limit(max: usize) -> MapStage<i32, i32> {
  let seen = AtomicUsize::new(0);
  MapStage::new(move |element| {
    assert!(seen.fetch_add(1, Ordering::Relaxed) < max, "limit of {max} reached");
    element
  })
}

/// `Source.asSubscriber[Int].toMat(Sink.asPublisher(false))(Keep.both)`, with `Source(1 to 100)` into the
/// subscriber and `limit(1000)` behind the publisher.
fn elements_through_subscriber_and_publisher(system: &StreamSystem) -> Vec<i32> {
  let (subscriber, publisher) =
    Source::as_subscriber().to_mat(Sink::as_publisher(false), Keep::both).run(system).expect("the stream runs");
  Source::from_vec((1..=100).collect())
    .to(Sink::from_subscriber(subscriber))
    .run(system)
    .expect("the stream into the subscriber runs");
  await_seq(&Source::from_publisher(publisher).via_stage(limit(1000)), system)
}
