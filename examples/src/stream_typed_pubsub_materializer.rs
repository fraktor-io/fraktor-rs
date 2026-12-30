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

//! Streams that subscribe to a typed `Topic` and publish to it, on materializers with two lifetimes.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! - `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/PubSubSpec.scala:31-69`
//! - `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala`
//!   (system materializer 40-45, materializer of an actor 47-62 and 64-78)
//! - `stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/PubSub.scala` (`source` 46-55, `sink` 67-73)

mod close_desk;

pub use close_desk::CloseDesk;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  pubsub::topic::{TopicCommand, TopicStats},
};
use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  operators::OverflowStrategy,
  traversal::NotUsed,
};
use fraktor_stream_typed_kernel::{materializer::TypedMaterializer, pub_sub::PubSub};

use crate::stream_support::{StageSink, StageSource};

/// How many headlines wait for a slow subscriber before its stream drops the oldest.
const BUFFER_SIZE: u32 = 2;

/// Emits what is published to `topic` after the subscription of each materialization.
///
/// A topic cannot slow its publishers down, so the source keeps the two newest headlines for a slow
/// subscriber and drops older ones.
#[must_use]
pub fn headlines(topic: ActorRef<TopicCommand<String>>) -> Source<String, NotUsed> {
  let subscription = PubSub::source(topic, BUFFER_SIZE, OverflowStrategy::DropHead);
  Source::from_graph(GraphFragment::from_stage(StageSource::new(subscription)))
}

/// Publishes each element to `topic`. The end of the stream does not end the topic.
#[must_use]
pub fn publish_to(topic: ActorRef<TopicCommand<String>>) -> Sink<String, NotUsed> {
  Sink::from_graph(GraphFragment::from_stage(StageSink::new(PubSub::sink(topic))))
}

/// Reads the headlines of `topic` into `reader` until [`CloseDesk`] arrives.
///
/// `materializer_of` creates the materializer from the context of the desk, so the stream cannot outlive
/// the desk (`Materializer(context)`).
#[must_use]
pub fn news_desk(
  topic: ActorRef<TopicCommand<String>>,
  reader: Sink<String, NotUsed>,
  materializer_of: fn(&mut dyn ActorContext<CloseDesk>) -> Result<TypedMaterializer, StreamError>,
  output: ActorRef<String>,
) -> Behavior<CloseDesk> {
  Behaviors::setup(move |ctx| {
    let running = materializer_of(ctx)
      .and_then(|materializer| headlines(topic.clone()).run_with(&reader, materializer.stream_materializer()));
    if let Err(error) = running {
      output.tell(format!("the desk did not open: {error}"));
      return Behaviors::stopped();
    }
    output.tell("the desk is open".to_owned());
    let output = output.clone();
    Behaviors::receive_message(move |CloseDesk| {
      output.tell("the desk closes".to_owned());
      Behaviors::stopped()
    })
  })
}

/// Reports how many subscribers a topic has.
#[must_use]
pub fn subscriber_counter(output: ActorRef<String>) -> Behavior<TopicStats> {
  Behaviors::receive_message(move |stats: TopicStats| {
    output.tell(format!("subscribers: {}", stats.local_subscriber_count()));
    Behaviors::same()
  })
}
