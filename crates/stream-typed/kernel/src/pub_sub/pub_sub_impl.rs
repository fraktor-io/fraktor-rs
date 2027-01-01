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

use super::PubSub;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  pubsub::topic::{Topic, TopicCommand},
};
use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  operators::OverflowStrategy,
  traversal::NotUsed,
};

use crate::actor_source::ActorSource;

impl PubSub {
  /// Creates a [`Source`] that subscribes a fresh actor on each materialization. Messages published before the
  /// topic processes that subscription are not replayed.
  ///
  /// The topic cannot observe downstream demand. The source buffers up to `buffer_size`
  /// messages and applies `overflow_strategy` when full.
  ///
  /// # Panics
  ///
  /// Panics if `overflow_strategy` is [`OverflowStrategy::Backpressure`].
  #[must_use]
  pub fn source<T: Clone + Send + Sync + 'static>(
    topic: ActorRef<TopicCommand<T>>,
    buffer_size: u32,
    overflow_strategy: OverflowStrategy,
  ) -> Source<T, NotUsed> {
    ActorSource::actor_ref(|_| false, |_| None, buffer_size, overflow_strategy).map_materialized_value(
      move |subscriber| {
        topic.tell(Topic::subscribe(subscriber));
        NotUsed
      },
    )
  }

  /// Creates a [`Sink`] that publishes each element without waiting for an acknowledgement. Stream completion
  /// and failure leave the topic running and send no topic command.
  #[must_use]
  pub fn sink<T: Send + 'static>(topic: ActorRef<TopicCommand<T>>) -> Sink<T, NotUsed> {
    Sink::foreach(move |message| topic.tell(Topic::publish(message))).map_materialized_value(|_| NotUsed)
  }
}
