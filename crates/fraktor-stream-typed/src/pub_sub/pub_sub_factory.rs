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

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  pubsub::topic::{Topic, TopicCommand},
};
use fraktor_stream_kernel::kernel::operators::OverflowStrategy;

use super::{TopicSink, TopicSource};
use crate::{actor_sink::ActorSink, actor_source::ActorSource};

/// Connects streams to a typed topic (Pekko `PubSub.scala`).
pub struct PubSub;

impl PubSub {
  /// Subscribes a fresh actor on each materialization. Messages published before the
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
  ) -> TopicSource<T> {
    let source = ActorSource::actor_ref(|_| false, |_| None, buffer_size, overflow_strategy);
    TopicSource { topic, source }
  }

  /// Publishes each element without waiting for an acknowledgement. Stream completion
  /// and failure leave the topic running and send no topic command.
  #[must_use]
  pub fn sink<T: Send + 'static>(topic: ActorRef<TopicCommand<T>>) -> TopicSink<T> {
    TopicSink { sink: ActorSink::tell_each(topic, Topic::publish) }
  }
}
