// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed `ActorSource` builders (`ActorSource.scala:24-108`).

use super::ActorSource;
use core::any::Any;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::{
  actor_interop::CompletionStrategy, dsl::Source, error::StreamError, graph_ops::GraphFragment,
  operators::OverflowStrategy,
};

use super::{TypedActorRefBackpressureSource, TypedActorRefSource};

impl ActorSource {
  /// Creates a [`Source`] that emits the messages sent to the typed [`ActorRef<T>`] it materializes
  /// (`ActorSource.actorRef`).
  ///
  /// # Panics
  ///
  /// Panics if `overflow_strategy` is [`OverflowStrategy::Backpressure`].
  #[must_use]
  pub fn actor_ref<T: Any + Send + Sync + Clone + 'static>(
    completion_matcher: impl Fn(&T) -> bool + Send + Sync + 'static,
    failure_matcher: impl Fn(&T) -> Option<StreamError> + Send + Sync + 'static,
    buffer_size: u32,
    overflow_strategy: OverflowStrategy,
  ) -> Source<T, ActorRef<T>> {
    let stage = TypedActorRefSource::new(completion_matcher, failure_matcher, buffer_size, overflow_strategy);
    Source::from_graph(GraphFragment::from_stage(stage))
  }

  /// Creates a [`Source`] that materializes a typed [`ActorRef<T>`] and sends `ack_message` to `ack_to` for
  /// each element it has emitted (`ActorSource.actorRefWithBackpressure`).
  #[must_use]
  pub fn actor_ref_with_backpressure<T: Any + Send + Sync + Clone + 'static, A: Any + Clone + Send + Sync + 'static>(
    ack_to: ActorRef<A>,
    ack_message: A,
    completion_matcher: impl Fn(&T) -> Option<CompletionStrategy> + Send + Sync + 'static,
    failure_matcher: impl Fn(&T) -> Option<StreamError> + Send + Sync + 'static,
  ) -> Source<T, ActorRef<T>> {
    let stage = TypedActorRefBackpressureSource::new(ack_to, ack_message, completion_matcher, failure_matcher);
    Source::from_graph(GraphFragment::from_stage(stage))
  }
}
