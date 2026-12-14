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

use core::any::Any;

use fraktor_actor_typed::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::{
  actor_interop::CompletionStrategy, error::StreamError, operators::OverflowStrategy,
};

use super::{TypedActorRefBackpressureSource, TypedActorRefSource};

/// `SourceStage` builders integrating with typed actors (`ActorSource.scala:24-108`).
pub struct ActorSource;

impl ActorSource {
  /// Creates a `SourceStage` materializing a typed [`ActorRef<T>`] (`ActorSource.actorRef`).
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
  ) -> TypedActorRefSource<T> {
    TypedActorRefSource::new(completion_matcher, failure_matcher, buffer_size, overflow_strategy)
  }

  /// Creates a backpressured `SourceStage` materializing a typed [`ActorRef<T>`]
  /// (`ActorSource.actorRefWithBackpressure`).
  #[must_use]
  pub fn actor_ref_with_backpressure<T: Any + Send + Sync + Clone + 'static, A: Any + Clone + Send + Sync + 'static>(
    ack_to: ActorRef<A>,
    ack_message: A,
    completion_matcher: impl Fn(&T) -> Option<CompletionStrategy> + Send + Sync + 'static,
    failure_matcher: impl Fn(&T) -> Option<StreamError> + Send + Sync + 'static,
  ) -> TypedActorRefBackpressureSource<T, A> {
    TypedActorRefBackpressureSource::new(ack_to, ack_message, completion_matcher, failure_matcher)
  }
}
