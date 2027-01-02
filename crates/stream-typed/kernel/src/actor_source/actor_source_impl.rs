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

use fraktor_actor_kernel::kernel::UserValue;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, adapter::classic::ClassicActorRefOps};
use fraktor_stream_kernel::kernel::{
  actor_interop::{CompletionMatcher, CompletionStrategy, FailureMatcher, StageMessage, StageTarget},
  dsl::Source,
  error::StreamError,
  operators::OverflowStrategy,
};

use crate::classic_target::ClassicTarget;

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
    let completion = completion_of(move |message| completion_matcher(message).then_some(CompletionStrategy::Draining));
    Source::actor_ref(completion, failure_of(failure_matcher), buffer_size, overflow_strategy)
      .map_materialized_value(|actor| actor.to_typed::<T>())
  }

  /// Creates a [`Source`] that materializes a typed [`ActorRef<T>`] and sends `ack_message` to `ack_to` for
  /// each element it has emitted (`ActorSource.actorRefWithBackpressure`).
  ///
  /// # Panics
  ///
  /// Panics if no classic actor is behind `ack_to`, as `toClassic` throws in Pekko
  /// (`ActorRefAdapter.scala:60-68`).
  #[must_use]
  pub fn actor_ref_with_backpressure<T: Any + Send + Sync + Clone + 'static, A: Any + Clone + Send + Sync + 'static>(
    ack_to: ActorRef<A>,
    ack_message: A,
    completion_matcher: impl Fn(&T) -> Option<CompletionStrategy> + Send + Sync + 'static,
    failure_matcher: impl Fn(&T) -> Option<StreamError> + Send + Sync + 'static,
  ) -> Source<T, ActorRef<T>> {
    // The conversion of `ack_to` may panic, and so may the drop of each value that it unwinds through.
    let ack_message = UserValue::new(ack_message);
    let completion_matcher = UserValue::new(completion_matcher);
    let failure_matcher = UserValue::new(failure_matcher);
    let ack_to = ClassicTarget::of(ack_to);
    let target = StageTarget::from(ack_to.classic().clone());
    let ack = StageMessage::made_by(move || ack_to.message(ack_message.clone()));
    let completion = completion_of(completion_matcher.into_inner());
    let failure = failure_of(failure_matcher.into_inner());
    Source::actor_ref_with_ack(Some(target), ack, completion, failure)
      .map_materialized_value(|actor| actor.to_typed::<T>())
  }
}

fn completion_of<T: Any>(
  matcher: impl Fn(&T) -> Option<CompletionStrategy> + Send + Sync + 'static,
) -> CompletionMatcher {
  CompletionMatcher::new(move |message| message.downcast_ref::<T>().and_then(&matcher))
}

fn failure_of<T: Any>(matcher: impl Fn(&T) -> Option<StreamError> + Send + Sync + 'static) -> FailureMatcher {
  FailureMatcher::new(move |message| message.downcast_ref::<T>().and_then(&matcher))
}
