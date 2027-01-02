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

//! Typed `ActorSink` builders (`ActorSink.scala:24-114`).

use super::ActorSink;
use core::any::Any;

use fraktor_actor_kernel::kernel::UserValue;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, adapter::classic::ClassicActorRefOps};
use fraktor_stream_kernel::kernel::{actor_interop::StageMessage, dsl::Sink, error::StreamError, traversal::NotUsed};

use crate::classic_target::ClassicTarget;

impl ActorSink {
  /// Creates a [`Sink`] sending stream elements to `target` without backpressure
  /// (`ActorSink.actorRef`).
  ///
  /// # Panics
  ///
  /// Panics if no classic actor is behind `target`, as `toClassic` throws in Pekko
  /// (`ActorRefAdapter.scala:60-68`).
  #[must_use]
  pub fn actor_ref<T: Any + Clone + Send + Sync + 'static>(
    target: ActorRef<T>,
    on_complete_message: T,
    on_failure_message: impl Fn(StreamError) -> T + Send + Sync + 'static,
  ) -> Sink<T, NotUsed> {
    // The conversion of the target may panic, and so may the drop of each value that it unwinds through.
    let on_complete_message = UserValue::new(on_complete_message);
    let on_failure_message = UserValue::new(on_failure_message);
    let target = ClassicTarget::of(target);
    Sink::actor_ref_with_delivery(
      target.classic().clone(),
      move |message| target.tell(message),
      on_complete_message.into_inner(),
      on_failure_message.into_inner(),
    )
  }

  /// Creates a backpressured [`Sink`] sending init, adapted elements, and terminal messages to
  /// `target` (`ActorSink.actorRefWithBackpressure`).
  ///
  /// The stage watches `target` itself, and sends it every message from its own stage actor.
  ///
  /// # Panics
  ///
  /// Panics if no classic actor is behind `target`, as `toClassic` throws in Pekko
  /// (`ActorRefAdapter.scala:60-68`).
  #[must_use]
  pub fn actor_ref_with_backpressure<
    T: Any + Send + Sync + 'static,
    M: Any + Clone + Send + Sync + 'static,
    A: Any + Clone + PartialEq + Send + Sync + 'static,
  >(
    target: ActorRef<M>,
    message_adapter: impl Fn(ActorRef<A>, T) -> M + Send + Sync + 'static,
    on_init_message: impl Fn(ActorRef<A>) -> M + Send + Sync + 'static,
    ack_message: Option<A>,
    on_complete_message: M,
    on_failure_message: impl Fn(StreamError) -> M + Send + Sync + 'static,
  ) -> Sink<T, NotUsed> {
    // The conversion of the target may panic, and so may the drop of each value that it unwinds through.
    let message_adapter = UserValue::new(message_adapter);
    let on_init_message = UserValue::new(on_init_message);
    let ack_message = UserValue::new(ack_message);
    let on_complete_message = UserValue::new(on_complete_message);
    let on_failure_message = UserValue::new(on_failure_message);
    let target = ClassicTarget::of(target);
    let (elements, init, complete, failure) = (target.clone(), target.clone(), target.clone(), target.clone());
    Sink::actor_ref_with_ack(
      target.classic().clone(),
      move |acks, element| elements.message(message_adapter(acks.to_typed::<A>(), element)),
      move |acks| init.message(on_init_message(acks.to_typed::<A>())),
      ack_message.into_inner(),
      StageMessage::made_by(move || complete.message(on_complete_message.clone())),
      move |error| failure.message(on_failure_message(error)),
    )
  }
}
