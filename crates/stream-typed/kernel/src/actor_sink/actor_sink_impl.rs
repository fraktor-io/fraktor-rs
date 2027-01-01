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

use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, adapter::classic::ClassicActorRefOps};
use fraktor_stream_kernel::kernel::{actor_interop::StageTarget, dsl::Sink, error::StreamError, traversal::NotUsed};

use crate::typed_delivery_actor::TypedDeliveryActor;

impl ActorSink {
  /// Creates a [`Sink`] sending stream elements to `target` without backpressure
  /// (`ActorSink.actorRef`).
  ///
  /// A `target` without a classic reference fails the materialization, as `toClassic` refuses it in
  /// Pekko (`ActorRefAdapter.scala:60-68`).
  #[must_use]
  pub fn actor_ref<T: Any + Clone + Send + Sync + 'static>(
    target: ActorRef<T>,
    on_complete_message: T,
    on_failure_message: impl Fn(StreamError) -> T + Send + Sync + 'static,
  ) -> Sink<T, NotUsed> {
    let classic = target.classic_ref().map_or_else(
      || {
        StageTarget::per_materialization(|_cx| {
          Err(StreamError::from_message("ActorSink requires a target with a classic actor address"))
        })
      },
      StageTarget::from,
    );
    Sink::actor_ref_with_delivery(classic, move |message| target.tell(message), on_complete_message, on_failure_message)
  }

  /// Creates a backpressured [`Sink`] sending init, adapted elements, and terminal messages to
  /// `target` (`ActorSink.actorRefWithBackpressure`).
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
    Sink::actor_ref_with_ack(
      TypedDeliveryActor::stage_target(target),
      move |acks, element| Message::new(message_adapter(acks.to_typed::<A>(), element)),
      move |acks| Message::new(on_init_message(acks.to_typed::<A>())),
      ack_message,
      Message::new(on_complete_message),
      move |error| Message::new(on_failure_message(error)),
    )
  }
}
