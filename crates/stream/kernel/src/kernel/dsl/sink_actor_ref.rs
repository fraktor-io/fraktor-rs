// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `Sink.actorRef` and `Sink.actorRefWithBackpressure` (`Sink.scala:619-698`).

use core::any::Any;

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};

use super::Sink;
use crate::kernel::{
  actor_interop::{ActorRefBackpressureSink, ActorRefSink, StageMessage, StageTarget},
  error::StreamError,
  traversal::NotUsed,
};

impl<In: Any + Send + Sync> Sink<In, NotUsed> {
  /// Creates a sink that sends each element to `target`, and then `on_complete_message` or the message
  /// that `on_failure_message` returns (`Sink.actorRef`, `Sink.scala:619-620`).
  ///
  /// `target` gives no backpressure signal, so its mailbox grows when it is slower than the stream.
  /// The stream is cancelled when `target` terminates.
  #[must_use]
  pub fn actor_ref(
    target: ActorRef,
    on_complete_message: Message,
    on_failure_message: impl Fn(StreamError) -> Message + Send + Sync + 'static,
  ) -> Self {
    Self::from_stage(ActorRefSink::<In>::new(target, on_complete_message, on_failure_message))
  }

  /// Creates the sink of [`Self::actor_ref`] for a target whose protocol is `In`: the stream watches
  /// `target`, and `tell` sends it every element and terminal message.
  ///
  /// The typed `ActorSink.actorRef` of Pekko needs no such builder (`ActorSink.scala:43-44`), because
  /// its typed and classic references send the same object. Here only the typed reference knows how to
  /// put its messages in an envelope.
  #[must_use]
  pub fn actor_ref_with_delivery(
    target: impl Into<StageTarget>,
    tell: impl Fn(In) + Send + Sync + 'static,
    on_complete_message: In,
    on_failure_message: impl Fn(StreamError) -> In + Send + Sync + 'static,
  ) -> Self
  where
    In: Clone,
  {
    Self::from_stage(ActorRefSink::<In>::with_delivery(target, tell, on_complete_message, on_failure_message))
  }

  /// Creates a sink that sends `on_init_message` to `target`, and an element for each acknowledgement
  /// it gets back (`Sink.actorRefWithBackpressure`, `Sink.scala:672-678,693-698`).
  ///
  /// An `ack_message` of `None` takes any message as an acknowledgement. The stream is cancelled when
  /// `target` terminates.
  #[must_use]
  pub fn actor_ref_with_backpressure<A: Any + PartialEq + Send + Sync>(
    target: ActorRef,
    on_init_message: Message,
    ack_message: Option<A>,
    on_complete_message: Message,
    on_failure_message: impl Fn(StreamError) -> Message + Send + Sync + 'static,
  ) -> Self {
    Self::actor_ref_with_ack(
      target,
      |_acks, element| Message::new(element),
      move |_acks| on_init_message.clone(),
      ack_message,
      on_complete_message,
      on_failure_message,
    )
  }

  /// Creates the sink of [`Self::actor_ref_with_backpressure`] whose messages are made by
  /// `message_adapter` and `on_init_message`; both get the actor that expects the acknowledgements
  /// (`Sink.actorRefWithAck`, `Sink.scala:643-657`).
  ///
  /// It is `private[pekko]` in Pekko, where the typed `ActorSink` calls it (`ActorSink.scala:73-79`).
  /// Here it is public, because that caller is another crate.
  #[must_use]
  pub fn actor_ref_with_ack<A: Any + PartialEq + Send + Sync>(
    target: impl Into<StageTarget>,
    message_adapter: impl Fn(&ActorRef, In) -> Message + Send + Sync + 'static,
    on_init_message: impl Fn(&ActorRef) -> Message + Send + Sync + 'static,
    ack_message: Option<A>,
    on_complete_message: impl Into<StageMessage>,
    on_failure_message: impl Fn(StreamError) -> Message + Send + Sync + 'static,
  ) -> Self {
    Self::from_stage(ActorRefBackpressureSink::<In>::new(
      target,
      message_adapter,
      on_init_message,
      ack_message,
      on_complete_message,
      on_failure_message,
    ))
  }
}
