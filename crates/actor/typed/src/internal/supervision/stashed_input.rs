// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Stashed messages and signals held while a supervised actor restarts.

use alloc::boxed::Box;
use core::any::Any;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};

use crate::{
  behavior::{Behavior, PartialReceive, Signal},
  context::ActorContext,
  internal::{adapter::carried::CarriedMessage, behavior::PartialAnyReceive, context::erased::ErasedActorContext},
};

/// An input buffered by `RestartSupervisor` while waiting for children to stop
/// or for a backoff delay to elapse.
pub(crate) enum StashedInput<T: 'static> {
  /// A user message to replay once the actor restarts.
  Message(T),
  /// A non-lifecycle signal (`Terminated` / `ChildFailed` of an unrelated actor).
  Signal(Signal),
  /// A message of another type than `T`, which Pekko's supervisor, a
  /// `BehaviorInterceptor[Any, T]`, also stashes.
  Bypassed(Box<dyn Any + Send>),
}

impl<T: Send + 'static> StashedInput<T> {
  /// Wraps the message or signal for a `Dropped` event, the way a typed actor
  /// sends a message through the kernel.
  pub(crate) fn into_dropped_message(self) -> Message {
    match self {
      | Self::Message(message) => CarriedMessage::new(message).into_message(),
      | Self::Signal(signal) => CarriedMessage::new(signal).into_message(),
      | Self::Bypassed(message) => CarriedMessage::new(message).into_message(),
    }
  }

  /// Lets `behavior` handle this input, and returns what it answered:
  /// `unhandled` once the context has recorded an input left unhandled.
  ///
  /// Mirrors the interpretation of one message in
  /// `StashBufferImpl.interpretUnstashedMessages`
  /// (`StashBufferImpl.scala:204-221`). A signal left unhandled is not
  /// recorded, as `ActorAdapter.unhandled` leaves it out
  /// (`ActorAdapter.scala:224-231`).
  pub(crate) fn interpret(
    self,
    ctx: &mut dyn ActorContext<T>,
    behavior: &Behavior<T>,
  ) -> Result<Behavior<T>, ActorError> {
    let next = match self {
      | Self::Signal(signal) => return behavior.interpret_signal(ctx, &signal),
      | Self::Message(message) => match behavior.interpret_message(ctx, message)? {
        | PartialReceive::Handled(next) => next,
        | PartialReceive::Unhandled(message) => {
          ctx.on_unhandled(message);
          return Ok(Behavior::unhandled());
        },
      },
      | Self::Bypassed(message) => match behavior.interpret_any_message_partial(ctx, message)? {
        | PartialAnyReceive::Handled(next) => next,
        | PartialAnyReceive::Unhandled(message) => {
          erased(ctx).on_unhandled(message);
          return Ok(Behavior::unhandled());
        },
      },
    };
    if next.is_unhandled() {
      ctx.on_unhandled_empty();
    }
    Ok(next)
  }

  /// Sends this input, which the stopped actor will not handle, to the dead
  /// letters.
  ///
  /// Mirrors `StashBufferImpl.unstashRestToDeadLetters`
  /// (`StashBufferImpl.scala:251-257`), which sends signals too.
  pub(crate) fn send_to_dead_letters(self, ctx: &mut dyn ActorContext<T>) {
    match self {
      | Self::Message(message) => ctx.send_to_dead_letters(message),
      | Self::Signal(signal) => erased(ctx).send_to_dead_letters(Box::new(signal)),
      | Self::Bypassed(message) => erased(ctx).send_to_dead_letters(message),
    }
  }
}

/// The context as one that takes an input of any type.
fn erased<T: 'static>(ctx: &mut dyn ActorContext<T>) -> &mut dyn ErasedActorContext {
  ctx.as_erased_context().expect("ActorContext must support erased context view for a stashed input of another type")
}
