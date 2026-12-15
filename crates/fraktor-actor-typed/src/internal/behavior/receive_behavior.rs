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

//! The behavior that `Behaviors::receive` builds.

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{Behavior, ExtensibleBehavior, PartialReceive, Signal},
  context::ActorContext,
};

/// Handles a message with the given function, which may give it back.
type OnMessage<T> = Box<dyn Fn(&mut dyn ActorContext<T>, T) -> Result<PartialReceive<T>, ActorError> + Send + Sync>;

/// Handles a signal with the given function.
type OnSignal<T> = Box<dyn Fn(&mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError> + Send + Sync>;

/// A behavior that hands each message to a function, and each signal to
/// another one or, without it, leaves every signal unhandled. A message the
/// function gives back is left unhandled.
///
/// Mirrors `BehaviorImpl.ReceiveBehavior` and `ReceiveMessageBehavior`, whose
/// `onSignal` defaults to `unhandledSignal` (`BehaviorImpl.scala:73-76`): a
/// [`Signal::MessageAdaptionFailure`] the behavior leaves unhandled fails it
/// with the cause, so its supervision handles the failure.
pub(crate) struct ReceiveBehavior<T: 'static> {
  on_message: OnMessage<T>,
  on_signal: Option<OnSignal<T>>,
}

impl<T: 'static> ReceiveBehavior<T> {
  pub(crate) fn new(on_message: OnMessage<T>, on_signal: Option<OnSignal<T>>) -> Self {
    Self { on_message, on_signal }
  }

  /// Hands `message` to the function, which may give it back unhandled.
  pub(crate) fn receive_partial(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
  ) -> Result<PartialReceive<T>, ActorError> {
    (self.on_message)(ctx, message)
  }
}

impl<T: 'static> ExtensibleBehavior<T> for ReceiveBehavior<T> {
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    Ok(self.receive_partial(ctx, message)?.into_behavior())
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<T>, signal: &Signal) -> Result<Behavior<T>, ActorError> {
    let next = match &self.on_signal {
      | Some(on_signal) => on_signal(ctx, signal)?,
      | None => Behavior::unhandled(),
    };
    match signal {
      | Signal::MessageAdaptionFailure(failure) if next.is_unhandled() => Err(failure.exception().clone()),
      | _ => Ok(next),
    }
  }
}
