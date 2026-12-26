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
use core::any::{self, Any, TypeId};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{Behavior, ExtensibleBehavior, PartialReceive, Signal},
  context::ActorContext,
  internal::adapter::actor::TypeMismatchMessage,
};

/// Handles the message in the slot with the given function, which puts it back
/// into the slot when it does not take it.
type OnMessage<T> =
  Box<dyn Fn(&mut dyn ActorContext<T>, &mut Option<T>) -> Result<Behavior<T>, ActorError> + Send + Sync>;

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
  /// Hands every message to `on_message`, which takes it for good.
  pub(crate) fn total(
    on_message: impl Fn(&mut dyn ActorContext<T>, T) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
    on_signal: Option<OnSignal<T>>,
  ) -> Self {
    let on_message = move |ctx: &mut dyn ActorContext<T>, slot: &mut Option<T>| on_message(ctx, Self::take(slot));
    Self { on_message: Box::new(on_message), on_signal }
  }

  /// Hands every message to `on_message`, which may give it back unhandled.
  pub(crate) fn partial(
    on_message: impl Fn(&mut dyn ActorContext<T>, T) -> Result<PartialReceive<T>, ActorError> + Send + Sync + 'static,
  ) -> Self {
    let on_message = move |ctx: &mut dyn ActorContext<T>, slot: &mut Option<T>| {
      Ok(on_message(ctx, Self::take(slot))?.into_behavior_returning(slot))
    };
    Self { on_message: Box::new(on_message), on_signal: None }
  }

  /// Takes the message that the interpreter has put into `slot`.
  fn take(slot: &mut Option<T>) -> T {
    slot.take().expect("a behavior is handed a message")
  }

  /// Hands the message in `slot` to the function. A message that the function
  /// gives back is in `slot` again, and the answer is `unhandled`.
  pub(crate) fn receive_in_place(
    &self,
    ctx: &mut dyn ActorContext<T>,
    slot: &mut Option<T>,
  ) -> Result<Behavior<T>, ActorError> {
    (self.on_message)(ctx, slot)
  }

  /// Downcasts a type-erased `message` to `T` and hands it to the function,
  /// returning any declined payload without collapsing it to `unhandled`.
  pub(crate) fn receive_any_partial(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: Box<dyn Any + Send>,
  ) -> Result<PartialReceive<T>, ActorError>
  where
    T: Send + 'static,
  {
    let message = match message.downcast::<TypeMismatchMessage>() {
      | Ok(mismatch) => return Err(mismatch.into_error()),
      | Err(message) => message,
    };
    let typed = if TypeId::of::<T>() == TypeId::of::<Box<dyn Any + Send>>() {
      let wrapped: Box<dyn Any + Send> = Box::new(message);
      *wrapped.downcast::<T>().expect("T is Box<dyn Any + Send>")
    } else {
      match message.downcast::<T>() {
        | Ok(typed) => *typed,
        | Err(_) => {
          panic!("a typed behavior expecting {} received a message of an incompatible type", any::type_name::<T>())
        },
      }
    };
    let mut slot = Some(typed);
    let next = self.receive_in_place(ctx, &mut slot)?;
    Ok(PartialReceive::from_slot(next, slot))
  }
}

impl<T: 'static> ExtensibleBehavior<T> for ReceiveBehavior<T> {
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    self.receive_in_place(ctx, &mut Some(message))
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
