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

use alloc::{boxed::Box, sync::Arc};
use core::{any::Any, marker::PhantomData};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, UserValue};
use fraktor_actor_port::PanicPayload;

use crate::{
  behavior::{Behavior, ExtensibleBehavior, PartialReceive, Signal},
  context::ActorContext,
  internal::{adapter::actor::TypeMismatchMessage, behavior::ErasedReceiveBehavior},
};

/// A behavior that hands each message to a function, and each signal to
/// another one or, without it, leaves every signal unhandled. A message the
/// function gives back is left unhandled.
///
/// Stores both handler closures inline so `Behavior::receive` allocates a
/// single `Arc<dyn ErasedReceiveBehavior<T>>` with no inner `Box` indirection.
///
/// Mirrors `BehaviorImpl.ReceiveBehavior` and `ReceiveMessageBehavior`, whose
/// `onSignal` defaults to `unhandledSignal` (`BehaviorImpl.scala:73-76`): a
/// [`Signal::MessageAdaptionFailure`] the behavior leaves unhandled fails it
/// with the cause, so its supervision handles the failure.
pub(crate) struct ReceiveBehavior<T: 'static, F, G> {
  on_message: UserValue<F>,
  on_signal: UserValue<Option<G>>,
  _message: PhantomData<fn(T)>,
}

impl<T: 'static, F, G> ReceiveBehavior<T, F, G>
where
  F: Fn(&mut dyn ActorContext<T>, &mut Option<T>) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  G: Fn(&mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
{
  /// Builds a receive behavior directly from an in-place message handler and
  /// an optional signal handler.
  pub(crate) const fn new(on_message: F, on_signal: Option<G>) -> Self {
    Self { on_message: UserValue::new(on_message), on_signal: UserValue::new(on_signal), _message: PhantomData }
  }
}

impl<T: 'static> ReceiveBehavior<T, (), ()> {
  /// Hands every message to `on_message`, which takes it for good.
  pub(crate) fn total<F, G>(on_message: F, on_signal: Option<G>) -> Arc<dyn ErasedReceiveBehavior<T>>
  where
    F: Fn(&mut dyn ActorContext<T>, T) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
    G: Fn(&mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  {
    Arc::new(ReceiveBehavior::new(
      move |ctx: &mut dyn ActorContext<T>, slot: &mut Option<T>| on_message(ctx, Self::take(slot)),
      on_signal,
    ))
  }

  /// Keeps itself for every message, which it leaves to the interpreter.
  pub(crate) fn signals_only<G>(on_signal: G) -> Arc<dyn ErasedReceiveBehavior<T>>
  where
    G: Fn(&mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  {
    Arc::new(ReceiveBehavior::new(
      |_: &mut dyn ActorContext<T>, _: &mut Option<T>| Ok(Behavior::same()),
      Some(on_signal),
    ))
  }

  /// Hands every message to `on_message`, which may give it back unhandled.
  pub(crate) fn partial<F>(on_message: F) -> Arc<dyn ErasedReceiveBehavior<T>>
  where
    F: Fn(&mut dyn ActorContext<T>, T) -> Result<PartialReceive<T>, ActorError> + Send + Sync + 'static,
  {
    let signal = None::<fn(&mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError>>;
    Arc::new(ReceiveBehavior::new(
      move |ctx: &mut dyn ActorContext<T>, slot: &mut Option<T>| {
        Ok(on_message(ctx, Self::take(slot))?.into_behavior_returning(slot))
      },
      signal,
    ))
  }

  /// Takes the message that the interpreter has put into `slot`.
  #[inline]
  fn take(slot: &mut Option<T>) -> T {
    slot.take().expect("a behavior is handed a message")
  }
}

impl<T: 'static, F, G> ErasedReceiveBehavior<T> for ReceiveBehavior<T, F, G>
where
  F: Fn(&mut dyn ActorContext<T>, &mut Option<T>) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  G: Fn(&mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
{
  fn receive_in_place(&self, ctx: &mut dyn ActorContext<T>, slot: &mut Option<T>) -> Result<Behavior<T>, ActorError> {
    (self.on_message)(ctx, slot)
  }

  fn receive_any_partial(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: Box<dyn Any + Send>,
  ) -> Result<PartialReceive<T>, ActorError> {
    let typed = TypeMismatchMessage::typed_message::<T>(message)?;
    let mut slot = Some(typed);
    let next = self.receive_in_place(ctx, &mut slot)?;
    Ok(PartialReceive::from_slot(next, slot, |untaken| ctx.discard_message(untaken)))
  }

  fn release(self: Arc<Self>, lost: &mut dyn FnMut(PanicPayload)) {
    if let Some(Self { on_message, on_signal, .. }) = Arc::into_inner(self) {
      on_message.release(lost);
      on_signal.release(lost);
    }
  }
}

impl<T: 'static, F, G> ExtensibleBehavior<T> for ReceiveBehavior<T, F, G>
where
  F: Fn(&mut dyn ActorContext<T>, &mut Option<T>) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  G: Fn(&mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
{
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    self.receive_in_place(ctx, &mut Some(message))
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<T>, signal: &Signal) -> Result<Behavior<T>, ActorError> {
    let next = match &*self.on_signal {
      | Some(on_signal) => on_signal(ctx, signal)?,
      | None => Behavior::unhandled(),
    };
    match signal {
      | Signal::MessageAdaptionFailure(failure) if next.is_unhandled() => Err(failure.exception().clone()),
      | _ => Ok(next),
    }
  }
}
