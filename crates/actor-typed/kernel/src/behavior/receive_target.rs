// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The intercepted behavior, seen from `around_receive`.

use core::any::{Any, TypeId};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{error::BehaviorProtocolError, Behavior, PartialReceive, Signal},
  context::ActorContext,
  internal::{
    adapter::carried::CarriedMessage,
    context::erased::{ErasedContextView, RewrapBehaviorFn},
  },
};

/// Moves `value` from `A` to `B` without heap allocation when `A` and `B` are
/// the same concrete type.
fn cast_same_type<A: 'static, B: 'static>(value: A) -> B {
  let mut src = Some(value);
  let mut dst: Option<B> = None;
  if let Some(src_ref) = (&mut src as &mut dyn Any).downcast_mut::<Option<B>>() {
    dst = src_ref.take();
  }
  dst.expect("O equals T")
}

/// Passes a message on to the intercepted behavior.
///
/// Mirrors `BehaviorInterceptor.ReceiveTarget`.
pub struct ReceiveTarget<'a, T: Send + 'static> {
  nested: &'a Behavior<T>,
  rewrap: Option<RewrapBehaviorFn<'a, T>>,
}

impl<'a, T: Send + 'static> ReceiveTarget<'a, T> {
  pub(crate) fn new(nested: &'a Behavior<T>, rewrap: Option<RewrapBehaviorFn<'a, T>>) -> Self {
    Self { nested, rewrap }
  }

  /// Lets the intercepted behavior handle `message`, and returns either the
  /// next behavior or `message` itself when the behavior declines it.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when handling `message` fails, or when
  /// `ctx` provides no erased context view for the other message type.
  ///
  /// # Panics
  ///
  /// Never panics in practice: the only check left is that two message types
  /// with one `TypeId` are the same type.
  pub fn apply<O: 'static>(&self, ctx: &mut dyn ActorContext<O>, message: T) -> Result<PartialReceive<T>, ActorError> {
    let mut slot = Some(message);
    let next = self.apply_in_place(ctx, &mut slot)?;
    Ok(PartialReceive::from_slot(next, slot, |untaken| {
      if let Some(erased) = ctx.as_erased_context() {
        erased.discard(CarriedMessage::new(untaken).into_message());
      }
    }))
  }

  /// Lets the intercepted behavior handle the message in `slot`, as
  /// [`Self::apply`] does. A message that the behavior declines is in `slot`
  /// again.
  pub(crate) fn apply_in_place<O: 'static>(
    &self,
    ctx: &mut dyn ActorContext<O>,
    slot: &mut Option<T>,
  ) -> Result<Behavior<T>, ActorError> {
    if let Some(erased) = ctx.as_erased_context() {
      let mut view =
        ErasedContextView::<T>::with_nested(erased, self.nested, self.rewrap, TypeId::of::<O>() != TypeId::of::<T>());
      return self.nested.interpret_message_in_place(&mut view, slot);
    }
    if TypeId::of::<O>() == TypeId::of::<T>() {
      let nested = (self.nested as &dyn Any).downcast_ref::<Behavior<O>>().expect("O equals T");
      let slot = (slot as &mut dyn Any).downcast_mut::<Option<O>>().expect("O equals T");
      return Ok(cast_same_type(nested.interpret_message_in_place(ctx, slot)?));
    }
    Err(BehaviorProtocolError::MissingErasedContext.into())
  }

  /// Delivers [`Signal::PreRestart`] to the intercepted behavior.
  ///
  /// Mirrors `ReceiveTarget.signalRestart`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when the `PreRestart` handler fails, or when
  /// `ctx` provides no erased context view for the other message type.
  ///
  /// # Panics
  ///
  /// Never panics in practice: the only check left is that two message types
  /// with one `TypeId` are the same type.
  pub fn signal_restart<O: 'static>(&self, ctx: &mut dyn ActorContext<O>) -> Result<Behavior<T>, ActorError> {
    if let Some(erased) = ctx.as_erased_context() {
      let mut view =
        ErasedContextView::<T>::with_nested(erased, self.nested, self.rewrap, TypeId::of::<O>() != TypeId::of::<T>());
      return self.nested.interpret_signal(&mut view, &Signal::PreRestart);
    }
    if TypeId::of::<O>() == TypeId::of::<T>() {
      let nested = (self.nested as &dyn Any).downcast_ref::<Behavior<O>>().expect("O equals T");
      let next = nested.interpret_signal(ctx, &Signal::PreRestart)?;
      return Ok(cast_same_type(next));
    }
    Err(BehaviorProtocolError::MissingErasedContext.into())
  }

  pub(crate) const fn behavior(&self) -> &'a Behavior<T> {
    self.nested
  }
}
