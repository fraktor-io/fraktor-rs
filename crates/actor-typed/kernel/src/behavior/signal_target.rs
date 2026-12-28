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

//! The intercepted behavior, seen from `around_signal`.

use alloc::boxed::Box;
use core::any::{Any, TypeId};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{error::BehaviorProtocolError, Behavior, Signal},
  context::ActorContext,
  internal::context::erased::{ErasedContextView, RewrapBehaviorFn},
};

/// Passes a signal on to the intercepted behavior.
///
/// Mirrors `BehaviorInterceptor.SignalTarget`.
pub struct SignalTarget<'a, T: Send + 'static> {
  nested: &'a Behavior<T>,
  rewrap: Option<RewrapBehaviorFn<'a, T>>,
}

impl<'a, T: Send + 'static> SignalTarget<'a, T> {
  pub(crate) fn new(nested: &'a Behavior<T>, rewrap: Option<RewrapBehaviorFn<'a, T>>) -> Self {
    Self { nested, rewrap }
  }

  /// Lets the intercepted behavior handle `signal`, and returns its next
  /// behavior.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when handling `signal` fails, or when
  /// `ctx` provides no erased context view for the other message type.
  ///
  /// # Panics
  ///
  /// Never panics in practice: the only check left is that two message types
  /// with one `TypeId` are the same type.
  pub fn apply<O: 'static>(&self, ctx: &mut dyn ActorContext<O>, signal: &Signal) -> Result<Behavior<T>, ActorError> {
    if let Some(erased) = ctx.as_erased_context() {
      let mut view =
        ErasedContextView::<T>::with_nested(erased, self.nested, self.rewrap, TypeId::of::<O>() != TypeId::of::<T>());
      return self.nested.interpret_signal(&mut view, signal);
    }
    if TypeId::of::<O>() == TypeId::of::<T>() {
      let nested: Behavior<O> =
        *(Box::new(self.nested.clone()) as Box<dyn Any>).downcast::<Behavior<O>>().expect("O equals T");
      let next = nested.interpret_signal(ctx, signal)?;
      return Ok(*(Box::new(next) as Box<dyn Any>).downcast::<Behavior<T>>().expect("O equals T"));
    }
    Err(BehaviorProtocolError::MissingErasedContext.into())
  }

  pub(crate) const fn behavior(&self) -> &'a Behavior<T> {
    self.nested
  }
}
