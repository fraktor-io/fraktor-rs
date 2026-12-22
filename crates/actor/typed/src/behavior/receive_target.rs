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

use alloc::boxed::Box;
use core::any::{Any, TypeId};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{Behavior, PartialReceive, Signal},
  context::ActorContext,
  internal::context::erased::{ErasedContextView, RewrapBehaviorFn},
};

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
  /// Returns [`ActorError`] when handling `message` fails.
  ///
  /// # Panics
  ///
  /// Panics when `ctx` does not provide an erased context view.
  pub fn apply<O: 'static>(&self, ctx: &mut dyn ActorContext<O>, message: T) -> Result<PartialReceive<T>, ActorError> {
    if let Some(erased) = ctx.as_erased_context() {
      let mut view =
        ErasedContextView::<T>::with_nested(erased, self.nested, self.rewrap, TypeId::of::<O>() != TypeId::of::<T>());
      return self.nested.interpret_message(&mut view, message);
    }
    if TypeId::of::<O>() == TypeId::of::<T>() {
      let nested: Behavior<O> =
        *(Box::new(self.nested.clone()) as Box<dyn Any>).downcast::<Behavior<O>>().expect("O equals T");
      let message_o: O = *(Box::new(message) as Box<dyn Any>).downcast::<O>().expect("O equals T");
      let next = nested.interpret_message(ctx, message_o)?;
      return Ok(*(Box::new(next) as Box<dyn Any>).downcast::<PartialReceive<T>>().expect("O equals T"));
    }
    panic!("ActorContext must support erased context view for heterogeneous interception");
  }

  /// Delivers [`Signal::PreRestart`] to the intercepted behavior.
  ///
  /// Mirrors `ReceiveTarget.signalRestart`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when the `PreRestart` handler fails.
  ///
  /// # Panics
  ///
  /// Panics when `ctx` does not provide an erased context view.
  pub fn signal_restart<O: 'static>(&self, ctx: &mut dyn ActorContext<O>) -> Result<Behavior<T>, ActorError> {
    if let Some(erased) = ctx.as_erased_context() {
      let mut view =
        ErasedContextView::<T>::with_nested(erased, self.nested, self.rewrap, TypeId::of::<O>() != TypeId::of::<T>());
      return self.nested.interpret_signal(&mut view, &Signal::PreRestart);
    }
    if TypeId::of::<O>() == TypeId::of::<T>() {
      let nested: Behavior<O> =
        *(Box::new(self.nested.clone()) as Box<dyn Any>).downcast::<Behavior<O>>().expect("O equals T");
      let next = nested.interpret_signal(ctx, &Signal::PreRestart)?;
      return Ok(*(Box::new(next) as Box<dyn Any>).downcast::<Behavior<T>>().expect("O equals T"));
    }
    panic!("ActorContext must support erased context view for heterogeneous interception");
  }

  pub(crate) const fn behavior(&self) -> &'a Behavior<T> {
    self.nested
  }
}
