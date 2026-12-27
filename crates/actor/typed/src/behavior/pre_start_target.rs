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

//! The intercepted behavior, seen from `around_start`.

use alloc::boxed::Box;
use core::any::{Any, TypeId};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{error::BehaviorProtocolError, Behavior},
  context::ActorContext,
  internal::context::erased::{ErasedContextView, RewrapBehaviorFn},
};

/// Starts the intercepted behavior on behalf of an interceptor.
///
/// Mirrors `BehaviorInterceptor.PreStartTarget`.
pub struct PreStartTarget<'a, T: Send + 'static> {
  nested: &'a Behavior<T>,
  rewrap: Option<RewrapBehaviorFn<'a, T>>,
}

impl<'a, T: Send + 'static> PreStartTarget<'a, T> {
  pub(crate) fn new(nested: &'a Behavior<T>, rewrap: Option<RewrapBehaviorFn<'a, T>>) -> Self {
    Self { nested, rewrap }
  }

  /// Starts the intercepted behavior, and returns the started behavior.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when starting the nested behavior fails, or when
  /// `ctx` provides no erased context view for the other message type.
  ///
  /// # Panics
  ///
  /// Never panics in practice: the only check left is that two message types
  /// with one `TypeId` are the same type.
  pub fn start<O: 'static>(&self, ctx: &mut dyn ActorContext<O>) -> Result<Behavior<T>, ActorError> {
    if let Some(erased) = ctx.as_erased_context() {
      let mut view =
        ErasedContextView::<T>::with_nested(erased, self.nested, self.rewrap, TypeId::of::<O>() != TypeId::of::<T>());
      return self.nested.clone().start(&mut view);
    }
    if TypeId::of::<O>() == TypeId::of::<T>() {
      let nested: Behavior<O> =
        *(Box::new(self.nested.clone()) as Box<dyn Any>).downcast::<Behavior<O>>().expect("O equals T");
      let started = nested.start(ctx)?;
      return Ok(*(Box::new(started) as Box<dyn Any>).downcast::<Behavior<T>>().expect("O equals T"));
    }
    Err(BehaviorProtocolError::MissingErasedContext.into())
  }
}
