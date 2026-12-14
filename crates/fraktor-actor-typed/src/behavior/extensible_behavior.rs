// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A behavior that handles its inputs itself.

use alloc::boxed::Box;
use core::any::{self, Any, TypeId};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{Behavior, Signal},
  context::ActorContext,
};

/// A behavior that handles messages and signals with its own code.
///
/// Mirrors `org.apache.pekko.actor.typed.ExtensibleBehavior`. Wrap one with
/// [`Behavior::from_extensible`]. The returned behavior may be `same`,
/// `unhandled` or a deferred one; the interpreter resolves it.
pub trait ExtensibleBehavior<T: 'static>: Send + Sync {
  /// Handles `message`, and returns the next behavior.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when message handling fails.
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError>;

  /// Handles a type-erased message delivered through
  /// [`ActorRef::unsafe_upcast`](crate::actor_ref::ActorRef::unsafe_upcast).
  ///
  /// The default downcasts `message` to `T` (or forwards it boxed when `T` is
  /// `Box<dyn Any + Send>`) and delegates to [`Self::receive`].
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when message handling fails.
  ///
  /// # Panics
  ///
  /// Panics when `message` is not of type `T`.
  fn receive_any(&self, ctx: &mut dyn ActorContext<T>, message: Box<dyn Any + Send>) -> Result<Behavior<T>, ActorError>
  where
    T: Send + 'static,
  {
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
    self.receive(ctx, typed)
  }

  /// Handles `signal`, and returns the next behavior.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when signal handling fails.
  fn receive_signal(&self, ctx: &mut dyn ActorContext<T>, signal: &Signal) -> Result<Behavior<T>, ActorError>;
}
