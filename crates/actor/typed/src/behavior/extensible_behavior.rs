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
  internal::adapter::actor::TypeMismatchMessage,
};

/// A behavior that handles messages and signals with its own code.
///
/// Mirrors `org.apache.pekko.actor.typed.ExtensibleBehavior`. Wrap one with
/// [`Behavior::from_extensible`]. The returned behavior may be `same`,
/// `unhandled` or a deferred one; the interpreter resolves it.
///
/// Unlike Pekko's `AbstractBehavior`, an `ExtensibleBehavior` receives the
/// actor's [`ActorContext`] per call rather than storing it as a field; a
/// behavior that tries to store `&mut dyn ActorContext<T>` cannot satisfy the
/// `'static` bound of [`Behavior::from_extensible`].
///
/// ```compile_fail
/// use std::sync::Arc;
///
/// use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
/// use fraktor_actor_typed::{
///   behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
///   context::ActorContext,
/// };
///
/// struct StoredContext<'a> {
///   context: &'a mut dyn ActorContext<String>,
/// }
///
/// impl<'a> ExtensibleBehavior<String> for StoredContext<'a> {
///   fn receive(&self, _ctx: &mut dyn ActorContext<String>, _msg: String) -> Result<Behavior<String>, ActorError> {
///     Ok(Behaviors::same())
///   }
///
///   fn receive_signal(
///     &self,
///     _ctx: &mut dyn ActorContext<String>,
///     _signal: &Signal,
///   ) -> Result<Behavior<String>, ActorError> {
///     Ok(Behaviors::same())
///   }
/// }
///
/// fn store_context_in_extensible_behavior(ctx: &mut dyn ActorContext<String>) -> Behavior<String> {
///   Behavior::from_extensible(Arc::new(StoredContext { context: ctx }))
/// }
/// ```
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
    self.receive(ctx, typed)
  }

  /// Handles `signal`, and returns the next behavior.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when signal handling fails.
  fn receive_signal(&self, ctx: &mut dyn ActorContext<T>, signal: &Signal) -> Result<Behavior<T>, ActorError>;
}
