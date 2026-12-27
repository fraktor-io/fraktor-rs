// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal marker carrying a type-mismatched raw message delivered to
//! `ActorAdapter::receive`.

use alloc::{boxed::Box, format};
use core::any::{type_name, Any, TypeId};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};

use crate::behavior::error::BehaviorProtocolError;

/// Carries a raw message whose type does not match a typed actor's protocol
/// `T`, so `Behaviors::ignore` ignores it, `Behaviors::empty` leaves it
/// unhandled (`Behavior.scala:307-308, 315-316`), group routers can still
/// recognize matching receptionist [`Listing`] updates, and receiving behaviors
/// fail inside message handling (under supervision) without converting it to
/// `Signal::MessageAdaptionFailure` (`ActorAdapter.scala:119-121`).
pub(crate) struct TypeMismatchMessage {
  message: Message,
}

impl TypeMismatchMessage {
  pub(crate) const fn new(message: Message) -> Self {
    Self { message }
  }

  pub(crate) const fn message(&self) -> &Message {
    &self.message
  }

  /// Returns the raw message.
  pub(crate) fn into_message(self) -> Message {
    self.message
  }

  pub(crate) fn downcast_ref<M: Any + Send + Sync + 'static>(&self) -> Option<&M> {
    self.message.downcast_ref::<M>()
  }

  /// Takes the message of type `T` out of `message`, the input of a behavior
  /// that handles `T`. A `T` that is itself a box takes `message` as it is.
  ///
  /// # Errors
  ///
  /// Returns [`Self::into_error`] for this marker, and
  /// [`BehaviorProtocolError::IncompatibleMessage`] for a message of another
  /// type, where Pekko's cast throws a `ClassCastException`.
  pub(crate) fn typed_message<T: 'static>(message: Box<dyn Any + Send>) -> Result<T, ActorError> {
    let message = match message.downcast::<Self>() {
      | Ok(mismatch) => return Err(mismatch.into_error()),
      | Err(message) => message,
    };
    let typed = if TypeId::of::<T>() == TypeId::of::<Box<dyn Any + Send>>() {
      let boxed: Box<dyn Any> = Box::new(message);
      boxed.downcast::<T>().ok()
    } else {
      message.downcast::<T>().ok()
    };
    typed
      .map(|typed| *typed)
      .ok_or_else(|| BehaviorProtocolError::IncompatibleMessage { expected: type_name::<T>() }.into())
  }

  pub(crate) fn into_error(self) -> ActorError {
    ActorError::message(format!("a typed actor cannot handle a message of type {}", self.message.payload_type_name()))
  }
}
