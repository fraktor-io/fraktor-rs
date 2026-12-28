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

//! A type-erased `watch_with` message envelope with panic-safe value equality.

use alloc::boxed::Box;
use core::{
  any::{type_name, Any},
  fmt,
};

use fraktor_actor_kernel::kernel::message::Message;

use crate::internal::adapter::{carried::CarriedMessage, carried::LentMessage};

#[cfg(test)]
#[path = "erased_watch_message_test.rs"]
mod tests;

/// Carries a type-erased `watch_with` message through the kernel while
/// preserving typed `PartialEq` semantics for `checkWatchingSame`.
///
/// Uses [`CarriedMessage`] and [`LentMessage`] so comparing two envelopes
/// never holds a lock during the comparator and always restores both payloads
/// even if the comparator panics. Two empty (already-consumed) envelopes never
/// compare equal.
///
/// Its `Display` renders the typed message, not the envelope, for the failure
/// of a second registration: by the name of the message's type, or by its
/// `Debug` value when it was registered with `watch_with_debug`.
use core::ptr;
pub(crate) struct ErasedWatchMessage {
  payload: CarriedMessage<Box<dyn Any + Send>>,
  eq_fn: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool,
  describe: fn(Option<&(dyn Any + Send)>, &mut fmt::Formatter<'_>) -> fmt::Result,
}

impl ErasedWatchMessage {
  pub(crate) fn new(
    payload: Box<dyn Any + Send>,
    eq_fn: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool,
    describe: fn(Option<&(dyn Any + Send)>, &mut fmt::Formatter<'_>) -> fmt::Result,
  ) -> Self {
    Self { payload: CarriedMessage::new(payload), eq_fn, describe }
  }

  /// The equality of a type that has none, as of a JVM class that does not
  /// define `equals`: an object is equal only to itself.
  ///
  /// Two envelopes hold two objects, unless they hold handles of one
  /// [`Message`].
  pub(crate) fn same_object(left: &(dyn Any + Send), right: &(dyn Any + Send)) -> bool {
    match (left.downcast_ref::<Message>(), right.downcast_ref::<Message>()) {
      | (Some(left), Some(right)) => left.is_same_object(right),
      | _ => false,
    }
  }

  /// Renders a message of type `T` without an equality by the name of `T`, and
  /// a [`Message`] by the text of what it carries, as the classic
  /// `watch_with_any` does.
  pub(crate) fn describe_any<T>(message: Option<&(dyn Any + Send)>, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match message.and_then(|message| message.downcast_ref::<Message>()) {
      | Some(message) => formatter.write_str(&message.display_text()),
      | None => formatter.write_str(type_name::<T>()),
    }
  }

  /// Renders a message of type `T` by the name of `T`.
  pub(crate) fn describe_type<T>(_: Option<&(dyn Any + Send)>, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(type_name::<T>())
  }

  /// Renders a message of type `T` by its `Debug` value, and an envelope
  /// whose message is out by the name of `T`.
  pub(crate) fn describe_debug<T: fmt::Debug + 'static>(
    message: Option<&(dyn Any + Send)>,
    formatter: &mut fmt::Formatter<'_>,
  ) -> fmt::Result {
    match message.and_then(|message| message.downcast_ref::<T>()) {
      | Some(message) => fmt::Debug::fmt(message, formatter),
      | None => formatter.write_str(type_name::<T>()),
    }
  }

  pub(crate) fn take(&self) -> Option<Box<dyn Any + Send>> {
    self.payload.take()
  }
}

impl PartialEq for ErasedWatchMessage {
  fn eq(&self, other: &Self) -> bool {
    if ptr::eq(self, other) {
      return true;
    }
    let (mine, theirs) = LentMessage::lend_both(&self.payload, &other.payload);
    match (mine.message(), theirs.message()) {
      | (Some(left), Some(right)) => (self.eq_fn)(&**left, &**right),
      | _ => false,
    }
  }
}

/// Renders the message lent out of the envelope, so that a user's `Debug`
/// runs with no lock held.
impl fmt::Display for ErasedWatchMessage {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let lent = LentMessage::lend(&self.payload);
    (self.describe)(lent.message().map(|message| &**message), formatter)
  }
}
