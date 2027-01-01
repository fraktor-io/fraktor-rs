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

//! A message taken out of its envelope, which goes back when this is dropped.

use alloc::boxed::Box;
use core::{
  any::{Any, TypeId},
  ptr,
};

use fraktor_actor_kernel::kernel::{
  message::{Message, MessageCast},
  UserValue,
};

use crate::internal::{
  adapter::carried::{CarriedMessage, Held, SharedMessage},
  context::erased::ErasedContextView,
};

/// A message lent out of a [`CarriedMessage`] to be read without the
/// envelope's lock.
///
/// Dropping it puts the message back, on the normal path and when the
/// reading panics, so a failed reading never leaves the envelope empty.
pub(crate) struct LentMessage<'a, T> {
  envelope: &'a CarriedMessage<T>,
  message: Option<Held<T>>,
}

impl<'a, T: 'static> LentMessage<'a, T> {
  /// Takes the message out of `envelope` until this is dropped, waiting
  /// while another reader has it out.
  pub(crate) fn lend(envelope: &'a CarriedMessage<T>) -> Self {
    Self { envelope, message: envelope.lend_out() }
  }

  /// Wraps a message already marked as `CarriedSlot::Lent` in `envelope`.
  pub(super) const fn from_lent(envelope: &'a CarriedMessage<T>, message: Held<T>) -> Self {
    Self { envelope, message: Some(message) }
  }

  /// Lends the message of `envelope` when it is a `U`, waiting while
  /// another reader has it out, and returns `None` at once, without
  /// lending or waiting, when it is not.
  pub(crate) fn lend_carrying<U: 'static>(envelope: &'a CarriedMessage<T>) -> Option<Self> {
    CarriedMessage::<T>::carries::<U>().then(|| Self::lend(envelope))
  }

  /// Lends the messages of two different envelopes, the envelope at the lower
  /// address first, and returns them in the order of the arguments.
  ///
  /// Every pair is lent in the same order, so two threads lending the same
  /// two envelopes never each hold one while waiting for the other.
  pub(crate) fn lend_both(first: &'a CarriedMessage<T>, second: &'a CarriedMessage<T>) -> (Self, Self) {
    debug_assert!(!ptr::eq(first, second), "an envelope is lent once at a time");
    if ptr::from_ref(first) < ptr::from_ref(second) {
      let first = Self::lend(first);
      (first, Self::lend(second))
    } else {
      let second = Self::lend(second);
      (Self::lend(first), second)
    }
  }

  /// Returns the message lent out, or `None` for an envelope that was empty.
  pub(crate) fn message(&self) -> Option<&T> {
    self.view::<T>()
  }

  /// Returns the message as a `U`, which is `T` or the type of a boxed message.
  pub(crate) fn view<U: 'static>(&self) -> Option<&U> {
    match self.message.as_ref()? {
      | Held::Owned(message) => {
        let message: &dyn Any = message;
        message.downcast_ref::<U>().or_else(|| message.downcast_ref::<Box<dyn Any + Send>>()?.downcast_ref::<U>())
      },
      | Held::Shared(shared) => shared.message.downcast_ref::<U>(),
    }
  }

  /// Calls `f` with the message as a `U`, as [`view`](Self::view) returns it, or in a box.
  ///
  /// While somebody else holds a boxed message, no box around it is left, so the box that `f` gets has
  /// a clone. There is none of a type that was not registered as one that can be cloned.
  pub(crate) fn read<U: 'static, R>(&self, f: impl FnOnce(&U) -> R) -> Option<R> {
    if let Some(message) = self.view::<U>() {
      return Some(f(message));
    }
    let Some(Held::Shared(shared)) = &self.message else { return None };
    if TypeId::of::<U>() != TypeId::of::<Box<dyn Any + Send>>() {
      return None;
    }
    // A panic of its drop stays inside, as no reader owns the clone.
    let boxed = UserValue::new(shared.cast.copy(&shared.message)?);
    let boxed: &dyn Any = &*boxed;
    boxed.downcast_ref::<U>().map(f)
  }

  /// Takes the message for good. While somebody else holds it, this takes a clone if its type was
  /// registered as one that can be cloned, and otherwise leaves the message in its envelope.
  pub(crate) fn into_value(mut self) -> Option<T> {
    // The message stays in `self` while a `Clone` of the user runs, which may panic.
    let copied = match self.message.as_ref()? {
      | Held::Shared(shared) => Some(shared.cast.copy(&shared.message).and_then(Self::unerased)?),
      | Held::Owned(_) => None,
    };
    let held = self.message.take();
    self.envelope.close();
    match held {
      | Some(Held::Owned(value)) => Some(value),
      | _ => copied,
    }
  }

  /// Returns the `T` that [`ErasedContextView::erase_message`] made `value` of.
  pub(super) fn unerased(value: Box<dyn Any + Send>) -> Option<T> {
    if TypeId::of::<T>() == TypeId::of::<Box<dyn Any + Send>>() {
      let mut value = Some(value);
      return (&mut value as &mut dyn Any).downcast_mut::<Option<T>>().and_then(Option::take);
    }
    value.downcast::<T>().ok().map(|value| *value)
  }
}

impl<T: Send + 'static> LentMessage<'_, T> {
  /// Returns a handle on the message, and leaves another one in its envelope.
  pub(crate) fn share(mut self, cast: MessageCast) -> Option<Message> {
    let shared = match self.message.take()? {
      | Held::Shared(shared) => shared,
      | Held::Owned(value) => match cast.share(ErasedContextView::<T>::erase_message(value)) {
        | Ok(message) => Box::new(SharedMessage { message, cast }),
        | Err(value) => {
          self.message = Self::unerased(value).map(Held::Owned);
          return None;
        },
      },
    };
    let message = shared.message.clone();
    self.message = Some(Held::Shared(shared));
    Some(message)
  }
}

impl<T> Drop for LentMessage<'_, T> {
  fn drop(&mut self) {
    if let Some(message) = self.message.take() {
      self.envelope.put_back(message);
    }
  }
}
