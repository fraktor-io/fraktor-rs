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

use core::ptr;

use crate::internal::adapter::carried::CarriedMessage;

/// A message lent out of a [`CarriedMessage`] to be read without the
/// envelope's lock.
///
/// Dropping it puts the message back, on the normal path and when the
/// reading panics, so a failed reading never leaves the envelope empty.
pub(crate) struct LentMessage<'a, T> {
  envelope: &'a CarriedMessage<T>,
  message: Option<T>,
}

impl<'a, T> LentMessage<'a, T> {
  /// Takes the message out of `envelope` until this is dropped, waiting
  /// while another reader has it out.
  pub(crate) fn lend(envelope: &'a CarriedMessage<T>) -> Self {
    Self { envelope, message: envelope.lend_out() }
  }

  /// Lends the message of `envelope` when it is a `U`, waiting while
  /// another reader has it out, and returns `None` at once, without
  /// lending or waiting, when it is not.
  pub(crate) fn lend_carrying<U: 'static>(envelope: &'a CarriedMessage<T>) -> Option<Self>
  where
    T: 'static,
  {
    envelope.carries::<U>().then(|| Self::lend(envelope))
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
  pub(crate) const fn message(&self) -> Option<&T> {
    self.message.as_ref()
  }
}

impl<T> Drop for LentMessage<'_, T> {
  fn drop(&mut self) {
    if let Some(message) = self.message.take() {
      self.envelope.put_back(message);
    }
  }
}
