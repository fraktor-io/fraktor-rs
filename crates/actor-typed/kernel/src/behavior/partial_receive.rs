// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What a partial message handler does with its message.

use crate::behavior::Behavior;

/// What a partial message handler did with the message it was handed.
///
/// Mirrors the partial function `Behaviors.receivePartial` takes: `Handled`
/// is a message the function is defined at, and `Unhandled` gives back one it
/// is not defined at. Giving the message back lets the actor publish it in
/// its `UnhandledMessage` without `T: Clone`, as Pekko publishes the message
/// itself.
///
/// [`Behavior::interpret_message`] answers with it too. `Handled` may then
/// hold the `unhandled` behavior: a handler that took the message by value
/// and returned [`Behaviors::unhandled`](crate::behavior::Behaviors::unhandled)
/// no longer has the message to give back.
#[derive(Debug)]
pub enum PartialReceive<T: 'static> {
  /// The handler took the message and returned the next behavior.
  Handled(Behavior<T>),
  /// The handler did not take the message, and gives it back.
  Unhandled(T),
}

impl<T: 'static> PartialReceive<T> {
  /// Returns the next behavior, dropping a message given back: `unhandled`
  /// for [`PartialReceive::Unhandled`].
  #[must_use]
  pub fn into_behavior(self) -> Behavior<T> {
    match self {
      | Self::Handled(next) => next,
      | Self::Unhandled(_) => Behavior::unhandled(),
    }
  }

  /// Returns the next behavior, and puts a message given back into `slot`.
  pub(crate) fn into_behavior_returning(self, slot: &mut Option<T>) -> Behavior<T> {
    match self {
      | Self::Handled(next) => next,
      | Self::Unhandled(message) => {
        *slot = Some(message);
        Behavior::unhandled()
      },
    }
  }

  /// The answer of a handler that returned `next` and left in `slot` the
  /// message it gave back. A message that is there with another answer than
  /// `unhandled` is one that nobody has taken, and goes to `discard`.
  pub(crate) fn from_slot(next: Behavior<T>, slot: Option<T>, discard: impl FnOnce(T)) -> Self {
    match slot {
      | Some(message) if next.is_unhandled() => Self::Unhandled(message),
      | Some(message) => {
        discard(message);
        Self::Handled(next)
      },
      | None => Self::Handled(next),
    }
  }
}
