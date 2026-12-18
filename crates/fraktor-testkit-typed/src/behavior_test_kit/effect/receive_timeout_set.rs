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

//! The effect of setting a receive timeout through the context.

use std::{any::Any, fmt, sync::Arc, time::Duration};

/// Makes an owned copy of an erased message.
type CloneMessage = fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>;

/// A receive timeout set through `ActorContext::set_receive_timeout`.
///
/// Mirrors `Effect.ReceiveTimeoutSet(d, message)`. Equality compares the
/// duration and the message, as the case class does. A message of a nested
/// behavior whose type is not `T` is kept erased, and an erased message is
/// equal only to the same recording of it; [`Self::matches`] compares it by
/// value.
pub struct ReceiveTimeoutSet<T: 'static> {
  duration: Duration,
  message: Option<T>,
  erased_message: Option<Arc<dyn Any + Send + Sync>>,
  clone_message: Option<CloneMessage>,
}

impl<T: 'static> ReceiveTimeoutSet<T> {
  /// Creates the effect of setting `duration` with `message`, which a test
  /// expects.
  ///
  /// Mirrors `Effects.receiveTimeoutSet(d, message)`.
  pub fn new(duration: Duration, message: T) -> Self {
    Self { duration, message: Some(message), erased_message: None, clone_message: None }
  }

  /// Creates the effect of a behavior whose message type is not known as
  /// `T`, keeping `clone_message` to hand the message over typed once the
  /// type is known.
  pub(crate) fn new_erased(
    duration: Duration,
    message: Arc<dyn Any + Send + Sync>,
    clone_message: CloneMessage,
  ) -> Self {
    Self { duration, message: None, erased_message: Some(message), clone_message: Some(clone_message) }
  }

  /// Transforms the message type from `T` to `U`. An erased message of type
  /// `U` becomes typed; one of another type stays erased.
  pub(crate) fn map_message<U: 'static>(self, map: impl FnOnce(T) -> U) -> ReceiveTimeoutSet<U> {
    let typed = match (&self.erased_message, self.clone_message) {
      | (Some(erased), Some(clone_message)) => clone_message(erased.as_ref()).downcast::<U>().ok().map(|typed| *typed),
      | _ => None,
    };
    match typed {
      | Some(message) => ReceiveTimeoutSet::new(self.duration, message),
      | None => ReceiveTimeoutSet {
        duration: self.duration,
        message: self.message.map(map),
        erased_message: self.erased_message,
        clone_message: self.clone_message,
      },
    }
  }

  /// Returns the duration of inactivity after which the message is sent.
  pub fn duration(&self) -> Duration {
    self.duration
  }

  /// Returns the message sent when the timeout passes.
  ///
  /// # Panics
  ///
  /// Panics when a nested behavior set the timeout with a message type other
  /// than `T`. Use [`Self::message_as`] in that case.
  pub fn message(&self) -> &T {
    self.message.as_ref().expect("the receive timeout message is not of the outer behavior's message type")
  }

  /// Borrows the message as `&U` when it has type `U`.
  pub fn message_as<U: 'static>(&self) -> Option<&U> {
    if let Some(message) = &self.message {
      return (message as &dyn Any).downcast_ref::<U>();
    }
    self.erased_message.as_ref().and_then(|message| message.downcast_ref::<U>())
  }

  /// Returns whether this timeout was set for `duration` with a message of
  /// type `U` equal to `message`, also when the message is erased.
  pub fn matches<U: PartialEq + 'static>(&self, duration: Duration, message: &U) -> bool {
    self.duration == duration && self.message_as::<U>() == Some(message)
  }
}

impl<T: Clone + 'static> Clone for ReceiveTimeoutSet<T> {
  fn clone(&self) -> Self {
    Self {
      duration: self.duration,
      message: self.message.clone(),
      erased_message: self.erased_message.clone(),
      clone_message: self.clone_message,
    }
  }
}

impl<T: PartialEq + 'static> PartialEq for ReceiveTimeoutSet<T> {
  fn eq(&self, other: &Self) -> bool {
    let message_eq = match (&self.message, &other.message) {
      | (Some(left), Some(right)) => left == right,
      | (None, None) => match (&self.erased_message, &other.erased_message) {
        | (Some(left), Some(right)) => Arc::ptr_eq(left, right),
        | _ => false,
      },
      | _ => false,
    };
    self.duration == other.duration && message_eq
  }
}

impl<T: Eq + 'static> Eq for ReceiveTimeoutSet<T> {}

impl<T: fmt::Debug + 'static> fmt::Debug for ReceiveTimeoutSet<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("ReceiveTimeoutSet")
      .field("duration", &self.duration)
      .field("message", &self.message)
      .finish()
  }
}
