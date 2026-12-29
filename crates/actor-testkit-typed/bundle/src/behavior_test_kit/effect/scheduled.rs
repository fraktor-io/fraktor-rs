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

//! The effect of calling `ActorContext::schedule_once`.

use std::{any::Any, convert::Infallible, fmt, sync::Arc, time::Duration};

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

/// Compares two scheduled messages of the type the comparison was made for.
type MessageEquality = fn(&(dyn Any + Send + Sync), &(dyn Any + Send + Sync)) -> bool;

/// A one-shot message scheduled through `ActorContext::schedule_once`.
///
/// Mirrors `Effect.Scheduled`. Pekko's `Scheduled` is a case class, equal to
/// another one with an equal delay, target and message. `schedule_once` takes
/// a message of any type, so a recorded `Scheduled` cannot compare its message
/// by value; a `Scheduled` the test makes with [`Self::expected`] can, and
/// compares equal to a recorded one with an equal delay, target and message,
/// as `expectEffect(Effect.Scheduled(delay, target, message))` does in Pekko.
///
/// # Panics
///
/// Comparing two recorded effects with an equal delay and target panics,
/// unless they hold the same message: their messages cannot be compared by
/// value, and the comparison does not answer "not equal" for equal messages.
#[derive(Clone)]
pub struct Scheduled {
  delay: Duration,
  target: ActorRef<Infallible>,
  message: Arc<dyn Any + Send + Sync>,
  message_equality: Option<MessageEquality>,
}

impl Scheduled {
  /// Creates a recorded `Scheduled` effect.
  pub(crate) fn new(delay: Duration, target: ActorRef<Infallible>, message: Arc<dyn Any + Send + Sync>) -> Self {
    Self { delay, target, message, message_equality: None }
  }

  /// Creates the `Scheduled` effect a test expects: `message` to be sent to
  /// `target` after `delay`. It compares equal to a recorded effect with an
  /// equal delay, the same target and a message of type `U` equal to
  /// `message`.
  ///
  /// Mirrors `Effect.Scheduled(delay, target, message)`.
  pub fn expected<U: PartialEq + Send + Sync + 'static>(delay: Duration, target: &ActorRef<U>, message: U) -> Self {
    Self { delay, target: target.to_nothing(), message: Arc::new(message), message_equality: Some(equal_messages::<U>) }
  }

  /// Returns the delay after which the message was scheduled to be sent.
  pub fn delay(&self) -> Duration {
    self.delay
  }

  /// Returns the target actor reference with its message type erased.
  pub fn target(&self) -> &ActorRef<Infallible> {
    &self.target
  }

  /// Borrows the scheduled message as `&U` when it has type `U`.
  pub fn message_ref<U: 'static>(&self) -> Option<&U> {
    self.message.downcast_ref::<U>()
  }
}

fn equal_messages<U: PartialEq + 'static>(left: &(dyn Any + Send + Sync), right: &(dyn Any + Send + Sync)) -> bool {
  match (left.downcast_ref::<U>(), right.downcast_ref::<U>()) {
    | (Some(left), Some(right)) => left == right,
    | _ => false,
  }
}

impl PartialEq for Scheduled {
  fn eq(&self, other: &Self) -> bool {
    if self.delay != other.delay || self.target != other.target {
      return false;
    }
    if Arc::ptr_eq(&self.message, &other.message) {
      return true;
    }
    match self.message_equality.or(other.message_equality) {
      | Some(equal) => equal(&*self.message, &*other.message),
      | None => panic!(
        "two recorded Effect::Scheduled to {:?} after {:?} cannot compare their messages by value; compare a recorded \
         one with Scheduled::expected",
        self.target, self.delay
      ),
    }
  }
}

impl Eq for Scheduled {}

impl fmt::Debug for Scheduled {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("Scheduled")
      .field("delay", &self.delay)
      .field("target", &self.target)
      .field("expected", &self.message_equality.is_some())
      .finish()
  }
}
