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

//! The effect of starting a timer through `TimerScheduler`.

use std::{any::Any, fmt, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_typed_kernel::timer::{TimerKey, TimerMode};

use crate::behavior_test_kit::kept_value::KeptValue;

/// The message of a timer as its scheduler records it: a copy of the effect's message type, and the message
/// itself when its type may be another one. An effect that has the copy shows the copy.
pub(crate) type RecordedMessage<T> = (Option<T>, Option<Arc<dyn Any + Send + Sync>>);

/// A timer scheduled through `Behaviors::with_timers`.
///
/// Mirrors `Effect.TimerScheduled`. Equality compares `(key, msg, delay, mode,
/// overriding)` and ignores the `send` callback, as in Pekko.
pub struct TimerScheduled<T: 'static> {
  key: KeptValue<TimerKey>,
  /// A value of the user. It is dropped by itself, because `send` may be the last to hold the messages
  /// of the other timers.
  msg: DropOneByOne<Option<T>>,
  erased_msg: DropOneByOne<Option<Arc<dyn Any + Send + Sync>>>,
  delay: Duration,
  mode: TimerMode,
  overriding: bool,
  /// Holds the key as well.
  send: KeptValue<Arc<dyn Fn() + Send + Sync>>,
}

impl<T: 'static> TimerScheduled<T> {
  /// Creates a recorded `TimerScheduled` effect.
  pub(crate) fn new(
    key: TimerKey,
    (msg, erased_msg): RecordedMessage<T>,
    (delay, mode, overriding): (Duration, TimerMode, bool),
    send: Arc<dyn Fn() + Send + Sync>,
  ) -> Self {
    Self {
      key: KeptValue::new(key),
      msg: DropOneByOne(msg),
      erased_msg: DropOneByOne(erased_msg),
      delay,
      mode,
      overriding,
      send: KeptValue::new(send),
    }
  }

  /// Returns the timer key.
  pub fn key(&self) -> &TimerKey {
    &self.key
  }

  /// Returns the scheduled message.
  ///
  /// # Panics
  ///
  /// Panics when this timer was scheduled from a heterogeneous nested behavior
  /// with a message type other than `T`. Use [`Self::msg_as`] in that case.
  pub fn msg(&self) -> &T {
    self.msg.as_ref().expect("timer message is not of the outer behavior's message type")
  }

  /// Borrows the scheduled message as `&U` when it has type `U`.
  pub fn msg_as<U: 'static>(&self) -> Option<&U> {
    if let Some(msg) = self.msg.as_ref() {
      return (msg as &dyn Any).downcast_ref::<U>();
    }
    self.erased_msg.as_ref().and_then(|msg| msg.downcast_ref::<U>())
  }

  /// Returns the timer delay or interval.
  pub fn delay(&self) -> Duration {
    self.delay
  }

  /// Returns the scheduling mode of this timer.
  pub fn mode(&self) -> TimerMode {
    self.mode
  }

  /// Returns whether this timer replaced an existing active timer with the
  /// same key.
  pub fn overriding(&self) -> bool {
    self.overriding
  }

  /// Fires this timer, delivering its message to the owning actor's inbox if
  /// the timer is still active.
  ///
  /// Mirrors `Effect.TimerScheduled.send()`.
  pub fn send(&self) {
    (self.send)();
  }
}

impl TimerScheduled<Box<dyn Any + Send>> {
  /// Returns this effect of a child that started, typed with the child's message type `U`. It shows the copy of
  /// a `U`, and the message itself when that is of another type.
  pub(crate) fn into_typed<U: 'static>(mut self) -> TimerScheduled<U> {
    let message = match self.msg.take().map(|copy| copy.downcast::<U>()) {
      | Some(Ok(copy)) => (Some(*copy), None),
      | Some(Err(copy)) => {
        drop(KeptValue::new(copy));
        (None, self.erased_msg.take())
      },
      | None => (None, self.erased_msg.take()),
    };
    TimerScheduled {
      key: self.key,
      msg: DropOneByOne(message.0),
      erased_msg: DropOneByOne(message.1),
      delay: self.delay,
      mode: self.mode,
      overriding: self.overriding,
      send: self.send,
    }
  }
}

impl<T: Clone + 'static> Clone for TimerScheduled<T> {
  fn clone(&self) -> Self {
    Self {
      key: KeptValue::new(self.key.clone()),
      msg: self.msg.clone(),
      erased_msg: self.erased_msg.clone(),
      delay: self.delay,
      mode: self.mode,
      overriding: self.overriding,
      send: KeptValue::new(Arc::clone(&self.send)),
    }
  }
}

impl<T: PartialEq + 'static> PartialEq for TimerScheduled<T> {
  fn eq(&self, other: &Self) -> bool {
    let msg_eq = match (self.msg.as_ref(), other.msg.as_ref()) {
      | (Some(l), Some(r)) => l == r,
      | (None, None) => match (self.erased_msg.as_ref(), other.erased_msg.as_ref()) {
        | (Some(l), Some(r)) => Arc::ptr_eq(l, r),
        | _ => false,
      },
      | _ => false,
    };
    *self.key == *other.key
      && msg_eq
      && self.delay == other.delay
      && self.mode == other.mode
      && self.overriding == other.overriding
  }
}

impl<T: Eq + 'static> Eq for TimerScheduled<T> {}

impl<T: fmt::Debug + 'static> fmt::Debug for TimerScheduled<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("TimerScheduled")
      .field("key", &*self.key)
      .field("msg", &*self.msg)
      .field("delay", &self.delay)
      .field("mode", &self.mode)
      .field("overriding", &self.overriding)
      .finish()
  }
}
