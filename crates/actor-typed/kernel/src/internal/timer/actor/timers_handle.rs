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

//! The timers of a typed actor, seen by the actor that runs them.

use crate::internal::timer::TimerMsg;
use crate::logging::ActorLogger;

/// What the actor asks of its timers: the message a fired timer stands for,
/// and to cancel them all when the behavior stops or restarts.
///
/// Mirrors the parts of `TimerSchedulerImpl` that `ActorAdapter` calls
/// (`interceptTimerMsg`, `cancelAll`).
pub(crate) trait ActorTimersHandle<T: 'static>: Send + Sync {
  /// Returns the message of the timer `msg` stands for, or `None` when `msg`
  /// came from a cancelled, replaced or older timer, logging the discard
  /// reason at debug level through `log`.
  fn intercept(&self, log: &dyn ActorLogger, msg: &TimerMsg) -> Option<T>;

  /// Cancels every active timer.
  ///
  /// A task whose `cancel()` panics stops here, and the timers stay.
  fn cancel_every_timer(&self);
}
