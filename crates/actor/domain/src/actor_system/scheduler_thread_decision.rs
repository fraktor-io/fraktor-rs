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

//! Whether a scheduler gets a thread (#3601).

use super::SchedulerThreadInput;

/// Who moves a scheduler of an actor system, be it the one of the system or the
/// dedicated one of an extension.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SchedulerThreadDecision {
  /// A thread of its own, as in Pekko (`LightArrayRevolverScheduler.scala:267, 373`).
  Start,
  /// The driver of the system, as Pekko's test kit does with
  /// `ExplicitlyTriggeredScheduler` (`ExplicitlyTriggeredScheduler.scala:69-72`).
  LeaveToCaller,
}

impl SchedulerThreadDecision {
  /// Decides who moves the scheduler.
  ///
  /// A runtime that leaves the time to its caller has the last word: neither the
  /// signals nor the clock of the application give the scheduler a thread then.
  /// Otherwise a thread needs something to sleep on between two ticks. The signals of
  /// the application do with every clock, the wait of the host only with the clock of
  /// the platform.
  #[must_use]
  pub const fn decide(input: SchedulerThreadInput) -> Self {
    if !input.platform_has_threads || input.caller_keeps_time {
      return Self::LeaveToCaller;
    }
    let follows_platform_clock = input.platform_has_clock && !input.has_custom_clock;
    if input.has_signals || follows_platform_clock {
      Self::Start
    } else {
      Self::LeaveToCaller
    }
  }
}
