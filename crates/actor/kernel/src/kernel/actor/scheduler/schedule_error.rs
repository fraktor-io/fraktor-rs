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

//! Errors returned when a [`Scheduler`](super::Scheduler) rejects a task.

use alloc::string::String;
use core::error;
use core::fmt;

/// The reason a [`Scheduler`](super::Scheduler) refused to enqueue a task.
///
/// Replaces the unchecked exceptions thrown by Pekko's `Scheduler` and
/// `LightArrayRevolverScheduler` (`IllegalArgumentException` for invalid
/// periods or excessive delays, and `IllegalStateException` after shutdown).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ScheduleError {
  /// The repeat period is zero or otherwise invalid.
  InvalidPeriod(String),
  /// The requested delay exceeds the maximum representable tick count.
  DelayTooLong(String),
  /// The scheduler has already been shut down.
  SchedulerShutDown(String),
  /// The executor did not take a task that has no delay, which never runs. The scheduler
  /// hands such a task over in the call, and the exception of `execute` leaves
  /// `scheduleOnce` (`LightArrayRevolverScheduler.scala:223-227`).
  TaskRefused(String),
  /// The executor took a task that has no delay, but has no thread to run it now. The task
  /// may still run, so a caller that schedules it again can have it run twice. Pekko's
  /// `scheduleOnce` lets the `OutOfMemoryError` of `execute` out there, and has no
  /// `Cancellable` to give either (`LightArrayRevolverScheduler.scala:223-227`).
  TaskKeptWithoutThread(String),
}

impl fmt::Display for ScheduleError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::InvalidPeriod(message)
      | Self::DelayTooLong(message)
      | Self::SchedulerShutDown(message)
      | Self::TaskRefused(message)
      | Self::TaskKeptWithoutThread(message) => formatter.write_str(message),
    }
  }
}

impl error::Error for ScheduleError {}
