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

//! Why a scheduler did not close cleanly.

use core::error;
use core::fmt;
use core::time::Duration;

/// Why `close` of a scheduler failed.
///
/// The scheduler has closed all the same: it takes no more tasks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SchedulerCloseError {
  /// The tick in progress did not end within the shutdown timeout of the
  /// scheduler, so none of the tasks left has run. Stands for the
  /// `TimeoutException` that leaves `close` in Pekko
  /// (`LightArrayRevolverScheduler.scala:199`).
  TimedOut {
    /// The time that `close` waited.
    timeout: Duration,
  },
}

impl fmt::Display for SchedulerCloseError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let Self::TimedOut { timeout } = self;
    let millis = timeout.as_millis();
    let unit = if millis == 1 { "millisecond" } else { "milliseconds" };
    write!(formatter, "Future timed out after [{millis} {unit}]")
  }
}

impl error::Error for SchedulerCloseError {}
