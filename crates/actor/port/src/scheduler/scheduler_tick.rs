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

//! The input port through which a driver moves a scheduler's wheel.

use super::{SchedulerCloseError, TickOutcome};

/// Moves a scheduler's wheel one step at a time.
///
/// A driver outside the kernel, such as a thread of the standard library,
/// calls [`next_tick`](Self::next_tick) and sleeps for the time a
/// [`TickOutcome::Sleep`] names. What one step does, which buckets run and when
/// the wheel stops, stays the scheduler's decision.
pub trait SchedulerTick: Send + Sync {
  /// Runs one step: processes one due bucket, or takes in what was scheduled
  /// and reports how long until the next tick.
  fn next_tick(&self) -> TickOutcome;

  /// Closes the scheduler. Calling it more than once is the same as once.
  ///
  /// # Errors
  ///
  /// Returns [`SchedulerCloseError::TimedOut`] when a tick in progress on a thread
  /// of the scheduler did not end in time. A later call succeeds.
  fn close(&self) -> Result<(), SchedulerCloseError>;

  /// Returns whether the scheduler has been closed.
  fn is_closed(&self) -> bool;
}
