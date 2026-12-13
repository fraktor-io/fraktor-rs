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

//! What one step of a scheduler's wheel did.

use core::time::Duration;

/// What one [`SchedulerTick::next_tick`](crate::scheduler::SchedulerTick::next_tick) did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TickOutcome {
  /// Pending queue was ingested and the next tick lies `Duration` in the future.
  Sleep(Duration),
  /// One wheel bucket was processed and the tick counter advanced by one.
  Advanced,
  /// The scheduler has been closed and no further ticks will run.
  Stopped,
}
