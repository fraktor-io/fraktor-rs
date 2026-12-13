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

//! Where a dispatcher stands in scheduling the shutdown of its executor.

/// The shutdown schedule marker of a dispatcher.
///
/// Mirrors `UNSCHEDULED`, `SCHEDULED` and `RESCHEDULED` of
/// `MessageDispatcher` (`AbstractDispatcher.scala:110-112`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum ShutdownSchedule {
  /// No shutdown action waits in the scheduler.
  Unscheduled,
  /// One shutdown action waits, and shuts the executor down when it runs
  /// and finds no inhabitant.
  Scheduled,
  /// The dispatcher became idle again while its shutdown action waited: the
  /// action schedules itself once more instead of shutting down, so the
  /// executor lives a full `shutdown-timeout` after the last inhabitant left.
  Rescheduled,
}
