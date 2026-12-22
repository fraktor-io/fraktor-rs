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

//! The scheduled firing state of a receive timeout.

use core::time::Duration;

#[cfg(test)]
#[path = "receive_timeout_task_test.rs"]
mod tests;

/// What the one scheduled firing of a receive timeout is doing.
///
/// Mirrors the `task` of Pekko's `dungeon.ReceiveTimeout.State`: a
/// `Cancellable` that is empty, that is still to run, or that has run and
/// put its `ReceiveTimeout` in the mailbox.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum ReceiveTimeoutTask {
  /// No firing is scheduled.
  Empty,
  /// A firing is scheduled for `deadline`, carrying `timeout`.
  Scheduled {
    /// The monotonic time at which the timeout fires.
    deadline: Duration,
    /// The configured duration the fired message carries.
    timeout: Duration,
  },
  /// The firing happened and its message is in the mailbox, unhandled.
  Fired,
}
