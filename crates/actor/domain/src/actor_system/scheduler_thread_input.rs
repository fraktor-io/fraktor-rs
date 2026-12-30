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

//! What the thread of a scheduler goes by (#3601).

/// Snapshot consulted by [`SchedulerThreadDecision`](super::SchedulerThreadDecision).
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SchedulerThreadInput {
  /// Whether the platform can start threads.
  pub platform_has_threads: bool,
  /// Whether the runtime of the system lets only the caller move the time.
  pub caller_keeps_time: bool,
  /// Whether the application brings signals that a thread can sleep on.
  pub has_signals: bool,
  /// Whether the application brings a clock in place of the one of the platform.
  pub has_custom_clock: bool,
  /// Whether the platform has a monotonic clock.
  pub platform_has_clock: bool,
}
