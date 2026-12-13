// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Scheduling mode of a typed actor timer.

use core::time::Duration;

/// The scheduling mode of a timer started through
/// [`TimerScheduler`](crate::timer::TimerScheduler).
///
/// Mirrors `Effect.TimerScheduled.TimerMode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TimerMode {
  /// Periodic timer scheduled at a fixed rate with no separate initial delay.
  FixedRateMode,
  /// Periodic timer scheduled at a fixed rate with an explicit initial delay.
  FixedRateModeWithInitialDelay(Duration),
  /// Periodic timer scheduled with a fixed delay between firings.
  FixedDelayMode,
  /// Periodic timer scheduled with a fixed delay and an explicit initial delay.
  FixedDelayModeWithInitialDelay(Duration),
  /// One-shot timer that fires once and is then removed.
  SingleMode,
}
