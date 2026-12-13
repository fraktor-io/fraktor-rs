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

//! Scheduling mode for an actor timer.

use core::time::Duration;

/// Scheduling cadence for a timer registered with `TimerSchedulerImpl`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TimerMode {
  /// Fires once after the requested timeout.
  Single,
  /// Fires after `initial_delay` and then repeatedly with a fixed delay.
  FixedDelay { initial_delay: Duration },
  /// Fires after `initial_delay` and then repeatedly at a fixed rate.
  FixedRate { initial_delay: Duration },
}
