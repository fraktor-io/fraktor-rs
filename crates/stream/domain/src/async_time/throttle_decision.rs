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

//! What a throttle does with a pushed element (`Throttle.scala:69-109`).

use super::ThrottleMode;

/// The throttle's reaction to an element once the token bucket has answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThrottleDecision {
  /// The tokens were available: push the element now.
  Emit,
  /// Shaping mode: hold the element and push it when the timer fires after `nanos`.
  Delay {
    /// The delay the token bucket asked for, in nanoseconds.
    nanos: i64,
  },
  /// Enforcing mode: fail the stage with a rate-exceeded error.
  Fail,
}

impl ThrottleDecision {
  /// Decides from the bucket's `delay_nanos` for the element (`Throttle.scala:91-100`).
  #[must_use]
  pub const fn decide(mode: ThrottleMode, delay_nanos: i64) -> Self {
    if delay_nanos == 0 {
      Self::Emit
    } else {
      match mode {
        | ThrottleMode::Enforcing => Self::Fail,
        | ThrottleMode::Shaping => Self::Delay { nanos: delay_nanos },
      }
    }
  }

  /// Returns whether an upstream finish completes the stage now (`Throttle.scala:69-72`).
  ///
  /// The stage waits only while it holds a delayed element: the outlet is still available
  /// and the timer that will push the element is active.
  #[must_use]
  pub const fn completes_on_upstream_finish(out_available: bool, timer_active: bool) -> bool {
    !(out_available && timer_active)
  }
}
