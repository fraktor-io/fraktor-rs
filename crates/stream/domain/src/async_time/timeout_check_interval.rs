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

//! Check interval of the idle and backpressure timeouts (`Timers.scala:38-46`).

/// The period at which the idle-style timeouts look at their deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeoutCheckInterval;

impl TimeoutCheckInterval {
  const ONE_SECOND_NANOS: i64 = 1_000_000_000;
  const MIN_NANOS: i64 = 100_000_000;

  /// Returns the check interval for `timeout_nanos` (`Timers.timeoutCheckInterval`): one
  /// second above one second, else `min(max(timeout / 8, 100 ms), timeout / 2)`.
  #[must_use]
  pub const fn of(timeout_nanos: i64) -> i64 {
    if timeout_nanos > Self::ONE_SECOND_NANOS {
      Self::ONE_SECOND_NANOS
    } else {
      let eighth = timeout_nanos / 8;
      let lower = if eighth > Self::MIN_NANOS { eighth } else { Self::MIN_NANOS };
      let half = timeout_nanos / 2;
      if lower < half {
        lower
      } else {
        half
      }
    }
  }
}
