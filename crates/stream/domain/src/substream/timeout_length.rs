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

//! The subscription timeout as the messages of a substream write it
//! (`StreamOfStreams.scala:301-305`, `:933-937`).

use core::{fmt, time::Duration};

use super::TimeoutUnit;

const NANOS_PER_MILLI: u128 = 1_000_000;
const NANOS_PER_MICRO: u128 = 1_000;

/// Length and unit of a subscription timeout.
///
/// Pekko writes the timeout with `FiniteDuration.toString`, which keeps the unit that the value was
/// built with. It is not `toCoarsest`, which only the timeout operators call (`Timers.scala:73`). The
/// timeout of the settings is built in milliseconds (`ActorMaterializer.scala:399`), so five seconds
/// are "5000 milliseconds". A [`Duration`] has no unit of its own, so this type takes milliseconds,
/// and a finer unit only when milliseconds would lose a part of the value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeoutLength {
  length: u128,
  unit: TimeoutUnit,
}

impl TimeoutLength {
  /// Splits `nanos` into a length and the unit that holds it without a remainder.
  #[must_use]
  pub const fn of_nanos(nanos: u128) -> Self {
    if nanos.is_multiple_of(NANOS_PER_MILLI) {
      Self { length: nanos / NANOS_PER_MILLI, unit: TimeoutUnit::Milliseconds }
    } else if nanos.is_multiple_of(NANOS_PER_MICRO) {
      Self { length: nanos / NANOS_PER_MICRO, unit: TimeoutUnit::Microseconds }
    } else {
      Self { length: nanos, unit: TimeoutUnit::Nanoseconds }
    }
  }

  /// Returns `true` when the name of the unit takes no plural "s".
  #[must_use]
  pub const fn is_singular(&self) -> bool {
    self.length == 1
  }
}

impl From<Duration> for TimeoutLength {
  fn from(duration: Duration) -> Self {
    Self::of_nanos(duration.as_nanos())
  }
}

impl fmt::Display for TimeoutLength {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let unit = match self.unit {
      | TimeoutUnit::Milliseconds => "millisecond",
      | TimeoutUnit::Microseconds => "microsecond",
      | TimeoutUnit::Nanoseconds => "nanosecond",
    };
    let plural = if self.is_singular() { "" } else { "s" };
    write!(f, "{} {unit}{plural}", self.length)
  }
}
