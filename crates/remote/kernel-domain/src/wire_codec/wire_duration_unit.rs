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

//! The time units of the wire (`WireFormats.proto:154-162`, `MiscMessageSerializer.scala:293-301,657-665`).

/// A `WireFormats.TimeUnit`, which mirrors `java.util.concurrent.TimeUnit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireDurationUnit {
  /// `NANOSECONDS = 1`.
  Nanoseconds,
  /// `MICROSECONDS = 2`.
  Microseconds,
  /// `MILLISECONDS = 3`.
  Milliseconds,
  /// `SECONDS = 4`.
  Seconds,
  /// `MINUTES = 5`.
  Minutes,
  /// `HOURS = 6`.
  Hours,
  /// `DAYS = 7`.
  Days,
}

impl WireDurationUnit {
  /// The unit with the wire number `raw`; `None` outside `1..=7`.
  #[must_use]
  pub const fn from_wire(raw: u64) -> Option<Self> {
    match raw {
      | 1 => Some(Self::Nanoseconds),
      | 2 => Some(Self::Microseconds),
      | 3 => Some(Self::Milliseconds),
      | 4 => Some(Self::Seconds),
      | 5 => Some(Self::Minutes),
      | 6 => Some(Self::Hours),
      | 7 => Some(Self::Days),
      | _ => None,
    }
  }

  /// The wire number of the unit.
  #[must_use]
  pub const fn to_wire(self) -> u64 {
    match self {
      | Self::Nanoseconds => 1,
      | Self::Microseconds => 2,
      | Self::Milliseconds => 3,
      | Self::Seconds => 4,
      | Self::Minutes => 5,
      | Self::Hours => 6,
      | Self::Days => 7,
    }
  }

  /// The length of one unit in nanoseconds.
  #[must_use]
  pub const fn nanos(self) -> u128 {
    match self {
      | Self::Nanoseconds => 1,
      | Self::Microseconds => 1_000,
      | Self::Milliseconds => 1_000_000,
      | Self::Seconds => 1_000_000_000,
      | Self::Minutes => 60_000_000_000,
      | Self::Hours => 3_600_000_000_000,
      | Self::Days => 86_400_000_000_000,
    }
  }

  /// The largest unit that divides `nanos` without a remainder; [`Self::Days`] for zero.
  #[must_use]
  pub const fn largest_exact(nanos: u128) -> Self {
    if nanos.is_multiple_of(Self::Days.nanos()) {
      Self::Days
    } else if nanos.is_multiple_of(Self::Hours.nanos()) {
      Self::Hours
    } else if nanos.is_multiple_of(Self::Minutes.nanos()) {
      Self::Minutes
    } else if nanos.is_multiple_of(Self::Seconds.nanos()) {
      Self::Seconds
    } else if nanos.is_multiple_of(Self::Milliseconds.nanos()) {
      Self::Milliseconds
    } else if nanos.is_multiple_of(Self::Microseconds.nanos()) {
      Self::Microseconds
    } else {
      Self::Nanoseconds
    }
  }
}
