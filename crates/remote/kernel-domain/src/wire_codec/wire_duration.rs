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

//! A length of time on the wire (`WireFormats.proto:164-167`, `MiscMessageSerializer.scala:303-305,667-668`).

use super::WireDurationUnit;

/// A `WireFormats.FiniteDuration`: a signed number of units.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireDuration {
  value: i64,
  unit: WireDurationUnit,
}

impl WireDuration {
  /// The largest `int64`. It bounds the number of units on the wire, and Scala's `FiniteDuration` holds
  /// no more nanoseconds than this.
  const INT64_MAX: u128 = 9_223_372_036_854_775_807;

  /// A length of `value` units, as it was read from the wire.
  #[must_use]
  pub const fn new(value: i64, unit: WireDurationUnit) -> Self {
    Self { value, unit }
  }

  /// Writes `nanos` in the largest unit that keeps it exact; `None` when the number of units does not
  /// fit an `int64`.
  ///
  /// Pekko writes the unit the program used, which a Rust duration does not keep, and compares
  /// durations by their length. The number of units is what is bounded here, so a length that
  /// [`Self::decode_to_nanos`] refuses can still be written in a large unit.
  #[must_use]
  pub const fn encode_nanos(nanos: u128) -> Option<Self> {
    let unit = WireDurationUnit::largest_exact(nanos);
    let value = nanos / unit.nanos();
    if value > Self::INT64_MAX {
      return None;
    }
    Some(Self { value: value as i64, unit })
  }

  /// The length in nanoseconds; `None` when it is negative, which a Rust duration cannot be, or longer
  /// than Scala's `FiniteDuration` can hold.
  #[must_use]
  pub const fn decode_to_nanos(self) -> Option<u64> {
    if self.value < 0 {
      return None;
    }
    let nanos = self.value as u128 * self.unit.nanos();
    if nanos > Self::INT64_MAX {
      return None;
    }
    Some(nanos as u64)
  }

  /// The number of units.
  #[must_use]
  pub const fn value(self) -> i64 {
    self.value
  }

  /// The unit.
  #[must_use]
  pub const fn unit(self) -> WireDurationUnit {
    self.unit
  }
}
