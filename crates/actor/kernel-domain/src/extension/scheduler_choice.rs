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

//! Which scheduler an extension uses that needs a tick of a certain length.

#[cfg(test)]
#[path = "scheduler_choice_test.rs"]
mod tests;

/// The bit of an `f64` that holds its sign. The bits below it hold the magnitude,
/// and a larger magnitude has larger bits.
const SIGN_BIT: u64 = 0x8000_0000_0000_0000;

/// The magnitude bits of the infinities. Those of a NaN are larger.
const INFINITY_BITS: u64 = 0x7FF0_0000_0000_0000;

/// The scheduler of an extension that needs a tick of a certain length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchedulerChoice {
  /// The extension uses the scheduler of the system.
  System,
  /// The extension starts a scheduler of its own.
  Dedicated,
}

impl SchedulerChoice {
  /// Chooses by the IEEE 754 bits (`f64::to_bits`) of the maximum frequency of the
  /// system's scheduler and of the frequency that the extension needs.
  ///
  /// Mirrors `system.scheduler.maxFrequency < 1.second / tickDuration`
  /// (`Cluster.scala:169`): the scheduler is a dedicated one only when the system's
  /// is slower. So a NaN on either side chooses the scheduler of the system, and
  /// `-0.0` is no slower than `0.0`.
  #[must_use]
  pub const fn decide(max_frequency: u64, needed_frequency: u64) -> Self {
    if Self::is_below(max_frequency, needed_frequency) {
      Self::Dedicated
    } else {
      Self::System
    }
  }

  /// Returns `one < other` for the numbers with these bits.
  const fn is_below(one: u64, other: u64) -> bool {
    let one_magnitude = Self::magnitude(one);
    let other_magnitude = Self::magnitude(other);
    if one_magnitude > INFINITY_BITS || other_magnitude > INFINITY_BITS {
      false
    } else if one < SIGN_BIT {
      other < SIGN_BIT && one_magnitude < other_magnitude
    } else if other < SIGN_BIT {
      one_magnitude > 0 || other_magnitude > 0
    } else {
      other_magnitude < one_magnitude
    }
  }

  const fn magnitude(bits: u64) -> u64 {
    if bits < SIGN_BIT {
      bits
    } else {
      bits - SIGN_BIT
    }
  }
}
