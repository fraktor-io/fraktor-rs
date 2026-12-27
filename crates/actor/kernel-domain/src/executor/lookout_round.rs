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

//! Pure rule by which a lookout makes its rounds longer while its wake-ups gather.

/// The rounds of a lookout, which wakes a runtime while a task waits.
///
/// Each round lasts one base time for each holder: the lookout itself, and each of its
/// wake-ups that has not run yet. So few of them gather while all threads are busy. A
/// lookout that holds on to itself never makes a round shorter than the base time.
#[derive(Clone, Copy)]
pub struct LookoutRound {
  base_millis: u64,
}

impl LookoutRound {
  /// Rounds that last `base_millis` while no wake-up is on its way.
  #[must_use]
  pub const fn new(base_millis: u64) -> Self {
    Self { base_millis }
  }

  /// How many milliseconds the next round lasts with `holders`, `u64::MAX` at most.
  #[must_use]
  pub const fn millis(self, holders: usize) -> u64 {
    // No target of Rust has a `usize` wider than 64 bits, so the cast keeps every count.
    // Aeneas has no model of `u64::saturating_mul`, but it has one of `checked_mul`.
    match self.base_millis.checked_mul(holders as u64) {
      | Some(millis) => millis,
      | None => u64::MAX,
    }
  }
}
