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

//! The random numbers the kernel draws where it has no source of entropy.

use core::fmt;

use portable_atomic::{AtomicUsize, Ordering};

#[cfg(test)]
#[path = "draw_count_test.rs"]
mod tests;

/// What the state of SplitMix64 moves on by with each draw.
const INCREMENT: u64 = 0x9E37_79B9_7F4A_7C15;

/// Counts the draws from a SplitMix64 sequence, for contexts that share it.
///
/// The state after `n` draws is `seed + n * INCREMENT`, so the count is all
/// that the contexts have to share. It has the width of a pointer: a 64-bit
/// atomic takes a spin lock inside `portable-atomic` on a target whose
/// compare-and-set has 32 bits, and an interrupt that preempts the owner of
/// that lock never gets it (#2535). There the sequence starts over after 2^32
/// draws.
pub(crate) struct DrawCount(AtomicUsize);

impl DrawCount {
  pub(crate) const fn new() -> Self {
    Self(AtomicUsize::new(0))
  }

  /// Takes the next state of the sequence that starts at `seed`.
  pub(crate) fn next_state(&self, seed: u64) -> u64 {
    let drawn = self.0.fetch_add(1, Ordering::Relaxed) as u64;
    seed.wrapping_add(drawn.wrapping_mul(INCREMENT))
  }

  /// Draws the next number of the sequence that starts at `seed`.
  pub(crate) fn next_u64(&self, seed: u64) -> u64 {
    draw(&mut self.next_state(seed))
  }

  /// Starts the sequence over.
  pub(crate) fn restart(&self) {
    self.0.store(0, Ordering::Relaxed);
  }
}

// Not derived: the loom tests build this with an atomic that has no `Debug`.
impl fmt::Debug for DrawCount {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_tuple("DrawCount").field(&self.0.load(Ordering::Relaxed)).finish()
  }
}

/// Moves `state` on and returns the number drawn, as SplitMix64 does.
pub(crate) fn draw(state: &mut u64) -> u64 {
  *state = state.wrapping_add(INCREMENT);
  let mut z = *state;
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^ (z >> 31)
}
