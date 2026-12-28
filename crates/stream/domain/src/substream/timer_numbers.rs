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

use alloc::vec::Vec;

/// The numbers that stand for the subscription timers of `groupBy`.
///
/// Pekko books a timer under the key of its substream (`scheduleOnce(key, timeout)`,
/// `StreamOfStreams.scala:449` and `:502`), so two keys never share a timer. Here a number stands
/// for the key. The booked and the free numbers have none in common, and together they are the
/// numbers below `issued`, so a new number is never one that another key still has.
#[derive(Debug, PartialEq, Eq)]
pub struct TimerNumbers {
  /// How many numbers were ever made: the next new one.
  issued: u32,
  /// The numbers that were given back are the first `free_len` entries.
  free: Vec<u32>,
  free_len: usize,
}

impl TimerNumbers {
  /// Creates the state in which no number is booked.
  #[must_use]
  pub const fn new() -> Self {
    Self { issued: 0, free: Vec::new(), free_len: 0 }
  }

  /// Returns the number for a key that has the number `booked`, if any.
  ///
  /// A key that still has a timer keeps its number, because the new timer replaces the old one.
  /// Another key gets the number that was given back last, or a new one. `None` means that all
  /// numbers are booked.
  pub fn book(&mut self, booked: Option<u32>) -> Option<u32> {
    if booked.is_some() {
      return booked;
    }
    if self.free_len > 0 {
      self.free_len -= 1;
      return Some(self.free[self.free_len]);
    }
    if self.issued == u32::MAX {
      return None;
    }
    let number = self.issued;
    self.issued += 1;
    Some(number)
  }

  /// Gives back the `number` of a key whose timer was cancelled or fired.
  ///
  /// The caller gives a number back once, when it takes it from the key.
  pub fn release(&mut self, number: u32) {
    if self.free_len < self.free.len() {
      self.free[self.free_len] = number;
    } else {
      self.free.push(number);
    }
    self.free_len += 1;
  }
}

impl Default for TimerNumbers {
  fn default() -> Self {
    Self::new()
  }
}
