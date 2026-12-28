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

//! The ticks of a wheel in which no task is due.

#[cfg(test)]
#[path = "idle_ticks_test.rs"]
mod tests;

/// Returns how many of the `behind` ticks that a wheel is behind its clock it
/// can count at once, because no task is due in them.
///
/// `turn` is the number of buckets of the wheel. `soonest` is the lowest count
/// of ticks among the tasks in the buckets, or `None` when no task waits
/// there. Each time the wheel passes a bucket it takes a whole turn off the
/// counts in it, and it runs a task whose count is below a turn
/// (`LightArrayRevolverScheduler.scala:344-355`). While tasks wait, the answer
/// is a number of whole turns that no count is below: the wheel then stands at
/// the same bucket as before, and stepping through the ticks would have taken
/// the answer off every count.
///
/// # Panics
///
/// Panics when `turn` is zero and a task waits.
#[must_use]
pub const fn idle_ticks(behind: u64, turn: u64, soonest: Option<u64>) -> u64 {
  match soonest {
    | None => behind,
    | Some(soonest) => {
      let idle = if soonest < behind { soonest } else { behind };
      idle - idle % turn
    },
  }
}
