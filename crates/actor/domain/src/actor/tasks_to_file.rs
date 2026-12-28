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

//! How many queued tasks a scheduling call may file (#2276).

#[cfg(test)]
#[path = "tasks_to_file_test.rs"]
mod tests;

/// Returns how many of the `waiting` tasks at the front of the queue were
/// scheduled by the time `noted` tasks had been, when `scheduled` have been
/// scheduled by now.
///
/// A call notes the count before it reads the clock. The delay of a task
/// scheduled later would start in the past, so the call leaves that task in
/// the queue. Both counts wrap around, and their difference does not.
#[must_use]
pub const fn tasks_to_file(scheduled: u64, noted: u64, waiting: usize) -> usize {
  let later = scheduled.wrapping_sub(noted);
  if later >= waiting as u64 {
    0
  } else {
    waiting - later as usize
  }
}
