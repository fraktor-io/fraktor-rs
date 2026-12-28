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

//! Pure candidate-selection and completion state machine for tail-chopping.

use super::TailChoppingStep;

#[cfg(test)]
#[path = "tail_chopping_schedule_test.rs"]
mod tests;

/// Pure state machine tracking candidate indices and single-winner completion
/// for `org.apache.pekko.routing.TailChoppingRoutees` (`TailChopping.scala:544-575`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct TailChoppingSchedule {
  routee_count: usize,
  next_index: usize,
  completed: bool,
}

impl TailChoppingSchedule {
  /// Creates a schedule for `routee_count` shuffled routees.
  #[must_use]
  pub const fn new(routee_count: usize) -> Self {
    Self { routee_count, next_index: 0, completed: false }
  }

  /// Returns the total number of routees in this request.
  #[must_use]
  pub const fn routee_count(&self) -> usize {
    self.routee_count
  }

  /// Returns the next candidate index to be sent.
  #[must_use]
  pub const fn next_index(&self) -> usize {
    self.next_index
  }

  /// Returns whether this request has already completed.
  #[must_use]
  pub const fn is_completed(&self) -> bool {
    self.completed
  }

  /// Advances the schedule by one send attempt and returns the step to execute.
  #[must_use]
  pub fn next_candidate(&mut self) -> TailChoppingStep {
    if self.completed {
      TailChoppingStep::AlreadyCompleted
    } else if self.next_index < self.routee_count {
      let idx = self.next_index;
      self.next_index += 1;
      TailChoppingStep::SendTo(idx)
    } else {
      TailChoppingStep::Exhausted
    }
  }

  /// Returns whether another `interval` timer should be armed after a send.
  #[must_use]
  pub fn should_arm_next_interval(&self) -> bool {
    !self.completed && self.next_index < self.routee_count
  }

  /// Marks this request completed. Returns `true` only on the first completion,
  /// ensuring single-winner delivery.
  #[must_use]
  pub fn complete(&mut self) -> bool {
    if self.completed {
      false
    } else {
      self.completed = true;
      true
    }
  }

  /// Returns whether a timeout duration (in nanoseconds) is strictly positive.
  #[must_use]
  pub fn is_positive_duration(nanos: u64) -> bool {
    nanos > 0
  }
}
