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

//! Generation of one timer key of a `TimerGraphStageLogic` (`GraphStage.scala:1952-2102`).

#[cfg(test)]
#[path = "timer_slot_test.rs"]
mod tests;

/// The state of one timer key: the last issued generation, the active one, and whether
/// the active timer repeats.
///
/// Pekko tags every scheduled timer with a fresh id and, when a timer message arrives,
/// calls `onTimer` only if the key still maps to that id (`onInternalTimer`). A cancelled
/// or rescheduled timer whose message is already in flight is therefore dropped. The
/// generation here is that id; `0` means no timer is active.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimerSlot {
  generation: u64,
  active: u64,
  repeating: bool,
}

impl TimerSlot {
  /// Creates a slot that has never been scheduled.
  #[must_use]
  pub const fn new() -> Self {
    Self { generation: 0, active: 0, repeating: false }
  }

  /// Schedules a new timer on this key, replacing any active one, and returns the slot
  /// with the generation that tags the new timer (`scheduleOnce`, `scheduleWithFixedDelay`).
  #[must_use]
  pub const fn schedule(self, repeating: bool) -> (Self, u64) {
    let next = if self.generation == u64::MAX { 1 } else { self.generation + 1 };
    (Self { generation: next, active: next, repeating }, next)
  }

  /// Cancels the active timer of this key (`cancelTimer`).
  #[must_use]
  pub const fn cancel(self) -> Self {
    Self { generation: self.generation, active: 0, repeating: false }
  }

  /// Returns whether a timer is active on this key (`isTimerActive`).
  #[must_use]
  pub const fn is_active(self) -> bool {
    self.active != 0
  }

  /// Returns whether `generation` is the currently active timer of this key
  /// (`GraphStage.scala:1955,1966-1975`).
  ///
  /// Generation `0` marks an inactive slot, so an inactive slot is never current for any
  /// generation, including `0`.
  #[must_use]
  pub const fn is_current(self, generation: u64) -> bool {
    self.active != 0 && self.active == generation
  }

  /// Returns the generation of the active timer, `0` when none is active.
  #[must_use]
  pub const fn active_generation(self) -> u64 {
    self.active
  }

  /// Returns the last issued generation.
  #[must_use]
  pub const fn generation(self) -> u64 {
    self.generation
  }

  /// Delivers a timer message tagged with `generation` and returns the next slot and
  /// whether `onTimer` runs (`onInternalTimer`).
  ///
  /// Only the active generation fires; a once-timer is removed when it fires.
  #[must_use]
  pub const fn deliver(self, generation: u64) -> (Self, bool) {
    if self.is_current(generation) {
      if self.repeating {
        (self, true)
      } else {
        (Self { generation: self.generation, active: 0, repeating: false }, true)
      }
    } else {
      (self, false)
    }
  }
}

impl Default for TimerSlot {
  fn default() -> Self {
    Self::new()
  }
}
