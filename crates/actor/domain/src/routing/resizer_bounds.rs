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

//! The pure bound and schedule judgments of `DefaultResizer`.

#[cfg(test)]
#[path = "resizer_bounds_test.rs"]
mod tests;

/// The pool size bounds and resize interval of a default resizer.
///
/// Mirrors the pure integer judgments of `org.apache.pekko.routing.DefaultResizer`:
/// `isTimeForResize`, `clamp`, and the bound correction of `capacity`
/// (`routing/Resizer.scala:145-171`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ResizerBounds {
  lower_bound: u32,
  upper_bound: u32,
  messages_per_resize: u32,
}

impl ResizerBounds {
  /// Creates the bounds and resize interval.
  #[must_use]
  pub const fn new(lower_bound: u32, upper_bound: u32, messages_per_resize: u32) -> Self {
    Self { lower_bound, upper_bound, messages_per_resize }
  }

  /// The lower bound of the pool size.
  #[must_use]
  pub const fn lower_bound(&self) -> u32 {
    self.lower_bound
  }

  /// The upper bound of the pool size.
  #[must_use]
  pub const fn upper_bound(&self) -> u32 {
    self.upper_bound
  }

  /// The number of messages between resizes.
  #[must_use]
  pub const fn messages_per_resize(&self) -> u32 {
    self.messages_per_resize
  }

  /// Whether a resize is due at `message_counter`.
  ///
  /// Mirrors `DefaultResizer.isTimeForResize`: true at counter 0 (the initial
  /// resize) and at every multiple of `messages_per_resize`.
  #[must_use]
  pub fn is_time_for_resize(&self, message_counter: u64) -> bool {
    let interval = self.messages_per_resize as u64;
    if interval == 0 {
      false
    } else {
      let rem = message_counter % interval;
      rem == 0
    }
  }

  /// Clamps a proposed pool size to `[lower_bound, upper_bound]`.
  ///
  /// Mirrors `DefaultResizer.clamp`.
  #[must_use]
  pub fn clamp_size(&self, proposed_size: i32) -> i32 {
    let lower = bound_as_int(self.lower_bound);
    let upper = bound_as_int(self.upper_bound);
    if proposed_size < lower {
      lower
    } else if proposed_size > upper {
      upper
    } else {
      proposed_size
    }
  }

  /// Corrects a proposed `delta` from `current_size` so that the resulting
  /// pool size stays within `[lower_bound, upper_bound]`.
  ///
  /// Mirrors the bound correction at the end of `DefaultResizer.capacity`:
  /// when `current_size` is below `lower_bound` (for instance a deployment
  /// section's default `nr-of-instances = 1` with `lower-bound = 2`), a
  /// zero `delta` is raised to `lower_bound - current_size`.
  #[must_use]
  pub fn clamp_delta(&self, current_size: i32, delta: i32) -> i32 {
    let proposed = current_size.wrapping_add(delta);
    let lower = bound_as_int(self.lower_bound);
    let upper = bound_as_int(self.upper_bound);
    if proposed < lower {
      delta.wrapping_add(lower.wrapping_sub(proposed))
    } else if proposed > upper {
      delta.wrapping_sub(proposed.wrapping_sub(upper))
    } else {
      delta
    }
  }
}

/// A bound as Pekko's `Int` (`i32`), saturated at `i32::MAX`.
fn bound_as_int(bound: u32) -> i32 {
  if bound > i32::MAX as u32 {
    i32::MAX
  } else {
    bound as i32
  }
}
