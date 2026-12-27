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

//! Segment cursor of `Interleave` (`Graph.scala:475-535`).

use super::InterleaveConfigError;

/// Mirrors `Interleave`'s `counter`, `currentUpstreamIndex` and `runningUpstreams`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InterleaveCursor {
  /// Elements pushed from the current input in this segment.
  pub counter: u32,
  /// Elements taken from one input before switching.
  pub segment_size: u32,
  /// Index of the current input.
  pub current: u32,
  /// Number of inputs.
  pub input_ports: u32,
  /// Inputs that have not completed.
  pub running: u32,
}

impl InterleaveCursor {
  /// Creates a cursor, rejecting zero inputs or a zero segment size (`Graph.scala:470-471`).
  ///
  /// # Errors
  ///
  /// Returns [`InterleaveConfigError::NoInputPorts`] when `input_ports` is zero, and otherwise
  /// [`InterleaveConfigError::ZeroSegmentSize`] when `segment_size` is zero.
  pub const fn new(input_ports: u32, segment_size: u32) -> Result<Self, InterleaveConfigError> {
    if input_ports == 0 {
      Err(InterleaveConfigError::NoInputPorts)
    } else if segment_size == 0 {
      Err(InterleaveConfigError::ZeroSegmentSize)
    } else {
      Ok(Self { counter: 0, segment_size, current: 0, input_ports, running: input_ports })
    }
  }

  /// Records a push from the current input; returns the next cursor and whether the segment
  /// is full and the stage must switch input (`Graph.scala:509-511`).
  #[must_use]
  pub const fn on_push(self) -> (Self, bool) {
    let counter = self.counter + 1;
    if counter >= self.segment_size {
      (Self { counter: 0, ..self }, true)
    } else {
      (Self { counter, ..self }, false)
    }
  }

  /// Returns the input after `index`, wrapping around (`Graph.scala:483-486`).
  #[must_use]
  pub const fn successor(self, index: u32) -> u32 {
    if index + 1 >= self.input_ports {
      0
    } else {
      index + 1
    }
  }

  /// Switches to input `index` and resets the segment counter (`Graph.scala:496-497`).
  #[must_use]
  pub const fn switch_to(self, index: u32) -> Self {
    Self { counter: 0, current: index, ..self }
  }

  /// Records an input completion (`Graph.scala:514-516`).
  #[must_use]
  pub const fn on_upstream_finish(self) -> Self {
    let running = if self.running > 0 { self.running - 1 } else { 0 };
    Self { running, ..self }
  }

  /// Returns `true` when every input has completed.
  #[must_use]
  pub const fn upstreams_closed(self) -> bool {
    self.running == 0
  }
}
