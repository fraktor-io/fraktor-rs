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

//! Configuration errors of junction stages (`Graph.scala` `require` checks).

use core::{error::Error, fmt};

use fraktor_stream_domain::graph_ops::InterleaveConfigError;

/// Reason a junction stage rejects its configuration (Pekko's `IllegalArgumentException`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JunctionConfigError {
  /// The stage needs at least one port.
  NoPorts,
  /// `nonEagerCancelOutputs` requires `eagerCancel = true` (`Graph.scala:640-643`).
  NonEagerOutputsRequireEagerCancel,
  /// A `nonEagerCancelOutputs` index is not an output index (`Graph.scala:644-646`).
  NonEagerOutputOutOfRange(usize),
  /// Every priority must be positive (`Graph.scala:326`).
  NonPositivePriority,
  /// `segmentSize` must be positive (`Graph.scala:471`).
  ZeroSegmentSize,
  /// The port count does not fit the stage's `u32` counters.
  TooManyPorts(usize),
  /// `segmentSize` does not fit the interleave cursor's `u32` counter.
  SegmentSizeTooLarge(usize),
  /// The priorities add up to more than `u64::MAX`, so the weighted draw cannot represent them.
  PrioritySumOverflow,
}

impl JunctionConfigError {
  /// Validates a port count: at least one port, and no more than the `u32` counters hold.
  pub(crate) fn port_count(ports: usize) -> Result<u32, Self> {
    if ports == 0 {
      return Err(Self::NoPorts);
    }
    Self::any_port_count(ports)
  }

  /// Validates a port count that has no lower bound: no more than the `u32` counters hold.
  pub(crate) fn any_port_count(ports: usize) -> Result<u32, Self> {
    u32::try_from(ports).map_err(|_| Self::TooManyPorts(ports))
  }
}

impl From<InterleaveConfigError> for JunctionConfigError {
  fn from(error: InterleaveConfigError) -> Self {
    match error {
      | InterleaveConfigError::NoInputPorts => Self::NoPorts,
      | InterleaveConfigError::ZeroSegmentSize => Self::ZeroSegmentSize,
    }
  }
}

impl fmt::Display for JunctionConfigError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NoPorts => f.write_str("a junction must have one or more ports"),
      | Self::NonEagerOutputsRequireEagerCancel => f.write_str(
        "nonEagerCancelOutputs requires eagerCancel=true; with eagerCancel=false all outputs already behave non-eagerly",
      ),
      | Self::NonEagerOutputOutOfRange(index) => {
        write!(f, "nonEagerCancelOutputs index [{index}] must be an output index")
      },
      | Self::NonPositivePriority => f.write_str("priorities should be positive integers"),
      | Self::ZeroSegmentSize => f.write_str("segmentSize must be > 0"),
      | Self::TooManyPorts(ports) => write!(f, "a junction supports at most {} ports, got {ports}", u32::MAX),
      | Self::SegmentSizeTooLarge(size) => write!(f, "segmentSize must be at most {}, got {size}", u32::MAX),
      | Self::PrioritySumOverflow => f.write_str("the sum of the priorities must not exceed u64::MAX"),
    }
  }
}

impl Error for JunctionConfigError {}
