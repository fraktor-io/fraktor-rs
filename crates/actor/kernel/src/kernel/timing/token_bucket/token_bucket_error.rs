// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The failure of a token bucket that is given an invalid value.

use core::error::Error;
use core::fmt;

/// A value that a [`TokenBucket`](super::TokenBucket) does not accept.
///
/// Mirrors the `require` checks of Pekko's constructor and the check of
/// `offer` (`TokenBucket.scala:20-21`, `:55`). The values stay signed as in
/// Pekko, whose arithmetic wraps as a `Long`, so a type cannot rule them out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenBucketError {
  /// The capacity is negative.
  NegativeCapacity(i64),
  /// The time between two tokens is zero or negative.
  NonPositivePeriod(i64),
  /// The cost of an offered element is negative.
  NegativeCost(i64),
}

impl fmt::Display for TokenBucketError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NegativeCapacity(capacity) => write!(formatter, "Capacity must be non-negative, was {capacity}"),
      | Self::NonPositivePeriod(nanos) => {
        write!(formatter, "Time between tokens must be larger than zero nanoseconds, was {nanos}")
      },
      | Self::NegativeCost(cost) => write!(formatter, "Cost must be non-negative, was {cost}"),
    }
  }
}

impl Error for TokenBucketError {}
