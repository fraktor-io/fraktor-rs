// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! How long an entry of the DNS cache is kept.

use super::CacheDeadline;

#[cfg(test)]
#[path = "cache_lifetime_test.rs"]
mod tests;

/// How long an entry is answered from the time at which it was put.
///
/// Mirrors the three kinds of `CachePolicy` as `SimpleDnsCache.Cache.put` reads them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheLifetime {
  /// The entry is never answered.
  Never,
  /// The entry is always answered.
  Forever,
  /// The entry is answered for this many milliseconds.
  Millis(i64),
}

impl CacheLifetime {
  /// Returns the deadline of an entry that is put at `now_millis`.
  ///
  /// `Never` ends one millisecond before `now_millis`, and `Forever` ends at the largest time there is.
  /// A deadline outside the range of times becomes the nearest time in it.
  #[must_use]
  pub const fn deadline(self, now_millis: i64) -> CacheDeadline {
    match self {
      | Self::Never => CacheDeadline::at(now_millis.saturating_sub(1)),
      | Self::Forever => CacheDeadline::at(i64::MAX),
      | Self::Millis(millis) => CacheDeadline::at(now_millis.saturating_add(millis)),
    }
  }

  /// Returns whether this lifetime is shorter than `other`.
  ///
  /// Mirrors `CachePolicyIsOrdered`: `Never` is the shortest, `Forever` the longest, and the others are
  /// ordered by their milliseconds.
  #[must_use]
  pub const fn is_shorter_than(self, other: Self) -> bool {
    match (self, other) {
      | (Self::Never, Self::Never) | (Self::Forever, _) => false,
      | (Self::Never, _) | (Self::Millis(_), Self::Forever) => true,
      | (Self::Millis(_), Self::Never) => false,
      | (Self::Millis(millis), Self::Millis(other)) => millis < other,
    }
  }
}
