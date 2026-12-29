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

//! When an entry of the DNS cache expires.

#[cfg(test)]
#[path = "cache_deadline_test.rs"]
mod tests;

/// The first time, in milliseconds of the clock of the cache, at which an entry is no longer answered.
///
/// Mirrors `until` of `SimpleDnsCache.CacheEntry` and of `SimpleDnsCache.ExpiryEntry`. Deadlines are
/// ordered by time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CacheDeadline {
  millis: i64,
}

impl CacheDeadline {
  /// Returns the deadline at `millis`.
  pub(super) const fn at(millis: i64) -> Self {
    Self { millis }
  }

  /// Returns whether an entry with this deadline is still answered at `now_millis`. It is not at the
  /// deadline itself.
  ///
  /// Mirrors `isValid(clock)`.
  #[must_use]
  pub const fn is_live_at(self, now_millis: i64) -> bool {
    now_millis < self.millis
  }
}
