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

//! The resolved positive and negative cache policies.

use core::time::Duration;

use fraktor_actor_domain::dns::CacheLifetime;

use super::Ttl;

/// How long a record is cached.
///
/// Mirrors `org.apache.pekko.io.dns.CachePolicy`, which is `Never`, `Forever`,
/// or a [`Ttl`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CachePolicy {
  /// Do not cache.
  Never,
  /// Cache forever.
  Forever,
  /// Cache for the given TTL.
  Ttl(Ttl),
}

impl CachePolicy {
  /// Returns the shorter one of two policies, in the order of `CachePolicyIsOrdered`.
  pub(crate) fn shorter(self, other: Self) -> Self {
    if other.lifetime().is_shorter_than(self.lifetime()) {
      other
    } else {
      self
    }
  }

  /// Returns the lifetime in whole milliseconds, which is how the cache counts.
  pub(crate) fn lifetime(self) -> CacheLifetime {
    match self {
      | Self::Never => CacheLifetime::Never,
      | Self::Forever => CacheLifetime::Forever,
      | Self::Ttl(ttl) => CacheLifetime::Millis(whole_millis(ttl.value())),
    }
  }
}

/// The whole milliseconds of `duration`, or the largest number there is.
pub(crate) fn whole_millis(duration: Duration) -> i64 {
  i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}
