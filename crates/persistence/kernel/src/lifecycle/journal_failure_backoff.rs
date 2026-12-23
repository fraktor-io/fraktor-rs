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

use core::{num::NonZeroU32, time::Duration};

/// Exponential delays between a failed write and the restart of the actor.
///
/// The number of restarts is unlimited unless [`Self::with_max_restarts`] sets one. The delay has
/// no random part, because the kernel has no source of randomness.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalFailureBackoff {
  min: Duration,
  max: Duration,
  max_restarts: Option<NonZeroU32>,
}

impl JournalFailureBackoff {
  /// Creates a backoff that starts at `min` and doubles up to `max`.
  ///
  /// Returns `None` unless `0 < min <= max`.
  #[must_use]
  pub fn new(min: Duration, max: Duration) -> Option<Self> {
    if min.is_zero() || min > max {
      return None;
    }
    Some(Self { min, max, max_restarts: None })
  }

  /// Stops the actor after `max_restarts` restarts without a successful write.
  #[must_use]
  pub const fn with_max_restarts(mut self, max_restarts: NonZeroU32) -> Self {
    self.max_restarts = Some(max_restarts);
    self
  }

  /// Returns the delay before restart number `attempt`, counted from 1, or `None` if the actor
  /// must stop instead.
  #[must_use]
  pub fn delay(&self, attempt: u32) -> Option<Duration> {
    if self.max_restarts.is_some_and(|max| attempt > max.get()) {
      return None;
    }
    let factor = 1_u32.checked_shl(attempt.saturating_sub(1)).unwrap_or(u32::MAX);
    Some(self.min.saturating_mul(factor).min(self.max))
  }
}
