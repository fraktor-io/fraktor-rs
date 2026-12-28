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

use super::PendingRestart;

/// Exponential delays between a failed write and the restart of the actor.
///
/// The number of restarts is unlimited unless [`Self::with_max_restarts`] sets one. The delay has
/// no random part, because the kernel has no source of randomness.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalFailureBackoff {
  min: Duration,
  max: Duration,
  max_restarts: Option<u32>,
}

impl JournalFailureBackoff {
  /// Creates a backoff that starts at `min` and doubles up to `max`.
  ///
  /// Returns `None` unless `0 < min <= max`.
  #[must_use]
  pub const fn new(min: Duration, max: Duration) -> Option<Self> {
    if min.is_zero() || min.as_nanos() > max.as_nanos() {
      None
    } else {
      Some(Self { min, max, max_restarts: None })
    }
  }

  /// Stops the actor after `max_restarts` restarts without a successful write.
  #[must_use]
  pub const fn with_max_restarts(mut self, max_restarts: NonZeroU32) -> Self {
    self.max_restarts = Some(max_restarts.get());
    self
  }

  /// Returns the delay before restart number `attempt`, counted from 1: `min` doubled
  /// `attempt - 1` times, but at most `max` (`Supervision.scala:189-201`).
  #[must_use]
  pub const fn delay(self, attempt: u32) -> Duration {
    let doublings = attempt.saturating_sub(1);
    let min = self.min.as_nanos();
    if doublings >= u128::BITS || min > self.max.as_nanos() >> doublings {
      self.max
    } else {
      Duration::from_nanos_u128(min << doublings)
    }
  }

  /// Returns the restart that follows `restarts` restarts without a successful write, or `None`
  /// if that is the maximum number of restarts.
  #[must_use]
  pub const fn next_restart(self, restarts: u32) -> Option<PendingRestart> {
    match self.max_restarts {
      | Some(max_restarts) if restarts >= max_restarts => None,
      | _ => {
        let attempt = restarts.saturating_add(1);
        Some(PendingRestart { attempt, delay: self.delay(attempt) })
      },
    }
  }
}
