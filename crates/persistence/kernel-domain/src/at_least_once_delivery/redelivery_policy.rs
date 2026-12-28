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

//! Redelivery timing of unconfirmed deliveries (`AtLeastOnceDelivery.scala:323-346`).

/// Decides which unconfirmed deliveries are redelivered on a redelivery tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RedeliveryPolicy {
  redeliver_interval: u64,
  burst_limit: u64,
  warn_after_attempts: u64,
}

impl RedeliveryPolicy {
  /// Redelivers after `redeliver_interval` time units, at most `burst_limit` deliveries per
  /// tick, and warns when a delivery was sent `warn_after_attempts` times without a confirm.
  #[must_use]
  pub const fn new(redeliver_interval: u64, burst_limit: u64, warn_after_attempts: u64) -> Self {
    Self { redeliver_interval, burst_limit, warn_after_attempts }
  }

  /// Returns `true` when a delivery last sent at `sent_at` is overdue at `now`, that is when
  /// `sent_at + redeliver_interval <= now`. A delivery that was never sent (`None`) is overdue at
  /// any time.
  #[must_use]
  pub const fn is_overdue(self, sent_at: Option<u64>, now: u64) -> bool {
    match sent_at {
      | None => true,
      | Some(sent_at) => match now.checked_sub(self.redeliver_interval) {
        | Some(deadline) => sent_at <= deadline,
        | None => false,
      },
    }
  }

  /// Returns `true` when a tick that has already redelivered `redelivered` deliveries may
  /// redeliver one more.
  #[must_use]
  pub const fn within_burst(self, redelivered: u64) -> bool {
    redelivered < self.burst_limit
  }

  /// Returns `true` when redelivering a delivery already sent `attempt` times raises the
  /// unconfirmed warning; the attempt count only grows, so a delivery warns once.
  #[must_use]
  pub const fn warns_at(self, attempt: u64) -> bool {
    attempt == self.warn_after_attempts
  }
}
