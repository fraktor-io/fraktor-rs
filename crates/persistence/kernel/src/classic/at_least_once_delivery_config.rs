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

//! Configuration for integrated at-least-once delivery on a classic persistent actor
//! (`AtLeastOnceDelivery.scala:214-245`, `reference.conf:25-39`).

use core::time::Duration;

use fraktor_persistence_kernel_domain::at_least_once_delivery::RedeliveryPolicy;

/// Settings governing redelivery interval, burst limit, warning threshold, and unconfirmed cap
/// for an [`EventsourcedActor`](super::EventsourcedActor) with integrated at-least-once delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AtLeastOnceDeliveryConfig {
  /// Interval between redelivery attempts (`redeliver-interval`, default `5s`).
  pub redeliver_interval: Duration,
  /// Maximum number of messages redelivered per tick (`redelivery-burst-limit`, default `10000`).
  pub redelivery_burst_limit: u64,
  /// Number of unconfirmed attempts before sending [`UnconfirmedWarning`](super::UnconfirmedWarning)
  /// (`warn-after-number-of-unconfirmed-attempts`, default `5`).
  pub warn_after_number_of_unconfirmed_attempts: u64,
  /// Maximum number of unconfirmed messages before `deliver` fails
  /// (`max-unconfirmed-messages`, default `100000`).
  pub max_unconfirmed_messages: u64,
}

impl AtLeastOnceDeliveryConfig {
  /// Creates defaults matching `pekko.persistence.at-least-once-delivery` (`reference.conf:25-39`).
  #[must_use]
  pub const fn new() -> Self {
    Self {
      redeliver_interval: Duration::from_secs(5),
      redelivery_burst_limit: 10_000,
      warn_after_number_of_unconfirmed_attempts: 5,
      max_unconfirmed_messages: 100_000,
    }
  }

  /// Converts the timing and burst thresholds to a pure [`RedeliveryPolicy`].
  #[must_use]
  pub fn redelivery_policy(&self) -> RedeliveryPolicy {
    let interval_nanos = u64::try_from(self.redeliver_interval.as_nanos()).unwrap_or(u64::MAX);
    RedeliveryPolicy::new(interval_nanos, self.redelivery_burst_limit, self.warn_after_number_of_unconfirmed_attempts)
  }
}

impl Default for AtLeastOnceDeliveryConfig {
  fn default() -> Self {
    Self::new()
  }
}
