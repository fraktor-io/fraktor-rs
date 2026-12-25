// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Timing settings for Artery outbound idle shutdown (`ArterySettings.scala:182-205`).

use core::time::Duration;

use crate::kernel::artery::artery_settings::AdvancedSettings;

/// Outbound idle shutdown timing settings (`pekko.remote.artery.advanced`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdleShutdownSettings {
  pub(super) stop_idle_outbound_after: Duration,
  pub(super) quarantine_idle_outbound_after: Duration,
  pub(super) connection_timeout: Duration,
  pub(super) stop_quarantined_after_idle: Duration,
  pub(super) remove_quarantined_association_after: Duration,
}

impl IdleShutdownSettings {
  /// Creates settings with `reference.conf` defaults for the connection timeout (`5 s`),
  /// `stop-quarantined-after-idle` (`3 s`), and `remove-quarantined-association-after` (`1 h`).
  ///
  /// Returns `None` when `stop_idle_outbound_after` is zero or `quarantine_idle_outbound_after`
  /// is not greater than it, as Pekko's `requiring` checks reject both.
  #[must_use]
  pub const fn new(stop_idle_outbound_after: Duration, quarantine_idle_outbound_after: Duration) -> Option<Self> {
    if stop_idle_outbound_after.is_zero()
      || quarantine_idle_outbound_after.as_nanos() <= stop_idle_outbound_after.as_nanos()
    {
      return None;
    }
    Some(Self {
      stop_idle_outbound_after,
      quarantine_idle_outbound_after,
      connection_timeout: Duration::from_secs(5),
      stop_quarantined_after_idle: Duration::from_secs(3),
      remove_quarantined_association_after: Duration::from_secs(60 * 60),
    })
  }

  /// Takes the checked `advanced` settings; the connection timeout is the one of `advanced.tcp`.
  pub(crate) const fn from_advanced(advanced: &AdvancedSettings) -> Self {
    let values = advanced.values();
    Self {
      stop_idle_outbound_after: values.stop_idle_outbound_after,
      quarantine_idle_outbound_after: values.quarantine_idle_outbound_after,
      connection_timeout: values.tcp.connection_timeout,
      stop_quarantined_after_idle: values.stop_quarantined_after_idle,
      remove_quarantined_association_after: values.remove_quarantined_association_after,
    }
  }

  /// Replaces the transport connection timeout used for the idle timer's initial delay.
  #[must_use]
  pub const fn with_connection_timeout(mut self, connection_timeout: Duration) -> Self {
    self.connection_timeout = connection_timeout;
    self
  }

  /// Replaces `stop-quarantined-after-idle`, returning `None` when it is zero.
  #[must_use]
  pub const fn with_stop_quarantined_after_idle(mut self, after: Duration) -> Option<Self> {
    if after.is_zero() {
      return None;
    }
    self.stop_quarantined_after_idle = after;
    Some(self)
  }

  /// Replaces `remove-quarantined-association-after`, returning `None` when it is zero.
  #[must_use]
  pub const fn with_remove_quarantined_association_after(mut self, after: Duration) -> Option<Self> {
    if after.is_zero() {
      return None;
    }
    self.remove_quarantined_association_after = after;
    Some(self)
  }

  /// Initial delay of the idle timer: `max(connection-timeout, stop-idle-outbound-after) + 1 s`.
  pub(super) fn idle_timer_initial_delay(&self) -> Duration {
    let base = if self.connection_timeout > self.stop_idle_outbound_after {
      self.connection_timeout
    } else {
      self.stop_idle_outbound_after
    };
    base.saturating_add(Duration::from_secs(1))
  }

  /// Fixed delay between idle timer ticks: half of `stop-idle-outbound-after`, at least 1 ns.
  pub(super) fn idle_timer_interval(&self) -> Duration {
    let half = self.stop_idle_outbound_after / 2;
    if half.is_zero() {
      Duration::from_nanos(1)
    } else {
      half
    }
  }
}
