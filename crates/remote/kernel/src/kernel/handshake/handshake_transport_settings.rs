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

//! The handshake settings of the Artery transport (`reference.conf` `handshake-timeout`,
//! `handshake-retry-interval`, `inject-handshake-interval`, `quarantine-idle-outbound-after`).

use core::time::Duration;

use fraktor_remote_kernel_domain::{framing::StreamId, handshake::LivenessProbeInterval};

use super::HandshakeSettings;

/// The transport settings the handshake stage of every lane is made from (`ArteryTransport.scala:849-880`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandshakeTransportSettings {
  /// `handshake-timeout`.
  pub handshake_timeout: Duration,
  /// `handshake-retry-interval`.
  pub handshake_retry_interval: Duration,
  /// `inject-handshake-interval`.
  pub inject_handshake_interval: Duration,
  /// `quarantine-idle-outbound-after`.
  pub quarantine_idle_outbound_after: Duration,
}

impl HandshakeTransportSettings {
  /// The defaults of `reference.conf`: 20 s, 1 s, 1 s, and 6 hours.
  pub const DEFAULT: Self = Self {
    handshake_timeout: Duration::from_secs(20),
    handshake_retry_interval: Duration::from_secs(1),
    inject_handshake_interval: Duration::from_secs(1),
    quarantine_idle_outbound_after: Duration::from_secs(6 * 60 * 60),
  };

  /// The liveness probe interval of the control lane: the larger of
  /// `quarantine-idle-outbound-after / 10` and `handshake-retry-interval` (`ArteryTransport.scala:865-866`).
  #[must_use]
  pub fn liveness_probe_interval(&self) -> Duration {
    let nanos = LivenessProbeInterval::nanos(
      self.quarantine_idle_outbound_after.as_nanos(),
      self.handshake_retry_interval.as_nanos(),
    );
    // The result is bounded by the larger input Duration.
    Duration::new((nanos / 1_000_000_000) as u64, (nanos % 1_000_000_000) as u32)
  }

  /// The stage settings of the lane of `stream`: only the control stream probes liveness; the
  /// ordinary and large lanes pass `Duration.Undefined` (`ArteryTransport.scala:849-859,865-880`).
  #[must_use]
  pub fn lane(&self, stream: StreamId) -> HandshakeSettings {
    HandshakeSettings {
      timeout: self.handshake_timeout,
      retry_interval: self.handshake_retry_interval,
      inject_interval: self.inject_handshake_interval,
      liveness_probe_interval: LivenessProbeInterval::is_enabled(stream).then(|| self.liveness_probe_interval()),
    }
  }

  /// The stage settings of the control lane (`ArteryTransport.scala:865-880`).
  #[must_use]
  pub fn control_lane(&self) -> HandshakeSettings {
    self.lane(StreamId::Control)
  }
}
