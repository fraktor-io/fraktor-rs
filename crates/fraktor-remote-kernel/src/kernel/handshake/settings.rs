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

//! The parameters of one outbound lane's handshake stage (`OutboundHandshake`,
//! `Handshake.scala:63-70`).

use core::time::Duration;

/// The intervals the `OutboundHandshake` stage of one lane takes. The transport computes them
/// from its settings with [`super::HandshakeTransportSettings::lane`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandshakeSettings {
  /// `timeout`: the lane fails when the handshake does not complete in time.
  pub timeout: Duration,
  /// `retryInterval`: the resend interval while waiting for the reply.
  pub retry_interval: Duration,
  /// `injectHandshakeInterval`: a `HandshakeReq` precedes the next user message after this.
  pub inject_interval: Duration,
  /// `livenessProbeInterval`: the idle time after which the lane probes the peer's liveness;
  /// `None` is `Duration.Undefined`, a lane without probes (`Handshake.scala:98-103`).
  pub liveness_probe_interval: Option<Duration>,
}
