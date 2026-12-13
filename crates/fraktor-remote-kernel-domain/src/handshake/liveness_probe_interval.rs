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

//! The liveness probe timer in `ArteryTransport.scala:849-880`.

use crate::framing::StreamId;

/// The interval and lane for the outbound liveness probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LivenessProbeInterval;

impl LivenessProbeInterval {
  /// Probing occurs only on the control lane.
  #[must_use]
  pub const fn is_enabled(stream: StreamId) -> bool {
    matches!(stream, StreamId::Control)
  }

  /// The larger of one tenth of the idle quarantine threshold and the retry interval.
  #[must_use]
  pub const fn nanos(quarantine_idle: u128, retry: u128) -> u128 {
    let idle_interval = quarantine_idle / 10;
    if idle_interval > retry {
      idle_interval
    } else {
      retry
    }
  }
}
