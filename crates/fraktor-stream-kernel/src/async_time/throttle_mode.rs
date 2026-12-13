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

//! Throttle mode of the stream API (`ThrottleMode.scala:24-50`).

use fraktor_stream_kernel_domain::async_time::ThrottleMode as DomainThrottleMode;

/// How a throttle reacts when an element arrives before enough tokens are available
/// (`org.apache.pekko.stream.ThrottleMode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThrottleMode {
  /// Delays the element until the tokens arrive (`ThrottleMode.Shaping`).
  Shaping,
  /// Fails the stream with a [`RateExceededError`](super::RateExceededError)
  /// (`ThrottleMode.Enforcing`).
  Enforcing,
}

impl ThrottleMode {
  /// Returns the mode the pure throttle judgments take.
  pub(crate) const fn to_domain(self) -> DomainThrottleMode {
    match self {
      | Self::Shaping => DomainThrottleMode::Shaping,
      | Self::Enforcing => DomainThrottleMode::Enforcing,
    }
  }
}
