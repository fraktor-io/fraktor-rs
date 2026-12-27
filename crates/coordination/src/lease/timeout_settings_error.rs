// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Why the timeouts of a lease cannot be read.

use core::{error::Error, fmt, time::Duration};

/// The failure of [`TimeoutSettings::from_config`](super::TimeoutSettings::from_config).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TimeoutSettingsError {
  /// The section has no value for a key.
  Missing {
    /// The key.
    key: &'static str,
  },
  /// The interval is not shorter than half the timeout (`TimeoutSettings.scala:29`).
  HeartbeatIntervalTooLong {
    /// The timeout.
    heartbeat_timeout: Duration,
  },
}

impl fmt::Display for TimeoutSettingsError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Missing { key } => write!(formatter, "No configuration setting found for key '{key}'"),
      | Self::HeartbeatIntervalTooLong { .. } => {
        formatter.write_str("requirement failed: heartbeat-interval must be less than half heartbeat-timeout")
      },
    }
  }
}

impl Error for TimeoutSettingsError {}
