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

//! Validation errors for failure detector configuration (`DeadlineFailureDetector.scala:55-56`,
//! `PhiAccrualFailureDetector.scala:105-109,262-267`).

use core::fmt;

/// Rejected configuration parameter when constructing a failure detector or its history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureDetectorError {
  /// `heartbeat-interval` must be strictly greater than zero.
  NonPositiveHeartbeatInterval,
  /// `threshold` must be finite and strictly greater than zero.
  NonPositiveThreshold,
  /// `max-sample-size` must be at least 1.
  ZeroMaxSampleSize,
  /// `min-std-deviation` must be strictly greater than zero.
  NonPositiveMinStdDeviation,
  /// `first-heartbeat-estimate` must be strictly greater than zero.
  NonPositiveFirstHeartbeatEstimate,
}

impl fmt::Display for FailureDetectorError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let msg = match self {
      | Self::NonPositiveHeartbeatInterval => "failure-detector.heartbeat-interval must be > 0 s",
      | Self::NonPositiveThreshold => "failure-detector.threshold must be > 0",
      | Self::ZeroMaxSampleSize => "failure-detector.max-sample-size must be > 0",
      | Self::NonPositiveMinStdDeviation => "failure-detector.min-std-deviation must be > 0",
      | Self::NonPositiveFirstHeartbeatEstimate => "failure-detector.heartbeat-interval must be > 0",
    };
    formatter.write_str(msg)
  }
}
