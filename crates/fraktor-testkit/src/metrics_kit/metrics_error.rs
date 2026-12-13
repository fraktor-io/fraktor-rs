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

use core::fmt;
use std::error::Error;

/// Errors returned when registering or updating metrics in [`super::MetricsKit`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetricsError {
  /// An invalid argument or duplicate registration was supplied.
  InvalidArgument {
    /// Human-readable reason describing the invalid argument.
    reason: String,
  },
  /// A metric key is already registered with a different metric kind.
  KindConflict {
    /// Metric key that conflicted.
    key: String,
    /// Kind name of the existing registered metric.
    existing: &'static str,
    /// Kind name requested by the caller.
    requested: &'static str,
  },
  /// A value falls outside the representable range of an HDR histogram.
  HistogramValueOutOfRange {
    /// Rejected value.
    value: i64,
    /// Minimum value accepted by the histogram.
    lowest_discernible_value: i64,
    /// Maximum value accepted by the histogram.
    highest_trackable_value: i64,
  },
}

impl fmt::Display for MetricsError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::InvalidArgument { reason } => write!(f, "{reason}"),
      | Self::KindConflict { key, existing: _, requested } => {
        write!(f, "Key: [{key}] is already for different kind of metric! Was [{requested}], expected [{requested}]")
      },
      | Self::HistogramValueOutOfRange { value, lowest_discernible_value, highest_trackable_value } => {
        write!(
          f,
          "Given value {value} can not be stored in this histogram (min: {lowest_discernible_value}, max: {highest_trackable_value}}})"
        )
      },
    }
  }
}

impl Error for MetricsError {}
