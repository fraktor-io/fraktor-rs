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

//! Reason why a replay filter parameter was rejected (`ReplayFilter.scala:40-41`).

use core::{error::Error, fmt};

/// Rejection returned when [`super::ReplayFilterBounds::new`] receives a zero bound
/// (`ReplayFilter.scala:40-41`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplayFilterConfigError {
  /// `windowSize` was `0`, which Pekko refuses with `"windowSize must be > 0"`.
  ZeroWindowSize,
  /// `maxOldWriters` was `0`, which Pekko refuses with `"maxOldWriters must be > 0"`.
  ZeroMaxOldWriters,
}

impl fmt::Display for ReplayFilterConfigError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::ZeroWindowSize => f.write_str("windowSize must be > 0"),
      | Self::ZeroMaxOldWriters => f.write_str("maxOldWriters must be > 0"),
    }
  }
}

impl Error for ReplayFilterConfigError {}
