// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2021-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The failure of a call on a segmented recency list.

use core::{error::Error, fmt};

/// Why a [`SegmentedRecencyList`](super::SegmentedRecencyList) was not
/// created, or refused a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SegmentedRecencyListError {
  /// There is no limit, so the list would have no segment. Pekko does not
  /// check this, and such a list fails at its first update.
  NoSegment,
  /// The new limits do not have one limit per segment. Pekko does not check
  /// this, and a list with too few limits fails when it next reads one.
  SegmentCountChanged {
    /// The number of segments of the list.
    segments: usize,
    /// The number of new limits.
    limits: usize,
  },
  /// The list was created without a clock, so it keeps no overall recency.
  /// Pekko throws `UnsupportedOperationException`
  /// (`SegmentedRecencyList.scala:122`).
  OverallRecencyNotEnabled,
}

impl fmt::Display for SegmentedRecencyListError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NoSegment => f.write_str("a segmented recency list needs at least one segment"),
      | Self::SegmentCountChanged { segments, limits } => {
        write!(f, "the new limits must keep one limit per segment: {limits} limits for {segments} segments")
      },
      | Self::OverallRecencyNotEnabled => f.write_str("overall recency is not enabled"),
    }
  }
}

impl Error for SegmentedRecencyListError {}
