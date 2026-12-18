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

//! Inclusive sequence-number and timestamp bounds for selecting snapshots.

/// Inclusive selection bounds used when loading or deleting snapshots.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SnapshotSelection {
  /// Minimum sequence number (inclusive).
  pub min_sequence_nr: u64,
  /// Maximum sequence number (inclusive).
  pub max_sequence_nr: u64,
  /// Minimum timestamp in milliseconds since the Unix epoch (inclusive).
  pub min_timestamp_millis: u64,
  /// Maximum timestamp in milliseconds since the Unix epoch (inclusive).
  pub max_timestamp_millis: u64,
}

impl SnapshotSelection {
  /// Selects the latest available snapshot with unbounded upper limits.
  #[must_use]
  pub const fn latest() -> Self {
    Self { min_sequence_nr: 0, max_sequence_nr: u64::MAX, min_timestamp_millis: 0, max_timestamp_millis: u64::MAX }
  }

  /// Selects no snapshots (empty range).
  #[must_use]
  pub const fn none() -> Self {
    Self { min_sequence_nr: 1, max_sequence_nr: 0, min_timestamp_millis: 1, max_timestamp_millis: 0 }
  }

  /// Returns `true` if a snapshot with `sequence_nr` and `timestamp_millis` falls within bounds.
  #[must_use]
  pub const fn matches(self, sequence_nr: u64, timestamp_millis: u64) -> bool {
    sequence_nr >= self.min_sequence_nr
      && sequence_nr <= self.max_sequence_nr
      && timestamp_millis >= self.min_timestamp_millis
      && timestamp_millis <= self.max_timestamp_millis
  }
}
