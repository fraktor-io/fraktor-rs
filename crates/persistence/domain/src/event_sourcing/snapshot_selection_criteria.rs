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

//! Bounds that select a saved snapshot (`SnapshotProtocol.scala:159-227`).

/// Inclusive sequence-number and timestamp bounds that a saved snapshot must satisfy.
///
/// Pekko stores these bounds as `Long`; fraktor-rs uses `u64`, so `Long.MaxValue`
/// maps to `u64::MAX` and the lower bound `0L` stays `0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotSelectionCriteria {
  max_sequence_nr: u64,
  max_timestamp: u64,
  min_sequence_nr: u64,
  min_timestamp: u64,
}

impl SnapshotSelectionCriteria {
  /// Selects the latest saved snapshot: no upper bound and no lower bound.
  pub const LATEST: Self = Self::new(u64::MAX, u64::MAX, 0, 0);
  /// Selects no saved snapshot: both upper bounds are `0`.
  pub const NONE: Self = Self::new(0, 0, 0, 0);

  /// Constructs criteria from inclusive upper and lower bounds.
  #[must_use]
  pub const fn new(max_sequence_nr: u64, max_timestamp: u64, min_sequence_nr: u64, min_timestamp: u64) -> Self {
    Self { max_sequence_nr, max_timestamp, min_sequence_nr, min_timestamp }
  }

  /// Lowers the sequence-number upper bound to `to_sequence_nr` when it is smaller.
  #[must_use]
  pub const fn limit(self, to_sequence_nr: u64) -> Self {
    if to_sequence_nr < self.max_sequence_nr {
      Self::new(to_sequence_nr, self.max_timestamp, self.min_sequence_nr, self.min_timestamp)
    } else {
      self
    }
  }

  /// Returns `true` when a snapshot taken at `sequence_nr` and `timestamp` lies within every bound.
  #[must_use]
  pub const fn matches(self, sequence_nr: u64, timestamp: u64) -> bool {
    sequence_nr <= self.max_sequence_nr
      && timestamp <= self.max_timestamp
      && sequence_nr >= self.min_sequence_nr
      && timestamp >= self.min_timestamp
  }

  /// Returns the inclusive upper sequence-number bound.
  #[must_use]
  pub const fn max_sequence_nr(self) -> u64 {
    self.max_sequence_nr
  }

  /// Returns the inclusive upper timestamp bound.
  #[must_use]
  pub const fn max_timestamp(self) -> u64 {
    self.max_timestamp
  }

  /// Returns the inclusive lower sequence-number bound.
  #[must_use]
  pub const fn min_sequence_nr(self) -> u64 {
    self.min_sequence_nr
  }

  /// Returns the inclusive lower timestamp bound.
  #[must_use]
  pub const fn min_timestamp(self) -> u64 {
    self.min_timestamp
  }
}
