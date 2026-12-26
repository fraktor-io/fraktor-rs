// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Compact snapshot metadata tuple used by [`SnapshotTestKit`](super::SnapshotTestKit).

/// Sequence number and timestamp identifying a snapshot inside [`crate::kit::SnapshotTestKit`]
/// (`SnapshotMeta`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotMeta {
  /// Sequence number at which the snapshot was taken.
  pub sequence_nr: u64,
  /// Snapshot timestamp in milliseconds since the Unix epoch.
  pub timestamp_millis: u64,
}

impl SnapshotMeta {
  /// Creates a new [`SnapshotMeta`].
  #[must_use]
  pub const fn new(sequence_nr: u64, timestamp_millis: u64) -> Self {
    Self { sequence_nr, timestamp_millis }
  }
}
