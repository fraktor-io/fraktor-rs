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

//! Snapshot metadata carried by persistence signals.

use alloc::string::String;

/// Metadata identifying a saved or deleted snapshot (`EventSourcedSignal.scala:98-101`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotMetadata {
  /// Persistence identifier of the aggregate.
  pub persistence_id: String,
  /// Sequence number at which the snapshot was taken.
  pub sequence_nr: u64,
  /// Save timestamp in milliseconds since the Unix epoch, or `0` when unknown.
  pub timestamp_millis: u64,
}

impl SnapshotMetadata {
  /// Creates snapshot metadata.
  #[must_use]
  pub const fn new(persistence_id: String, sequence_nr: u64, timestamp_millis: u64) -> Self {
    Self { persistence_id, sequence_nr, timestamp_millis }
  }
}
