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

//! Metadata identifying one saved snapshot.

use alloc::string::String;

/// Snapshot metadata (`SnapshotProtocol.scala:25-70`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SnapshotMetadata {
  /// Persistence identifier of the owning persistent actor.
  pub persistence_id: String,
  /// Sequence number at which the snapshot was taken.
  pub sequence_nr: u64,
  /// Milliseconds since the Unix epoch when the snapshot was saved, or `0` when unknown.
  pub timestamp_millis: u64,
}
