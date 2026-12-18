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

//! Serialized snapshot record exchanged across the snapshot store port boundary.

use alloc::{string::String, vec::Vec};

/// Serialized snapshot record stored in or loaded from a [`crate::snapshot::SnapshotStorePort`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotRecord {
  /// Persistence identifier of the owning entity.
  pub persistence_id: String,
  /// Sequence number at which the snapshot was taken.
  pub sequence_nr: u64,
  /// Snapshot timestamp in milliseconds since the Unix epoch.
  pub timestamp_millis: u64,
  /// Serialized snapshot payload bytes.
  pub payload: Vec<u8>,
  /// Serializer identifier used to encode `payload`.
  pub serializer_id: i32,
  /// Optional serializer manifest string.
  pub manifest: String,
}
