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

//! Durable state change record returned by read-journal change queries.

use alloc::{string::String, vec::Vec};

use crate::read_journal::ReadJournalOffset;

/// Upsert or deletion change produced by [`crate::read_journal::ReadJournalPort::durable_state_changes`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadJournalChange {
  /// Offset cursor of this change for resuming subsequent queries.
  pub offset: ReadJournalOffset,
  /// Persistence identifier of the entity whose durable state changed.
  pub persistence_id: String,
  /// Revision number associated with this change.
  pub revision: u64,
  /// Serialized payload for an upsert, or `None` when the state was deleted.
  pub payload: Option<Vec<u8>>,
  /// Serializer identifier used to encode `payload`.
  pub serializer_id: i32,
  /// Optional serializer manifest string.
  pub manifest: String,
  /// Tag associated with this change.
  pub tag: String,
  /// Change timestamp in milliseconds since the Unix epoch.
  pub timestamp_millis: u64,
}
