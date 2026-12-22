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

//! Event envelope returned by read-journal event queries.

use alloc::{string::String, vec::Vec};

use crate::read_journal::ReadJournalOffset;

/// Event envelope produced by [`crate::read_journal::ReadJournalPort`] event queries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadJournalEnvelope {
  /// Offset cursor of this event for resuming subsequent queries.
  pub offset: ReadJournalOffset,
  /// Persistence identifier of the entity that emitted this event.
  pub persistence_id: String,
  /// Monotonically increasing 1-based sequence number.
  pub sequence_nr: u64,
  /// Serialized event payload bytes.
  pub payload: Vec<u8>,
  /// Serializer identifier used to encode `payload`.
  pub serializer_id: i32,
  /// Optional serializer manifest string.
  pub manifest: String,
  /// Event timestamp in milliseconds since the Unix epoch.
  pub timestamp_millis: u64,
  /// Tags associated with this event.
  pub tags: Vec<String>,
}
