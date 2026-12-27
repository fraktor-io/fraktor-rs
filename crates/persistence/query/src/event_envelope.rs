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

//! Read-side event records.

use alloc::{string::String, vec::Vec};
use core::hash::{Hash, Hasher};

use fraktor_persistence_port::read_journal::{ReadJournalEnvelope, ReadJournalError};

use crate::{Offset, PersistenceId};

/// Serialized journal event by default. Identity follows Pekko's four product fields.
#[derive(Clone, Debug)]
pub struct EventEnvelope<E = Vec<u8>> {
  /// Position for resuming a tag query.
  pub offset: Offset,
  /// Originating entity.
  pub persistence_id: PersistenceId,
  /// Entity-local sequence number.
  pub sequence_nr: u64,
  /// Payload.
  pub event: E,
  /// Serializer number.
  pub serializer_id: i32,
  /// Serialization manifest.
  pub manifest: String,
  /// Unix time in milliseconds.
  pub timestamp_millis: u64,
  /// Journal tags.
  pub tags: Vec<String>,
  /// Additional metadata, absent on raw port rows.
  pub event_metadata: Option<Vec<u8>>,
}

impl<E> EventEnvelope<E> {
  fn identity(&self) -> (&Offset, &PersistenceId, u64, &E) {
    (&self.offset, &self.persistence_id, self.sequence_nr, &self.event)
  }
}

impl<E: PartialEq> PartialEq for EventEnvelope<E> {
  fn eq(&self, other: &Self) -> bool {
    self.identity() == other.identity()
  }
}

impl<E: Eq> Eq for EventEnvelope<E> {}

impl<E: Hash> Hash for EventEnvelope<E> {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.identity().hash(state);
  }
}

impl TryFrom<ReadJournalEnvelope> for EventEnvelope {
  type Error = ReadJournalError;

  fn try_from(row: ReadJournalEnvelope) -> Result<Self, Self::Error> {
    Ok(Self {
      offset: row.offset.try_into()?,
      persistence_id: PersistenceId::new(row.persistence_id)
        .ok_or_else(|| ReadJournalError::InvalidOffset("empty persistence id".into()))?,
      sequence_nr: row.sequence_nr,
      event: row.payload,
      serializer_id: row.serializer_id,
      manifest: row.manifest,
      timestamp_millis: row.timestamp_millis,
      tags: row.tags,
      event_metadata: None,
    })
  }
}
