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

//! Read-side durable state changes.

use alloc::vec::Vec;

use fraktor_persistence_port::read_journal::{ReadJournalChange, ReadJournalError};

use crate::{Offset, PersistenceId};

/// The most recent change of one durable state. The value is the serialized state by default.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DurableStateChange<A = Vec<u8>> {
  /// The state was stored.
  Updated {
    /// Originating entity.
    persistence_id: PersistenceId,
    /// Revision of the stored state.
    revision: u64,
    /// Stored state.
    value: A,
    /// Position for resuming a change query.
    offset: Offset,
    /// Unix time of the write in milliseconds.
    timestamp_millis: u64,
  },
  /// The state was deleted.
  Deleted {
    /// Originating entity.
    persistence_id: PersistenceId,
    /// Revision of the deletion.
    revision: u64,
    /// Position for resuming a change query.
    offset: Offset,
    /// Unix time of the deletion in milliseconds.
    timestamp_millis: u64,
  },
}

impl<A> DurableStateChange<A> {
  /// Names the entity that has changed.
  #[must_use]
  pub const fn persistence_id(&self) -> &PersistenceId {
    match self {
      | Self::Updated { persistence_id, .. } | Self::Deleted { persistence_id, .. } => persistence_id,
    }
  }

  /// Position to pass to the next `changes` or `current_changes` query.
  #[must_use]
  pub const fn offset(&self) -> &Offset {
    match self {
      | Self::Updated { offset, .. } | Self::Deleted { offset, .. } => offset,
    }
  }
}

impl TryFrom<ReadJournalChange> for DurableStateChange {
  type Error = ReadJournalError;

  fn try_from(row: ReadJournalChange) -> Result<Self, Self::Error> {
    let offset = row.offset.try_into()?;
    let persistence_id = PersistenceId::new(row.persistence_id)
      .ok_or_else(|| ReadJournalError::InvalidOffset("empty persistence id".into()))?;
    let (revision, timestamp_millis) = (row.revision, row.timestamp_millis);
    Ok(match row.payload {
      | Some(value) => Self::Updated { persistence_id, revision, value, offset, timestamp_millis },
      | None => Self::Deleted { persistence_id, revision, offset, timestamp_millis },
    })
  }
}
