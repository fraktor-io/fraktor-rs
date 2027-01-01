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

//! The events of one atomic write.

use alloc::{format, vec::Vec};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne, sync::Arc};
use fraktor_persistence_port::journal::JournalError;

use crate::adapter::PersistentRepr;

/// The events of one `persist` or `persist_all`, of which a journal stores all or
/// none (`Persistent.scala:52-85`).
#[derive(Clone)]
pub struct AtomicWrite {
  payload: DropOneByOne<Vec<Arc<PersistentRepr>>>,
}

impl AtomicWrite {
  /// Creates a write of `payload`, whose sequence numbers have no gaps.
  ///
  /// # Errors
  ///
  /// Refuses an empty payload and events of different persistence ids.
  pub fn new(payload: Vec<Arc<PersistentRepr>>) -> Result<Self, JournalError> {
    let payload = DropOneByOne(payload);
    let Some(first) = payload.first() else {
      return Err(JournalError::Rejected("payload of AtomicWrite must not be empty!".into()));
    };
    if let Some(other) = payload.iter().find(|repr| repr.persistence_id != first.persistence_id) {
      let ids = [&first.persistence_id, &other.persistence_id];
      let message = format!(
        "AtomicWrite must contain messages for the same persistenceId, yet different persistenceIds found: {ids:?}"
      );
      return Err(JournalError::Rejected(message.into()));
    }
    Ok(Self { payload })
  }

  /// Returns the write of what `change` makes of each event. `change` keeps the persistence id.
  pub(in crate::journal) fn try_map(
    &self,
    mut change: impl FnMut(&Arc<PersistentRepr>) -> Result<Arc<PersistentRepr>, ActorError>,
  ) -> Result<Self, ActorError> {
    let mut payload = DropOneByOne(Vec::with_capacity(self.payload.len()));
    for repr in self.payload.iter() {
      payload.push(change(repr)?);
    }
    Ok(Self { payload })
  }

  /// Returns the events, of which there is at least one.
  #[must_use]
  pub fn payload(&self) -> &[Arc<PersistentRepr>] {
    &self.payload
  }

  /// Returns the persistence id of the events.
  #[must_use]
  pub fn persistence_id(&self) -> &str {
    &self.payload[0].persistence_id
  }

  /// Returns the sequence number of the first event.
  #[must_use]
  pub fn lowest_sequence_nr(&self) -> u64 {
    self.payload[0].sequence_nr
  }

  /// Returns the sequence number of the last event.
  #[must_use]
  pub fn highest_sequence_nr(&self) -> u64 {
    self.payload[self.payload.len() - 1].sequence_nr
  }
}
