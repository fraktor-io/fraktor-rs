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

//! Dynamic dispatch for read journals.

use alloc::string::String;

use crate::{
  read_journal::{
    QueryPage, ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort,
  },
  registry::RegistryFuture,
};

/// Object-safe view of a [`ReadJournalPort`]. Each operation boxes its future once.
pub trait ErasedReadJournal: Send + Sync + 'static {
  /// Dispatches [`ReadJournalPort::events_by_persistence_id`].
  fn events_by_persistence_id_erased<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    limit: usize,
  ) -> RegistryFuture<'a, Result<QueryPage<ReadJournalEnvelope, u64>, ReadJournalError>>;

  /// Dispatches [`ReadJournalPort::events_by_tag`].
  fn events_by_tag_erased<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> RegistryFuture<'a, Result<QueryPage<ReadJournalEnvelope, ReadJournalOffset>, ReadJournalError>>;

  /// Dispatches [`ReadJournalPort::persistence_ids`].
  fn persistence_ids_erased<'a>(
    &'a self,
    cursor: Option<&'a str>,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> RegistryFuture<'a, Result<QueryPage<String, ReadJournalOffset>, ReadJournalError>>;

  /// Dispatches [`ReadJournalPort::durable_state_changes`].
  fn durable_state_changes_erased<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> RegistryFuture<'a, Result<QueryPage<ReadJournalChange, ReadJournalOffset>, ReadJournalError>>;
}

impl<J: ReadJournalPort> ErasedReadJournal for J {
  fn events_by_persistence_id_erased<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    limit: usize,
  ) -> RegistryFuture<'a, Result<QueryPage<ReadJournalEnvelope, u64>, ReadJournalError>> {
    RegistryFuture::erase(self.events_by_persistence_id(persistence_id, from_sequence_nr, to_sequence_nr, limit))
  }

  fn events_by_tag_erased<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> RegistryFuture<'a, Result<QueryPage<ReadJournalEnvelope, ReadJournalOffset>, ReadJournalError>> {
    RegistryFuture::erase(self.events_by_tag(tag, offset, to_offset, limit))
  }

  fn persistence_ids_erased<'a>(
    &'a self,
    cursor: Option<&'a str>,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> RegistryFuture<'a, Result<QueryPage<String, ReadJournalOffset>, ReadJournalError>> {
    RegistryFuture::erase(self.persistence_ids(cursor, to_offset, limit))
  }

  fn durable_state_changes_erased<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> RegistryFuture<'a, Result<QueryPage<ReadJournalChange, ReadJournalOffset>, ReadJournalError>> {
    RegistryFuture::erase(self.durable_state_changes(tag, offset, to_offset, limit))
  }
}
