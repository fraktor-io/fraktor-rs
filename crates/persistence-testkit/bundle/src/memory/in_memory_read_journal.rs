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

//! Read side of the in-memory plugins, implementing [`ReadJournalPort`].

use fraktor_persistence_port::read_journal::{
  QueryPage, ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort,
};

use crate::memory::{query_window::QueryWindow, InMemoryDurableStateStore, InMemoryJournal, PendingPortFuture};

type Page<T, M = ReadJournalOffset> = Result<QueryPage<T, M>, ReadJournalError>;
type PageFuture<'a, T, M = ReadJournalOffset> = PendingPortFuture<'a, Page<T, M>>;

/// Queries the events of an [`InMemoryJournal`], and the changes of an [`InMemoryDurableStateStore`].
///
/// It shares the memory of both, so it sees a write as soon as the future of the write has ended.
/// Offsets are [`ReadJournalOffset::Sequence`] numbers. The journal and the store count separately.
///
/// The faults, gates and pending polls of the plugins are meant for the write side. A query neither
/// waits for them nor uses them up.
#[derive(Clone)]
pub struct InMemoryReadJournal {
  journal: InMemoryJournal,
  states: Option<InMemoryDurableStateStore>,
}

impl InMemoryReadJournal {
  /// Reads the events of `journal`. Queries for durable state changes are unsupported.
  #[must_use]
  pub fn new(journal: &InMemoryJournal) -> Self {
    Self { journal: journal.clone(), states: None }
  }

  /// Reads the durable state changes of `store` as well.
  #[must_use]
  pub fn with_durable_state(self, store: &InMemoryDurableStateStore) -> Self {
    Self { states: Some(store.clone()), ..self }
  }
}

impl ReadJournalPort for InMemoryReadJournal {
  type ChangesFuture<'a> = PageFuture<'a, ReadJournalChange>;
  type EventsByIdFuture<'a> = PageFuture<'a, ReadJournalEnvelope, u64>;
  type EventsByTagFuture<'a> = PageFuture<'a, ReadJournalEnvelope>;
  type IdsFuture<'a> = PageFuture<'a, String>;

  fn events_by_persistence_id<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    limit: usize,
  ) -> Self::EventsByIdFuture<'a> {
    PendingPortFuture::new(0, None, move || {
      Ok(self.journal.query_by_id(persistence_id, from_sequence_nr, to_sequence_nr, limit))
    })
  }

  fn events_by_tag<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> Self::EventsByTagFuture<'a> {
    PendingPortFuture::new(0, None, move || {
      Ok(self.journal.query_by_tag(tag, QueryWindow::new(offset, to_offset, limit)?))
    })
  }

  fn persistence_ids<'a>(
    &'a self,
    cursor: Option<&'a str>,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> Self::IdsFuture<'a> {
    PendingPortFuture::new(0, None, move || {
      let to = to_offset.map_or(Ok(u64::MAX), ReadJournalOffset::position)?;
      Ok(self.journal.query_names(cursor, to, limit))
    })
  }

  fn durable_state_changes<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> Self::ChangesFuture<'a> {
    PendingPortFuture::new(0, None, move || {
      let states = self.states.as_ref().ok_or_else(|| {
        ReadJournalError::UnsupportedQuery("the in-memory read journal has no durable state store".into())
      })?;
      Ok(states.query_changes(tag, QueryWindow::new(offset, to_offset, limit)?))
    })
  }
}
