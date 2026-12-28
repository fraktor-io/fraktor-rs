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

//! Read side of the file plugins, implementing [`ReadJournalPort`].

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_persistence_port::read_journal::{
  QueryPage, ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort,
};

use crate::{
  driver::BlockingPortFuture,
  storage::{
    file_durable_state_store::FileDurableStateCore, file_journal::FileJournalCore, tag_index::Window,
    FileDurableStateStore, FileJournal,
  },
};

type Page<T, M = ReadJournalOffset> = Result<QueryPage<T, M>, ReadJournalError>;

/// Queries the events of an open [`FileJournal`], and the changes of an open [`FileDurableStateStore`].
///
/// It shares the storage of both, so it takes no root lock of its own and sees a write as soon as the
/// write is synced. The roots stay locked until this handle is dropped too. Offsets are
/// [`ReadJournalOffset::Sequence`] numbers. The journal and the store count separately.
///
/// Every query reads files on the replay dispatcher of the journal, next to its replays, and holds no
/// lock while it does.
pub struct FileReadJournal {
  journal: Arc<FileJournalCore>,
  states: Option<Arc<FileDurableStateCore>>,
  dispatcher: Arc<dyn TaskExecutor>,
}

impl FileReadJournal {
  /// Reads the events of `journal`. Queries for durable state changes are unsupported.
  #[must_use]
  pub fn new(journal: &FileJournal) -> Self {
    let (journal, dispatcher) = journal.read_side();
    Self { journal, states: None, dispatcher }
  }

  /// Reads the durable state changes of `store` as well.
  #[must_use]
  pub fn with_durable_state(self, store: &FileDurableStateStore) -> Self {
    Self { states: Some(store.read_side()), ..self }
  }

  fn query<T: Send + 'static, M: Send + 'static>(
    &self,
    read: impl FnOnce() -> Page<T, M> + Send + 'static,
  ) -> BlockingPortFuture<Page<T, M>> {
    BlockingPortFuture::new(Arc::clone(&self.dispatcher), read, |msg| {
      Err(ReadJournalError::IoFailure(msg.into_boxed_str()))
    })
  }
}

impl ReadJournalPort for FileReadJournal {
  type ChangesFuture<'a> = BlockingPortFuture<Page<ReadJournalChange>>;
  type EventsByIdFuture<'a> = BlockingPortFuture<Page<ReadJournalEnvelope, u64>>;
  type EventsByTagFuture<'a> = BlockingPortFuture<Page<ReadJournalEnvelope>>;
  type IdsFuture<'a> = BlockingPortFuture<Page<String>>;

  fn events_by_persistence_id<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    limit: usize,
  ) -> Self::EventsByIdFuture<'a> {
    let (journal, pid) = (Arc::clone(&self.journal), persistence_id.to_owned());
    self.query(move || journal.query_by_id(&pid, from_sequence_nr, to_sequence_nr, limit))
  }

  fn events_by_tag<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> Self::EventsByTagFuture<'a> {
    let (journal, tag) = (Arc::clone(&self.journal), tag.to_owned());
    let window = Window::new(offset, to_offset, limit);
    self.query(move || journal.query_by_tag(&tag, window?))
  }

  fn persistence_ids<'a>(
    &'a self,
    cursor: Option<&'a str>,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> Self::IdsFuture<'a> {
    let (journal, cursor) = (Arc::clone(&self.journal), cursor.map(str::to_owned));
    let window = Window::new(&ReadJournalOffset::NoOffset, to_offset, limit);
    self.query(move || Ok(journal.query_names(cursor.as_deref(), window?.to, limit)))
  }

  fn durable_state_changes<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    to_offset: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> Self::ChangesFuture<'a> {
    let (states, tag) = (self.states.clone(), tag.to_owned());
    let window = Window::new(offset, to_offset, limit);
    self.query(move || {
      let states = states
        .ok_or_else(|| ReadJournalError::UnsupportedQuery("the file read journal has no durable state store".into()))?;
      states.query_changes(&tag, window?)
    })
  }
}
