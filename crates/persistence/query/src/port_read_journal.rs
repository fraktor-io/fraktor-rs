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

//! Direct and registry-selected journal handles.

use alloc::string::String;

use fraktor_persistence_port::{
  read_journal::{ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort},
  registry::ErasedReadJournal,
  PersistencePluginId, PersistencePluginRegistry,
};
use fraktor_stream_kernel::kernel::sync::Arc;

use crate::{
  read_journal::{Pages, Rows, Upper},
  ReadJournal, ReadJournalSettings,
};

/// A journal whose concrete port futures are awaited directly.
pub struct PortReadJournal<P, Selection = ()> {
  selection: Selection,
  port: Arc<P>,
  settings: ReadJournalSettings,
}

impl<P: ReadJournalPort> PortReadJournal<P> {
  /// Uses the same plugin across materializations, each with its own cursor.
  #[must_use]
  pub const fn new(port: Arc<P>, settings: ReadJournalSettings) -> Self {
    Self { port, settings, selection: () }
  }
}

impl<P, S: Clone> Clone for PortReadJournal<P, S> {
  fn clone(&self) -> Self {
    Self { port: self.port.clone(), settings: self.settings, selection: self.selection.clone() }
  }
}

impl<P: ReadJournalPort> ReadJournal for PortReadJournal<P> {}

impl<P: ReadJournalPort> Pages for PortReadJournal<P> {
  fn settings(&self) -> ReadJournalSettings {
    self.settings
  }

  async fn by_id(&self, id: &str, from: u64, to: u64, limit: usize) -> Rows<ReadJournalEnvelope, u64> {
    self.port.events_by_persistence_id(id, from, to, limit).await
  }

  async fn by_tag(
    &self,
    tag: &str,
    offset: &ReadJournalOffset,
    to: Upper<'_>,
    limit: usize,
  ) -> Rows<ReadJournalEnvelope> {
    self.port.events_by_tag(tag, offset, to, limit).await
  }

  async fn changes(
    &self,
    tag: &str,
    offset: &ReadJournalOffset,
    to: Upper<'_>,
    limit: usize,
  ) -> Rows<ReadJournalChange> {
    self.port.durable_state_changes(tag, offset, to, limit).await
  }

  async fn ids(&self, cursor: Option<&str>, to: Upper<'_>, limit: usize) -> Rows<String> {
    self.port.persistence_ids(cursor, to, limit).await
  }
}

/// A journal resolved through a registry by its plugin identifier.
pub type RegistryReadJournal<R> = PortReadJournal<R, PersistencePluginId>;

impl<R: PersistencePluginRegistry> RegistryReadJournal<R> {
  pub(crate) fn selected(port: Arc<R>, selection: PersistencePluginId, settings: ReadJournalSettings) -> Self {
    Self { port, selection, settings }
  }

  fn plugin(&self) -> Result<&dyn ErasedReadJournal, ReadJournalError> {
    self.port.read_journal(&self.selection).ok_or_else(|| ReadJournalError::Unavailable(self.selection.as_str().into()))
  }
}

impl<R: PersistencePluginRegistry> ReadJournal for RegistryReadJournal<R> {}

impl<R: PersistencePluginRegistry> Pages for RegistryReadJournal<R> {
  fn settings(&self) -> ReadJournalSettings {
    self.settings
  }

  async fn by_id(&self, id: &str, from: u64, to: u64, limit: usize) -> Rows<ReadJournalEnvelope, u64> {
    self.plugin()?.events_by_persistence_id_erased(id, from, to, limit).await
  }

  async fn by_tag(
    &self,
    tag: &str,
    offset: &ReadJournalOffset,
    to: Upper<'_>,
    limit: usize,
  ) -> Rows<ReadJournalEnvelope> {
    self.plugin()?.events_by_tag_erased(tag, offset, to, limit).await
  }

  async fn changes(
    &self,
    tag: &str,
    offset: &ReadJournalOffset,
    to: Upper<'_>,
    limit: usize,
  ) -> Rows<ReadJournalChange> {
    self.plugin()?.durable_state_changes_erased(tag, offset, to, limit).await
  }

  async fn ids(&self, cursor: Option<&str>, to: Upper<'_>, limit: usize) -> Rows<String> {
    self.plugin()?.persistence_ids_erased(cursor, to, limit).await
  }
}
