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

//! Registry view of a journal.

use alloc::vec::Vec;

use crate::{
  journal::{JournalError, JournalPort, JournalWriteBatch, ReplayRead, ReplayResult, WriteResult},
  registry::RegistryFuture,
};

/// Object-safe view of a [`JournalPort`]. Each dispatched operation boxes its future once.
pub trait ErasedJournal: Send + Sync + 'static {
  /// Dispatches [`JournalPort::write_messages`].
  ///
  /// ```compile_fail,E0596
  /// use fraktor_persistence_port::registry::ErasedJournal;
  /// fn shared(journal: &dyn ErasedJournal) {
  ///   drop(journal.write_messages_erased(Vec::new()));
  /// }
  /// ```
  fn write_messages_erased(&mut self, batches: Vec<JournalWriteBatch>) -> RegistryFuture<'_, WriteResult>;
  /// Dispatches [`JournalPort::replay_messages`].
  fn replay_messages_erased<'a>(&'a self, read: ReplayRead<'a>) -> RegistryFuture<'a, ReplayResult>;
  /// Dispatches [`JournalPort::delete_messages_to`].
  ///
  /// ```compile_fail,E0596
  /// use fraktor_persistence_port::registry::ErasedJournal;
  /// fn shared(journal: &dyn ErasedJournal) {
  ///   drop(journal.delete_messages_to_erased("orders", 1));
  /// }
  /// ```
  fn delete_messages_to_erased<'a>(
    &'a mut self,
    persistence_id: &'a str,
    to_sequence_nr: u64,
  ) -> RegistryFuture<'a, Result<(), JournalError>>;
  /// Dispatches [`JournalPort::read_highest_sequence_nr`].
  fn read_highest_sequence_nr_erased<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> RegistryFuture<'a, Result<u64, JournalError>>;
}

impl<J: JournalPort> ErasedJournal for J {
  fn write_messages_erased(&mut self, batches: Vec<JournalWriteBatch>) -> RegistryFuture<'_, WriteResult> {
    RegistryFuture::erase(self.write_messages(batches))
  }

  fn replay_messages_erased<'a>(&'a self, read: ReplayRead<'a>) -> RegistryFuture<'a, ReplayResult> {
    RegistryFuture::erase(self.replay_messages(read))
  }

  fn delete_messages_to_erased<'a>(
    &'a mut self,
    persistence_id: &'a str,
    to_sequence_nr: u64,
  ) -> RegistryFuture<'a, Result<(), JournalError>> {
    RegistryFuture::erase(self.delete_messages_to(persistence_id, to_sequence_nr))
  }

  fn read_highest_sequence_nr_erased<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> RegistryFuture<'a, Result<u64, JournalError>> {
    RegistryFuture::erase(self.read_highest_sequence_nr(persistence_id, from_sequence_nr))
  }
}
