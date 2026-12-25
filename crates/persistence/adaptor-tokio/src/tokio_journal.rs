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

//! Adapter running a Tokio-backed [`JournalPort`] inside [`AsyncWriteJournal`].

use std::sync::Arc;

use fraktor_persistence_kernel::{extension::PluginSettings, journal::AsyncWriteJournal};
use fraktor_persistence_port::journal::{JournalPort, JournalWriteBatch, RecoveryCallback};
use tokio::runtime::Handle;

use crate::TokioPortFuture;

/// Wraps a [`JournalPort`] whose futures require an active Tokio runtime context so it can run
/// inside [`AsyncWriteJournal`] on any actor system dispatcher (#2587, #2799).
pub struct TokioJournal<J> {
  inner: Option<J>,
  handle: Handle,
}

impl<J: JournalPort> TokioJournal<J> {
  /// Wraps `inner` so every journal call and plugin drop enters `handle`.
  #[must_use]
  pub const fn new(inner: J, handle: Handle) -> Self {
    Self { inner: Some(inner), handle }
  }

  /// Builds [`PluginSettings`] that start an [`AsyncWriteJournal`] actor backed by `create`,
  /// entering `handle` on plugin creation, every journal operation, and plugin drop.
  #[must_use]
  pub fn plugin_settings(handle: Handle, create: impl Fn() -> J + Send + Sync + 'static) -> PluginSettings {
    let create = Arc::new(create);
    PluginSettings::new(move |_, _| {
      let handle = handle.clone();
      let create = Arc::clone(&create);
      Ok(AsyncWriteJournal::props(move || {
        let _entered = handle.enter();
        Self::new(create(), handle.clone())
      }))
    })
  }

  fn inner(&self) -> &J {
    self.inner.as_ref().expect("TokioJournal used after drop")
  }
}

impl<J> Drop for TokioJournal<J> {
  fn drop(&mut self) {
    let _entered = self.handle.enter();
    drop(self.inner.take());
  }
}

impl<J: JournalPort> JournalPort for TokioJournal<J> {
  type DeleteFuture<'a>
    = TokioPortFuture<J::DeleteFuture<'a>>
  where
    Self: 'a;
  type HighestSeqNrFuture<'a>
    = TokioPortFuture<J::HighestSeqNrFuture<'a>>
  where
    Self: 'a;
  type ReplayFuture<'a>
    = TokioPortFuture<J::ReplayFuture<'a>>
  where
    Self: 'a;
  type WriteFuture<'a>
    = TokioPortFuture<J::WriteFuture<'a>>
  where
    Self: 'a;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let _entered = self.handle.enter();
    TokioPortFuture::new(self.handle.clone(), self.inner().write_messages(batches))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let _entered = self.handle.enter();
    TokioPortFuture::new(
      self.handle.clone(),
      self.inner().replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback),
    )
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    let _entered = self.handle.enter();
    TokioPortFuture::new(self.handle.clone(), self.inner().delete_messages_to(persistence_id, to_sequence_nr))
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    let _entered = self.handle.enter();
    TokioPortFuture::new(self.handle.clone(), self.inner().read_highest_sequence_nr(persistence_id, from_sequence_nr))
  }
}
