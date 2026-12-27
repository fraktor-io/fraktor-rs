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
use fraktor_persistence_port::journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback};
use tokio::runtime::Handle;

use crate::{plugin::Plugin, TokioPluginExecutor, TokioPortFuture};

/// Wraps a [`JournalPort`] whose futures require an active Tokio runtime context so it can run
/// inside [`AsyncWriteJournal`] on any actor system dispatcher (#2587, #2799).
pub struct TokioJournal<J> {
  plugin: Plugin<J>,
}

impl<J: JournalPort> TokioJournal<J> {
  /// Wraps `inner` so every journal call and plugin drop enters `handle`.
  #[must_use]
  pub const fn new(inner: J, handle: Handle) -> Self {
    Self { plugin: Plugin::external(inner, handle) }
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

  /// Runs calls on the workers of `owner`. Keep the owner alive to accept new calls.
  #[must_use]
  pub fn owned(inner: J, owner: &TokioPluginExecutor) -> Self {
    Self { plugin: Plugin::owned(inner, owner.executor.clone()) }
  }

  /// Builds plugin settings for the owned workers. New calls fail after owner shutdown.
  #[must_use]
  pub fn owned_plugin_settings(
    owner: &TokioPluginExecutor,
    create: impl Fn() -> J + Send + Sync + 'static,
  ) -> PluginSettings {
    let executor = owner.executor.clone();
    let create = Arc::new(create);
    PluginSettings::new(move |_, _| {
      let _lookup = executor.begin_start()?;
      let executor = executor.clone();
      let create = Arc::clone(&create);
      Ok(AsyncWriteJournal::props_with_context(move |_| {
        let _creation = executor.begin_start()?;
        let _entered = executor.handle.enter();
        Ok(Self { plugin: Plugin::owned(create(), executor.clone()) })
      }))
    })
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
    self.plugin.call(
      batches,
      |plugin, batches| plugin.write_messages(batches),
      |plugin, batches| async move { plugin.write_messages(batches).await },
      JournalError::Unavailable,
    )
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    self.plugin.call(
      (persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback),
      |plugin, (persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback)| {
        plugin.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback)
      },
      |plugin, (persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback)| {
        let persistence_id = persistence_id.to_owned();
        async move {
          plugin.replay_messages(&persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback).await
        }
      },
      JournalError::Unavailable,
    )
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    self.plugin.call(
      (persistence_id, to_sequence_nr),
      |plugin, (persistence_id, to_sequence_nr)| plugin.delete_messages_to(persistence_id, to_sequence_nr),
      |plugin, (persistence_id, to_sequence_nr)| {
        let persistence_id = persistence_id.to_owned();
        async move { plugin.delete_messages_to(&persistence_id, to_sequence_nr).await }
      },
      JournalError::Unavailable,
    )
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    self.plugin.call(
      (persistence_id, from_sequence_nr),
      |plugin, (persistence_id, from_sequence_nr)| plugin.read_highest_sequence_nr(persistence_id, from_sequence_nr),
      |plugin, (persistence_id, from_sequence_nr)| {
        let persistence_id = persistence_id.to_owned();
        async move { plugin.read_highest_sequence_nr(&persistence_id, from_sequence_nr).await }
      },
      JournalError::Unavailable,
    )
  }
}
