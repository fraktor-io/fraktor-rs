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

//! Asynchronous Tokio driver for direct GAT persistence futures and registry-dispatched views.

use std::time::Duration;

use fraktor_persistence_kernel::{resolve_durable_state_store, resolve_journal, resolve_snapshot_store};
use fraktor_persistence_port::{
  durable_state::DurableStateError,
  journal::{JournalError, ReplayFailure, ReplayResult},
  read_journal::ReadJournalError,
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore, RegistryFuture},
  snapshot::SnapshotError,
  PersistencePluginId, PersistencePluginRegistry, PortFuture,
};
use tokio::{select, time::sleep};

use super::{TokioDriverError, TokioDriverShutdown};

/// Asynchronous Tokio driver for `#941` [`PortFuture`] operations.
///
/// Direct plugin calls pass their GAT futures straight to [`Self::drive`] and are awaited
/// directly as native `Send` futures without boxing. Registry helpers resolve erased plugin
/// views by [`PersistencePluginId`] so boxing occurs only on dynamic plugin selection.
#[derive(Clone, Default)]
pub struct TokioDriver {
  shutdown: TokioDriverShutdown,
  timeout: Option<Duration>,
}

impl TokioDriver {
  /// Creates a Tokio driver with no timeout and a fresh [`TokioDriverShutdown`] handle.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Attaches a shared [`TokioDriverShutdown`] handle used to interrupt pending operations.
  #[must_use]
  pub fn with_shutdown(mut self, shutdown: TokioDriverShutdown) -> Self {
    self.shutdown = shutdown;
    self
  }

  /// Configures the default per-operation timeout applied by [`Self::drive`].
  #[must_use]
  pub const fn with_timeout(mut self, timeout: Duration) -> Self {
    self.timeout = Some(timeout);
    self
  }

  /// Returns the cooperative shutdown handle bound to this driver.
  #[must_use]
  pub const fn shutdown_handle(&self) -> &TokioDriverShutdown {
    &self.shutdown
  }

  /// Returns the default per-operation timeout configured on this driver, if any.
  #[must_use]
  pub const fn timeout(&self) -> Option<Duration> {
    self.timeout
  }

  /// Awaits `operation` directly without boxing using this driver's timeout and shutdown settings.
  ///
  /// The driver drops `operation` when it stops waiting. A write that ends this way has an unknown result: the
  /// store may have it, may not have it, or may still finish it.
  ///
  /// # Errors
  ///
  /// Returns [`TokioDriverError::Shutdown`] or [`TokioDriverError::TimedOut`] if interrupted.
  pub async fn drive<F: PortFuture>(&self, operation: F) -> Result<F::Output, TokioDriverError> {
    self.drive_internal(operation, self.timeout).await
  }

  /// Awaits `operation` directly without boxing with an explicit `timeout` override.
  ///
  /// See [`Self::drive`] for the result of a write that ends at the timeout.
  ///
  /// # Errors
  ///
  /// Returns [`TokioDriverError::Shutdown`] or [`TokioDriverError::TimedOut`] if interrupted.
  pub async fn drive_with_timeout<F: PortFuture>(
    &self,
    operation: F,
    timeout: Duration,
  ) -> Result<F::Output, TokioDriverError> {
    self.drive_internal(operation, Some(timeout)).await
  }

  async fn drive_internal<F: PortFuture>(
    &self,
    operation: F,
    timeout: Option<Duration>,
  ) -> Result<F::Output, TokioDriverError> {
    if self.shutdown.is_triggered() {
      return Err(TokioDriverError::Shutdown);
    }
    match timeout {
      | Some(limit) => {
        select! {
          biased;
          () = self.shutdown.wait_triggered() => Err(TokioDriverError::Shutdown),
          output = operation => Ok(output),
          () = sleep(limit) => Err(TokioDriverError::TimedOut),
        }
      },
      | None => {
        select! {
          biased;
          () = self.shutdown.wait_triggered() => Err(TokioDriverError::Shutdown),
          output = operation => Ok(output),
        }
      },
    }
  }

  /// Resolves a journal by `plugin_id` (or registry default) and awaits an erased operation.
  ///
  /// # Errors
  ///
  /// Returns [`TokioDriverError`] if awaiting is interrupted by shutdown or timeout.
  pub async fn drive_journal<R, T, F>(
    &self,
    registry: &R,
    plugin_id: Option<&PersistencePluginId>,
    op: F,
  ) -> Result<Result<T, JournalError>, TokioDriverError>
  where
    R: PersistencePluginRegistry + ?Sized,
    F: for<'a> FnOnce(&'a dyn ErasedJournal) -> RegistryFuture<'a, Result<T, JournalError>>,
  {
    let journal = match resolve_journal(registry, plugin_id) {
      | Ok(journal) => journal,
      | Err(err) => return Ok(Err(err)),
    };
    self.drive(op(journal)).await
  }

  /// Resolves a journal by `plugin_id` (or registry default) and awaits an erased replay read.
  ///
  /// # Errors
  ///
  /// Returns [`TokioDriverError`] if awaiting is interrupted by shutdown or timeout.
  pub async fn drive_journal_replay<R, F>(
    &self,
    registry: &R,
    plugin_id: Option<&PersistencePluginId>,
    op: F,
  ) -> Result<ReplayResult, TokioDriverError>
  where
    R: PersistencePluginRegistry + ?Sized,
    F: for<'a> FnOnce(&'a dyn ErasedJournal) -> RegistryFuture<'a, ReplayResult>,
  {
    let journal = match resolve_journal(registry, plugin_id) {
      | Ok(journal) => journal,
      | Err(err) => return Ok(Err(ReplayFailure { prefix: Vec::new(), cause: err })),
    };
    self.drive(op(journal)).await
  }

  /// Resolves a snapshot store by `plugin_id` (or registry default) and awaits an erased operation.
  ///
  /// # Errors
  ///
  /// Returns [`TokioDriverError`] if awaiting is interrupted by shutdown or timeout.
  pub async fn drive_snapshot_store<R, T, F>(
    &self,
    registry: &R,
    plugin_id: Option<&PersistencePluginId>,
    op: F,
  ) -> Result<Result<T, SnapshotError>, TokioDriverError>
  where
    R: PersistencePluginRegistry + ?Sized,
    F: for<'a> FnOnce(&'a dyn ErasedSnapshotStore) -> RegistryFuture<'a, Result<T, SnapshotError>>,
  {
    let store = match resolve_snapshot_store(registry, plugin_id) {
      | Ok(store) => store,
      | Err(err) => return Ok(Err(err)),
    };
    self.drive(op(store)).await
  }

  /// Resolves a durable state store by `plugin_id` (or registry default) and awaits an erased operation.
  ///
  /// # Errors
  ///
  /// Returns [`TokioDriverError`] if awaiting is interrupted by shutdown or timeout.
  pub async fn drive_durable_state_store<R, T, F>(
    &self,
    registry: &R,
    plugin_id: Option<&PersistencePluginId>,
    op: F,
  ) -> Result<Result<T, DurableStateError>, TokioDriverError>
  where
    R: PersistencePluginRegistry + ?Sized,
    F: for<'a> FnOnce(&'a dyn ErasedDurableStateStore) -> RegistryFuture<'a, Result<T, DurableStateError>>,
  {
    let store = match resolve_durable_state_store(registry, plugin_id) {
      | Ok(store) => store,
      | Err(err) => return Ok(Err(err)),
    };
    self.drive(op(store)).await
  }

  /// Resolves a read journal by `plugin_id` (or registry default) and awaits an erased query.
  ///
  /// # Errors
  ///
  /// Returns [`TokioDriverError`] if awaiting is interrupted by shutdown or timeout.
  pub async fn drive_read_journal<R, T, F>(
    &self,
    registry: &R,
    plugin_id: Option<&PersistencePluginId>,
    op: F,
  ) -> Result<Result<T, ReadJournalError>, TokioDriverError>
  where
    R: PersistencePluginRegistry + ?Sized,
    F: for<'a> FnOnce(&'a dyn ErasedReadJournal) -> RegistryFuture<'a, Result<T, ReadJournalError>>,
  {
    let resolved = match plugin_id {
      | Some(id) => id.clone(),
      | None => match registry.default_read_journal_id() {
        | Some(id) => id.clone(),
        | None => return Ok(Err(ReadJournalError::Unavailable("no default read journal plugin configured".into()))),
      },
    };
    let Some(read_journal) = registry.read_journal(&resolved) else {
      return Ok(Err(ReadJournalError::Unavailable("read journal plugin not found in registry".into())));
    };
    self.drive(op(read_journal)).await
  }
}
