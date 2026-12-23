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

//! Executor-independent synchronous driver for typed and registry-erased persistence futures.

use std::{
  pin::pin,
  sync::Arc,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use fraktor_persistence_kernel::{drive, resolve_durable_state_store, resolve_journal, resolve_snapshot_store};
use fraktor_persistence_port::{
  durable_state::DurableStateError,
  journal::{JournalError, ReplayFailure, ReplayResult},
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedSnapshotStore, RegistryFuture},
  snapshot::SnapshotError,
  PersistencePluginId, PersistencePluginRegistry, PortFuture,
};

use super::{driver_shutdown::WakeLatch, DriverError, DriverShutdown};

/// Synchronous driver that pins and polls `#941` [`PortFuture`] operations without an external
/// async runtime.
///
/// Direct plugin calls pass their associated GAT futures straight to [`Self::drive`] without
/// boxing. Registry helpers resolve erased views by [`PersistencePluginId`] so boxing occurs
/// only on dynamic plugin selection. Pending waits park on a latched condition variable that
/// handles wake-before-wait, coalesced wakes, deadlines, and cooperative shutdown while never
/// polling, waking, or dropping external values under a lock.
#[derive(Clone, Default)]
pub struct SyncDriver {
  shutdown: DriverShutdown,
  timeout: Option<Duration>,
}

impl SyncDriver {
  /// Creates a synchronous driver with no timeout and a fresh [`DriverShutdown`] handle.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Attaches a shared [`DriverShutdown`] handle used to interrupt pending waits.
  #[must_use]
  pub fn with_shutdown(mut self, shutdown: DriverShutdown) -> Self {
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
  pub const fn shutdown_handle(&self) -> &DriverShutdown {
    &self.shutdown
  }

  /// Polls a guaranteed-immediate [`PortFuture`] exactly once using [`Waker::noop`].
  ///
  /// Returns `Some(output)` when ready immediately, or `None` if it yielded [`Poll::Pending`].
  #[must_use]
  pub fn drive_immediate<F: PortFuture>(operation: F) -> Option<F::Output> {
    let mut operation = pin!(operation);
    let mut cx = Context::from_waker(Waker::noop());
    match operation.as_mut().poll(&mut cx) {
      | Poll::Ready(output) => Some(output),
      | Poll::Pending => None,
    }
  }

  /// Pins and polls `operation` to completion using this driver's timeout and shutdown settings.
  ///
  /// The driver drops `operation` when it stops waiting. A write that ends this way has an unknown result: the
  /// store may have it, may not have it, or may still finish it.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError::Shutdown`] or [`DriverError::TimedOut`] if interrupted.
  pub fn drive<F: PortFuture>(&self, operation: F) -> Result<F::Output, DriverError> {
    self.drive_internal(operation, self.timeout)
  }

  /// Pins and polls `operation` to completion with an explicit `timeout` override.
  ///
  /// See [`Self::drive`] for the result of a write that ends at the timeout.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError::Shutdown`] or [`DriverError::TimedOut`] if interrupted.
  pub fn drive_with_timeout<F: PortFuture>(&self, operation: F, timeout: Duration) -> Result<F::Output, DriverError> {
    self.drive_internal(operation, Some(timeout))
  }

  fn drive_internal<F: PortFuture>(&self, operation: F, timeout: Option<Duration>) -> Result<F::Output, DriverError> {
    if self.shutdown.is_triggered() {
      return Err(DriverError::Shutdown);
    }
    let latch = Arc::new(WakeLatch::default());
    if !self.shutdown.attach(&latch) {
      return Err(DriverError::Shutdown);
    }
    let waker = Waker::from(Arc::clone(&latch));
    let deadline = timeout.and_then(|limit| Instant::now().checked_add(limit));
    let outcome = drive(operation, &waker, || latch.wait_until(deadline));
    drop(waker);
    drop(latch);
    outcome
  }

  /// Resolves a journal by `plugin_id` (or registry default) and drives an erased operation.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if the wait is interrupted by shutdown or timeout.
  pub fn drive_journal<R, T, F>(
    &self,
    registry: &R,
    plugin_id: Option<&PersistencePluginId>,
    op: F,
  ) -> Result<Result<T, JournalError>, DriverError>
  where
    R: PersistencePluginRegistry + ?Sized,
    F: for<'a> FnOnce(&'a dyn ErasedJournal) -> RegistryFuture<'a, Result<T, JournalError>>,
  {
    let journal = match resolve_journal(registry, plugin_id) {
      | Ok(journal) => journal,
      | Err(err) => return Ok(Err(err)),
    };
    self.drive(op(journal))
  }

  /// Resolves a journal by `plugin_id` (or registry default) and drives an erased replay read.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if the wait is interrupted by shutdown or timeout.
  pub fn drive_journal_replay<R, F>(
    &self,
    registry: &R,
    plugin_id: Option<&PersistencePluginId>,
    op: F,
  ) -> Result<ReplayResult, DriverError>
  where
    R: PersistencePluginRegistry + ?Sized,
    F: for<'a> FnOnce(&'a dyn ErasedJournal) -> RegistryFuture<'a, ReplayResult>,
  {
    let journal = match resolve_journal(registry, plugin_id) {
      | Ok(journal) => journal,
      | Err(err) => return Ok(Err(ReplayFailure { prefix: Vec::new(), cause: err })),
    };
    self.drive(op(journal))
  }

  /// Resolves a snapshot store by `plugin_id` (or registry default) and drives an erased operation.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if the wait is interrupted by shutdown or timeout.
  pub fn drive_snapshot_store<R, T, F>(
    &self,
    registry: &R,
    plugin_id: Option<&PersistencePluginId>,
    op: F,
  ) -> Result<Result<T, SnapshotError>, DriverError>
  where
    R: PersistencePluginRegistry + ?Sized,
    F: for<'a> FnOnce(&'a dyn ErasedSnapshotStore) -> RegistryFuture<'a, Result<T, SnapshotError>>,
  {
    let store = match resolve_snapshot_store(registry, plugin_id) {
      | Ok(store) => store,
      | Err(err) => return Ok(Err(err)),
    };
    self.drive(op(store))
  }

  /// Resolves a durable state store by `plugin_id` (or registry default) and drives an erased operation.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if the wait is interrupted by shutdown or timeout.
  pub fn drive_durable_state_store<R, T, F>(
    &self,
    registry: &R,
    plugin_id: Option<&PersistencePluginId>,
    op: F,
  ) -> Result<Result<T, DurableStateError>, DriverError>
  where
    R: PersistencePluginRegistry + ?Sized,
    F: for<'a> FnOnce(&'a dyn ErasedDurableStateStore) -> RegistryFuture<'a, Result<T, DurableStateError>>,
  {
    let store = match resolve_durable_state_store(registry, plugin_id) {
      | Ok(store) => store,
      | Err(err) => return Ok(Err(err)),
    };
    self.drive(op(store))
  }
}
