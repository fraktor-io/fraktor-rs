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

//! Supervised synchronous persistence dispatcher that lets storage calls finish in the store
//! after a caller timeout or shutdown (`CircuitBreaker.scala:804-857`,
//! `AsyncWriteJournal.scala:86-99`, `Eventsourced.scala:758-763, 810-821`).

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_persistence_kernel::{
  replay::{collect_replay_with_progress, ReplayFailure},
  resolve_durable_state_store, resolve_journal, resolve_snapshot_store, OperationTimeout, OperationTimeouts,
};
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord},
  journal::{JournalError, JournalRecord, JournalWriteBatch, WriteResult},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection},
  PersistencePluginId, PersistencePluginRegistry,
};

use crate::driver::{DriverError, SyncDriver, WakeLatch};

/// Supervises synchronous storage calls against an owned `Arc<R>` plugin registry.
///
/// Every call has Apache Pekko v2.0.0's default time limits via [`OperationTimeouts::default`]
/// unless overridden by [`Self::with_timeouts`] or [`SyncDriver::with_timeout`].
///
/// When a call exceeds its time limit or meets a driver shutdown, the caller receives
/// [`DriverError::TimedOut`] or [`DriverError::Shutdown`] at once while a detached worker thread
/// keeps polling the store's future to completion and discards its late result, matching Apache
/// Pekko v2.0.0 (`CircuitBreaker.scala:804-857`, `AsyncWriteJournal.scala:86-99`).
pub struct StdTaskSupervisor<R: PersistencePluginRegistry> {
  registry: Arc<R>,
  driver: SyncDriver,
  timeouts: OperationTimeouts,
}

impl<R: PersistencePluginRegistry> StdTaskSupervisor<R> {
  /// Creates a new supervisor owning `registry` and using `driver` settings with
  /// [`OperationTimeouts::default`].
  #[must_use]
  pub fn new(registry: R, driver: SyncDriver) -> Self {
    Self { registry: Arc::new(registry), driver, timeouts: OperationTimeouts::default() }
  }

  /// Replaces the time limit of each kind of storage call (defaults to [`OperationTimeouts::default`]).
  ///
  /// A driver with an explicit [`SyncDriver::with_timeout`] applies that timeout to every call instead.
  #[must_use]
  pub const fn with_timeouts(mut self, timeouts: OperationTimeouts) -> Self {
    self.timeouts = timeouts;
    self
  }

  /// Returns the effective [`OperationTimeouts`] used by this supervisor.
  #[must_use]
  pub const fn timeouts(&self) -> OperationTimeouts {
    match self.driver.timeout() {
      | Some(limit) => OperationTimeouts::uniform(OperationTimeout::After(limit)),
      | None => self.timeouts,
    }
  }

  /// Returns the [`SyncDriver`] bound to this supervisor.
  #[must_use]
  pub const fn driver(&self) -> &SyncDriver {
    &self.driver
  }

  /// Returns a shared reference to the owned plugin registry.
  #[must_use]
  pub fn registry(&self) -> &R {
    self.registry.as_ref()
  }

  /// Loads the newest snapshot matching `selection`.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if interrupted by timeout, shutdown, or a plugin panic.
  pub fn load_snapshot(
    &self,
    plugin_id: Option<&PersistencePluginId>,
    persistence_id: &str,
    selection: SnapshotSelection,
  ) -> Result<Result<Option<SnapshotRecord>, SnapshotError>, DriverError> {
    let timeouts = self.timeouts();
    let limit = min_limit(timeouts.snapshot.limit(), timeouts.replay.limit());
    let plugin_id = plugin_id.cloned();
    let persistence_id = persistence_id.to_owned();
    self.run_detached(limit, None, move |registry| match resolve_snapshot_store(registry, plugin_id.as_ref()) {
      | Ok(store) => SyncDriver::new().drive(store.load_snapshot_erased(&persistence_id, selection)),
      | Err(err) => Ok(Err(err)),
    })
  }

  /// Reads the highest persisted sequence number for `persistence_id`.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if interrupted by timeout, shutdown, or a plugin panic.
  pub fn read_highest_sequence_nr(
    &self,
    plugin_id: Option<&PersistencePluginId>,
    persistence_id: &str,
    from_sequence_nr: u64,
  ) -> Result<Result<u64, JournalError>, DriverError> {
    let timeouts = self.timeouts();
    let limit = min_limit(timeouts.journal.limit(), timeouts.replay.limit());
    let plugin_id = plugin_id.cloned();
    let persistence_id = persistence_id.to_owned();
    self.run_detached(limit, None, move |registry| match resolve_journal(registry, plugin_id.as_ref()) {
      | Ok(journal) => {
        SyncDriver::new().drive(journal.read_highest_sequence_nr_erased(&persistence_id, from_sequence_nr))
      },
      | Err(err) => Ok(Err(err)),
    })
  }

  /// Collects one replay page for `persistence_id`, applying the repeating recovery-event timeout
  /// (`Eventsourced.scala:758-763, 810-821`).
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if interrupted by timeout, shutdown, or a plugin panic.
  pub fn replay_messages(
    &self,
    plugin_id: Option<&PersistencePluginId>,
    persistence_id: &str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
  ) -> Result<Result<Vec<JournalRecord>, ReplayFailure>, DriverError> {
    let timeouts = self.timeouts();
    let limit = timeouts.replay.limit();
    let progress = Arc::new(AtomicBool::new(false));
    let worker_progress = Arc::clone(&progress);
    let plugin_id = plugin_id.cloned();
    let persistence_id = persistence_id.to_owned();
    self.run_detached(limit, Some(progress), move |registry| match resolve_journal(registry, plugin_id.as_ref()) {
      | Ok(journal) => SyncDriver::new().drive(collect_replay_with_progress(
        journal,
        &persistence_id,
        from_sequence_nr,
        to_sequence_nr,
        max,
        move || {
          worker_progress.store(true, Ordering::Release);
        },
      )),
      | Err(cause) => Ok(Err(ReplayFailure { prefix: Vec::new(), cause })),
    })
  }

  /// Persists atomic write batches through a journal plugin.
  ///
  /// If the call exceeds its limit or meets shutdown, the caller receives [`DriverError`] at once
  /// while the store continues running the write to completion.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if interrupted by timeout, shutdown, or a plugin panic.
  pub fn write_messages(
    &self,
    plugin_id: Option<&PersistencePluginId>,
    batches: Vec<JournalWriteBatch>,
  ) -> Result<WriteResult, DriverError> {
    let limit = self.timeouts().journal.limit();
    let plugin_id = plugin_id.cloned();
    self.run_detached(limit, None, move |registry| match resolve_journal(registry, plugin_id.as_ref()) {
      | Ok(journal) => SyncDriver::new().drive(journal.write_messages_erased(batches)),
      | Err(err) => Ok(Err(err)),
    })
  }

  /// Deletes persisted journal records up to `to_sequence_nr`.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if interrupted by timeout, shutdown, or a plugin panic.
  pub fn delete_messages_to(
    &self,
    plugin_id: Option<&PersistencePluginId>,
    persistence_id: &str,
    to_sequence_nr: u64,
  ) -> Result<Result<(), JournalError>, DriverError> {
    let limit = self.timeouts().journal.limit();
    let plugin_id = plugin_id.cloned();
    let persistence_id = persistence_id.to_owned();
    self.run_detached(limit, None, move |registry| match resolve_journal(registry, plugin_id.as_ref()) {
      | Ok(journal) => SyncDriver::new().drive(journal.delete_messages_to_erased(&persistence_id, to_sequence_nr)),
      | Err(err) => Ok(Err(err)),
    })
  }

  /// Saves `snapshot` through a snapshot store plugin.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if interrupted by timeout, shutdown, or a plugin panic.
  pub fn save_snapshot(
    &self,
    plugin_id: Option<&PersistencePluginId>,
    snapshot: SnapshotRecord,
  ) -> Result<Result<(), SnapshotError>, DriverError> {
    let limit = self.timeouts().snapshot.limit();
    let plugin_id = plugin_id.cloned();
    self.run_detached(limit, None, move |registry| match resolve_snapshot_store(registry, plugin_id.as_ref()) {
      | Ok(store) => SyncDriver::new().drive(store.save_snapshot_erased(snapshot)),
      | Err(err) => Ok(Err(err)),
    })
  }

  /// Deletes one snapshot matching `sequence_nr` and optional `timestamp_millis`.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if interrupted by timeout, shutdown, or a plugin panic.
  pub fn delete_snapshot(
    &self,
    plugin_id: Option<&PersistencePluginId>,
    persistence_id: &str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Result<Result<(), SnapshotError>, DriverError> {
    let limit = self.timeouts().snapshot.limit();
    let plugin_id = plugin_id.cloned();
    let persistence_id = persistence_id.to_owned();
    self.run_detached(limit, None, move |registry| match resolve_snapshot_store(registry, plugin_id.as_ref()) {
      | Ok(store) => {
        SyncDriver::new().drive(store.delete_snapshot_erased(&persistence_id, sequence_nr, timestamp_millis))
      },
      | Err(err) => Ok(Err(err)),
    })
  }

  /// Deletes snapshots matching `selection`.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if interrupted by timeout, shutdown, or a plugin panic.
  pub fn delete_snapshots(
    &self,
    plugin_id: Option<&PersistencePluginId>,
    persistence_id: &str,
    selection: SnapshotSelection,
  ) -> Result<Result<(), SnapshotError>, DriverError> {
    let limit = self.timeouts().snapshot.limit();
    let plugin_id = plugin_id.cloned();
    let persistence_id = persistence_id.to_owned();
    self.run_detached(limit, None, move |registry| match resolve_snapshot_store(registry, plugin_id.as_ref()) {
      | Ok(store) => SyncDriver::new().drive(store.delete_snapshots_erased(&persistence_id, selection)),
      | Err(err) => Ok(Err(err)),
    })
  }

  /// Reads the durable state object for `persistence_id`.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if interrupted by timeout, shutdown, or a plugin panic.
  pub fn get_object(
    &self,
    plugin_id: Option<&PersistencePluginId>,
    persistence_id: &str,
  ) -> Result<Result<(Option<DurableStateRecord>, u64), DurableStateError>, DriverError> {
    let limit = self.timeouts().state_recovery.limit();
    let plugin_id = plugin_id.cloned();
    let persistence_id = persistence_id.to_owned();
    self.run_detached(limit, None, move |registry| match resolve_durable_state_store(registry, plugin_id.as_ref()) {
      | Ok(store) => SyncDriver::new().drive(store.get_object_erased(&persistence_id)),
      | Err(err) => Ok(Err(err)),
    })
  }

  /// Upserts `record` into the durable state store.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if interrupted by timeout, shutdown, or a plugin panic.
  pub fn upsert_object(
    &self,
    plugin_id: Option<&PersistencePluginId>,
    record: DurableStateRecord,
  ) -> Result<Result<(), DurableStateError>, DriverError> {
    let limit = self.timeouts().state_write.limit();
    let plugin_id = plugin_id.cloned();
    self.run_detached(limit, None, move |registry| match resolve_durable_state_store(registry, plugin_id.as_ref()) {
      | Ok(store) => SyncDriver::new().drive(store.upsert_object_erased(record)),
      | Err(err) => Ok(Err(err)),
    })
  }

  /// Deletes the durable state object for `persistence_id`.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if interrupted by timeout, shutdown, or a plugin panic.
  pub fn delete_object(
    &self,
    plugin_id: Option<&PersistencePluginId>,
    persistence_id: &str,
    expected_revision: Option<u64>,
  ) -> Result<Result<(), DurableStateError>, DriverError> {
    let limit = self.timeouts().state_write.limit();
    let plugin_id = plugin_id.cloned();
    let persistence_id = persistence_id.to_owned();
    self.run_detached(limit, None, move |registry| match resolve_durable_state_store(registry, plugin_id.as_ref()) {
      | Ok(store) => SyncDriver::new().drive(store.delete_object_erased(&persistence_id, expected_revision)),
      | Err(err) => Ok(Err(err)),
    })
  }

  fn run_detached<T, F>(
    &self,
    limit: Option<Duration>,
    progress: Option<Arc<AtomicBool>>,
    op: F,
  ) -> Result<T, DriverError>
  where
    T: Send + 'static,
    F: FnOnce(&R) -> Result<T, DriverError> + Send + 'static,
  {
    let shutdown = self.driver.shutdown_handle();
    if shutdown.is_triggered() {
      return Err(DriverError::Shutdown);
    }
    let latch = Arc::new(WakeLatch::default());
    if !shutdown.attach(&latch) {
      return Err(DriverError::Shutdown);
    }
    let slot: Arc<Mutex<Option<Result<T, DriverError>>>> = Arc::new(Mutex::new(None));
    let worker_slot = Arc::clone(&slot);
    let worker_latch = Arc::clone(&latch);
    let registry = Arc::clone(&self.registry);
    let spawn_res = thread::Builder::new().name("fraktor-persist-std-call".into()).spawn(move || {
      let outcome = catch_unwind(AssertUnwindSafe(|| op(registry.as_ref()))).unwrap_or(Err(DriverError::Panicked));
      {
        let mut guard = worker_slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(outcome);
      }
      worker_latch.notify();
    });
    if spawn_res.is_err() {
      return Err(DriverError::Shutdown);
    }
    wait_for_detached(&slot, &latch, limit, progress.as_deref())
  }
}

fn wait_for_detached<T>(
  slot: &Mutex<Option<Result<T, DriverError>>>,
  latch: &WakeLatch,
  limit: Option<Duration>,
  progress: Option<&AtomicBool>,
) -> Result<T, DriverError> {
  let mut deadline = limit.and_then(|d| Instant::now().checked_add(d));
  loop {
    if let Some(outcome) = take_slot(slot) {
      return outcome;
    }
    match latch.wait_until(deadline) {
      | Ok(()) => {},
      | Err(DriverError::TimedOut) => {
        if let Some(outcome) = take_slot(slot) {
          return outcome;
        }
        if !extended_by_progress(&mut deadline, limit, progress) {
          return Err(DriverError::TimedOut);
        }
      },
      | Err(err) => return Err(err),
    }
  }
}

fn take_slot<T>(slot: &Mutex<Option<Result<T, DriverError>>>) -> Option<Result<T, DriverError>> {
  slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take()
}

fn extended_by_progress(
  deadline: &mut Option<Instant>,
  limit: Option<Duration>,
  progress: Option<&AtomicBool>,
) -> bool {
  let (Some(interval), Some(seen)) = (limit, progress) else {
    return false;
  };
  if !seen.swap(false, Ordering::AcqRel) {
    return false;
  }
  *deadline = Instant::now().checked_add(interval);
  true
}

const fn min_limit(a: Option<Duration>, b: Option<Duration>) -> Option<Duration> {
  match (a, b) {
    | (Some(x), Some(y)) => {
      if x.as_nanos() <= y.as_nanos() {
        Some(x)
      } else {
        Some(y)
      }
    },
    | (Some(x), None) => Some(x),
    | (None, Some(y)) => Some(y),
    | (None, None) => None,
  }
}
